//! Client-side HTTP/2 push support.
//!
//! When the client advertises `ENABLE_PUSH=1` in SETTINGS (via
//! [`Http2Config::enable_push`](crate::codec::http2::connection::Http2Config)),
//! the server may send `PUSH_PROMISE` frames. This module provides
//! [`PushedResponse`] (the user-facing type) and the background event
//! consumer that drives the push service.

use std::convert::Infallible;
use std::future::Ready;

#[cfg(feature = "http2")]
use std::fmt;
#[cfg(feature = "http2")]
use std::rc::Rc;

use rivio::net::socket::SocketMethods;
use rivio_service::Service;

#[cfg(feature = "http2")]
use futures_util::StreamExt;
#[cfg(feature = "http2")]
use rivio::channel::mpsc;
#[cfg(feature = "http2")]
use rivio::task_set::TaskSet;

#[cfg(feature = "http2")]
use crate::body::incoming::IncomingBody;
#[cfg(feature = "http2")]
use crate::codec::http2::Http2ErrorCode;
#[cfg(feature = "http2")]
use crate::codec::http2::connection::Http2Connection;
#[cfg(feature = "http2")]
use crate::codec::http2::driver::{DriverEvent, HeadDelivery};
#[cfg(feature = "http2")]
use crate::codec::http2::stream_channel::{StreamChannel, StreamEvent};
#[cfg(feature = "http2")]
use crate::codec::http2::write_queue::ControlMessage;
#[cfg(feature = "http2")]
use crate::request::{IncomingRequest, Request};
#[cfg(feature = "http2")]
use crate::response::{IncomingResponse, Response};
#[cfg(feature = "http2")]
use crate::version::Version;

/// A server-pushed response delivered to the client's push service.
///
/// The promised request is available immediately (decoded from the
/// `PUSH_PROMISE` frame). The response may still be on the wire —
/// call [`into_response()`](Self::into_response) to await it.
///
/// Dropping without awaiting the response sends `RST_STREAM(CANCEL)`
/// to reject the push eagerly.
#[cfg(feature = "http2")]
pub struct PushedResponse<S: SocketMethods> {
    request: IncomingRequest<()>,
    inner: Option<PushStreamState<S>>,
}

/// Marker type for [`PushedResponse`] when HTTP/2 is disabled.
///
/// This type exists solely to satisfy the `PS: Service<PushedResponse<S>>`
/// trait bound on [`ClientBuilder`](super::ClientBuilder) without requiring
/// conditional generic parameters. It is uninhabited and can never be
/// constructed.
#[cfg(not(feature = "http2"))]
pub enum PushedResponse<S: SocketMethods> {
    #[doc(hidden)]
    _Phantom(Infallible, std::marker::PhantomData<S>),
}

#[cfg(feature = "http2")]
impl<S: SocketMethods> fmt::Debug for PushedResponse<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PushedResponse")
            .field("request", &self.request)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "http2")]
struct PushStreamState<S: SocketMethods> {
    conn: Rc<Http2Connection<S>>,
    stream_id: u32,
    channel: Rc<StreamChannel>,
}

#[cfg(feature = "http2")]
impl<S: SocketMethods> PushedResponse<S> {
    /// The promised request (available immediately from `PUSH_PROMISE`).
    pub fn request(&self) -> &IncomingRequest<()> {
        &self.request
    }
}

#[cfg(feature = "http2")]
impl<S: SocketMethods + 'static> PushedResponse<S> {
    /// Awaits the response HEADERS on the promised stream, returns the
    /// full response with a streaming body.
    ///
    /// Returns `None` if the stream was reset before headers arrived.
    /// Consumes `self` — the `Drop`-based `RST_STREAM` is disarmed.
    pub async fn into_response(mut self) -> Option<IncomingResponse<IncomingBody<S>>> {
        let state = self.inner.take()?;
        await_push_response(state).await
    }
}

#[cfg(feature = "http2")]
impl<S: SocketMethods + 'static> Drop for PushedResponse<S> {
    fn drop(&mut self) {
        if let Some(state) = self.inner.take() {
            // Push was not consumed — reject with RST_STREAM(CANCEL).
            rst_stream_cancel(state.conn, state.stream_id);
        }
    }
}

/// Background task that consumes `DriverEvent::PushPromise` events from
/// the connection and feeds them to the user's push service.
///
/// Uses the same admission-work split as `serve_http2`: `service.call()`
/// runs synchronously in the event loop (backpressure), and the returned
/// future is spawned into a `TaskSet`.
#[cfg(feature = "http2")]
pub(crate) async fn run_push_consumer<S, Svc>(
    conn: Rc<Http2Connection<S>>,
    mut events: mpsc::Receiver<DriverEvent>,
    service: Rc<Svc>,
) where
    S: SocketMethods + 'static,
    Svc: Service<PushedResponse<S>, Response = (), Error = Infallible> + 'static,
    Svc::Future: 'static,
{
    let mut handlers: TaskSet<()> = TaskSet::new();

    while let Some(event) = events.next().await {
        match event {
            DriverEvent::PushPromise {
                promised_stream_id,
                promised_request,
                channel,
            } => {
                let HeadDelivery::Request(decoded) = promised_request else {
                    tracing::warn!(
                        promised_stream_id,
                        "Received PUSH_PROMISE with unexpected head delivery type, sending RST_STREAM"
                    );
                    rst_stream_cancel(Rc::clone(&conn), promised_stream_id);
                    continue;
                };

                // Build the promised request from decoded head.
                let request = Request::from_decoded_head(decoded, ());

                tracing::debug!(
                    promised_stream_id,
                    method = %request.method(),
                    uri = %request.uri(),
                    "Dispatching server push to push service"
                );

                let pushed = PushedResponse {
                    request,
                    inner: Some(PushStreamState {
                        conn: Rc::clone(&conn),
                        stream_id: promised_stream_id,
                        channel,
                    }),
                };

                // Admission: service.call().await blocks the event loop
                // (backpressure — same pattern as serve_http2).
                let work = match service.call(pushed).await {
                    Ok(w) => w,
                    Err(infallible) => match infallible {},
                };

                handlers.spawn(async move {
                    match work.await {
                        Ok(()) => {}
                        Err(infallible) => match infallible {},
                    }
                });
            }
            DriverEvent::NewPeerStream { .. } => {
                // Client does not receive peer-initiated HEADERS
                // outside of PUSH_PROMISE (handled in the driver).
            }
            DriverEvent::PeerGoAway { .. } | DriverEvent::ConnectionClosed { .. } => {
                break;
            }
        }
    }

    // Drain remaining handlers.
    while handlers.next().await.is_some() {}
}

/// Awaits the response HEADERS on a promised stream's channel, then
/// constructs a `Response<IncomingBody<S>>`.
#[cfg(feature = "http2")]
async fn await_push_response<S: SocketMethods + 'static>(
    state: PushStreamState<S>,
) -> Option<IncomingResponse<IncomingBody<S>>> {
    let PushStreamState {
        conn,
        stream_id,
        channel,
    } = state;

    // Wait for the driver to deliver the response HEADERS via StreamChannel.
    let event = loop {
        if let Some(ev) = channel.take_event() {
            break ev;
        }
        channel.headers_ready.notified().await;
    };

    let StreamEvent::Headers {
        head: HeadDelivery::Response(decoded),
        end_stream,
    } = event
    else {
        return None;
    };

    let body = IncomingBody::http2(conn, stream_id, channel, end_stream);

    let head_response = Response::from_raw(
        decoded.buffer.freeze(),
        decoded.status,
        Version::H2,
        decoded.headers,
        (),
    );
    let response = head_response.map_body(|()| body);
    Some(response)
}

/// Sends `RST_STREAM(CANCEL)` on a promised stream. Fire-and-forget.
#[cfg(feature = "http2")]
fn rst_stream_cancel<S: SocketMethods + 'static>(conn: Rc<Http2Connection<S>>, stream_id: u32) {
    rivio::spawn_background(async move {
        let _ = conn
            .write_tx()
            .send(ControlMessage::rst_stream(
                stream_id,
                Http2ErrorCode::Cancel,
            ))
            .await;
        conn.streams().borrow_mut().remove(stream_id);
        conn.remove_stream_send_window(stream_id);
        conn.decrement_active_streams();
    })
    .detach();
}

/// Uninhabited push service type used when push is disabled.
///
/// This is the default for the `PS` type parameter on
/// [`ClientBuilder`](super::ClientBuilder). Users never need to name
/// this type directly.
///
/// Always available regardless of the `http2` feature because
/// [`ClientBuilder`] uses it as a default generic parameter and Rust
/// does not support conditional generics.
#[derive(Debug)]
pub enum NoPush {}

impl<S: SocketMethods + 'static> Service<PushedResponse<S>> for NoPush {
    type Response = ();
    type Error = Infallible;
    type Future = Ready<Result<(), Infallible>>;

    #[allow(clippy::unused_async_trait_impl)]
    async fn call(&self, _request: PushedResponse<S>) -> Result<Self::Future, Self::Error> {
        match *self {}
    }
}
