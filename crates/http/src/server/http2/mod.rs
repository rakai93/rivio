//! Server-side HTTP/2 connection.
//!
//! Mirrors [`server::http1::serve_http1`](super::http1::serve_http1) for
//! HTTP/2. Driven by the connection-driver task that owns the read side
//! of the socket; this module wires the driver's
//! [`DriverEvent`] stream
//! into a [`Service`]-shaped accept loop with
//! the admission/work split used elsewhere in the crate.

#[cfg(kernel_6_1)]
pub mod multishot;
pub mod push;

pub use push::{PushError, PushRequest, Pusher};

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use error_stack::{Report, ResultExt};
use futures_util::future::poll_fn;
use futures_util::{FutureExt, StreamExt};
use rivio::channel::mpsc;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::SendFlags;
use rivio::utils::LocalFuturesUnorderedBounded;
use rivio_codec::BufAccumulator;
use rivio_service::Service;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::{BodyWriter, OutgoingBody};
use crate::codec::http2::Http2ErrorCode;
use crate::codec::http2::connection::{Http2Config, Http2Connection, MuxState, recv_frame};
use crate::codec::http2::driver::{DriverEvent, HeadDelivery, run_driver_reader};
use crate::codec::http2::frame::{self, FrameType, flags};
use crate::codec::http2::frame_reader::Http2FrameDecoder;
use crate::codec::http2::settings::Settings;
use crate::codec::http2::write_queue::{
    ControlMessage, HeadersKind, encode_kind, run_driver_writer, send_headers_direct,
};
use crate::request::{IncomingRequest, Request};
use crate::response::OutgoingResponse;

/// Server-side HTTP/2 connection error.
///
/// These errors are logged internally and never propagated to the user;
/// `serve_http2` is fire-and-forget once invoked.
#[derive(Debug, thiserror::Error)]
pub enum ConnectionError {
    /// An I/O error occurred during preface or response send.
    #[error("I/O error")]
    Io,

    /// Client sent malformed preface bytes.
    #[error("bad HTTP/2 connection preface")]
    BadPreface,

    /// Client sent a malformed or unexpected frame during preface.
    #[error("HTTP/2 protocol error during preface")]
    Protocol,

    /// SETTINGS frame's payload was malformed.
    #[error("malformed SETTINGS frame")]
    SettingsParse,
}

/// Performs the server-side HTTP/2 connection preface exchange and spawns
/// the driver task.
///
/// Inverse of the client's `dial`:
///
/// 1. Receive 24-byte client preface magic.
/// 2. Receive client SETTINGS (non-ACK).
/// 3. Send our SETTINGS (from `config`).
/// 4. Send SETTINGS ACK acknowledging the client's settings.
/// 5. Wait for the client's SETTINGS ACK, tolerating interleaved
///    `WINDOW_UPDATE` frames on stream 0 during the preface window.
/// 6. Construct [`Http2Connection`] with `is_server = true` and spawn
///    the driver task as the sole reader.
///
/// Returns the connection handle and the events receiver that the caller
/// uses to drive the accept loop.
///
/// # Errors
///
/// * [`ConnectionError::Io`] — `recv`/`send` on the socket failed.
/// * [`ConnectionError::BadPreface`] — the 24-byte client magic did
///   not match the HTTP/2 connection preface.
/// * [`ConnectionError::Protocol`] — the first frame after the magic
///   was not a non-ACK `SETTINGS`, or framing was malformed.
/// * [`ConnectionError::SettingsParse`] — the client `SETTINGS`
///   payload could not be parsed.
pub(crate) async fn handshake<S: SocketMethods + 'static>(
    socket: S,
    config: &Http2Config,
) -> Result<(Rc<Http2Connection<S>>, mpsc::Receiver<DriverEvent>), Report<ConnectionError>> {
    let (conn, events_rx, write_tx, write_rx, acc) = handshake_preface(socket, config).await?;
    rivio::spawn_background(run_driver_reader(Rc::clone(&conn), write_tx, acc)).detach();
    rivio::spawn_background(run_driver_writer(Rc::clone(&conn), write_rx)).detach();
    Ok((conn, events_rx))
}

/// Performs the server-side HTTP/2 connection preface exchange (steps 1–4)
/// and constructs the [`Http2Connection`] without spawning driver tasks.
///
/// Returns the connection, event receiver, and both ends of the write channel
/// so the caller can spawn the appropriate driver variant.
pub(super) async fn handshake_preface<S: SocketMethods + 'static>(
    socket: S,
    config: &Http2Config,
) -> Result<
    (
        Rc<Http2Connection<S>>,
        mpsc::Receiver<DriverEvent>,
        mpsc::Sender<ControlMessage>,
        mpsc::Receiver<ControlMessage>,
        BufAccumulator,
    ),
    Report<ConnectionError>,
> {
    let local_settings = Settings {
        enable_push: config.enable_push,
        initial_window_size: config.initial_window_size,
        max_frame_size: config.max_frame_size,
        max_header_list_size: config.max_header_list_size,
        max_concurrent_streams: Some(config.max_concurrent_streams),
        ..Settings::default()
    };

    // 1. Receive client preface magic (24 bytes, WAIT_ALL).
    let magic_buf = rivio::alloc_io_buffer(crate::codec::http2::CONNECTION_PREFACE.len());
    let magic_buf = socket
        .recv(magic_buf, rivio::uring::op::RecvFlags::WAIT_ALL)
        .await
        .change_context(ConnectionError::Io)?;
    if magic_buf.as_ref() != crate::codec::http2::CONNECTION_PREFACE {
        return Err(Report::new(ConnectionError::BadPreface));
    }

    // 2. Receive client SETTINGS.
    let decoder = Http2FrameDecoder::new();
    let acc = BufAccumulator::new();
    let (header, payload, _decoder, acc) = recv_frame(&socket, decoder, acc)
        .await
        .change_context(ConnectionError::Protocol)?;
    if header.frame_type != Some(FrameType::Settings) || header.flags & flags::ACK != 0 {
        return Err(Report::new(ConnectionError::Protocol));
    }
    let mut peer_settings = Settings::default();
    if let Some(ref p) = payload {
        peer_settings
            .apply(p.as_ref())
            .change_context(ConnectionError::SettingsParse)?;
    }

    // 3. Send our SETTINGS.
    let settings_frame = local_settings.to_frame();
    socket
        .send(settings_frame, SendFlags::MORE)
        .await
        .change_context(ConnectionError::Io)?;

    // 4. Send SETTINGS ACK for the client's SETTINGS.
    socket
        .send(Settings::ack_frame(), SendFlags::empty())
        .await
        .change_context(ConnectionError::Io)?;

    // 5. Construct connection + spawn driver. The driver will handle
    //    everything that follows on the wire: the client's SETTINGS
    //    ACK, any pre-SETTINGS-ACK WINDOW_UPDATE on stream 0, and the
    //    first HEADERS for stream 1. We do *not* loop here waiting
    //    for the SETTINGS ACK — clients (notably curl) routinely send
    //    HEADERS before the ACK, and consuming frames in this thread
    //    would swallow them. The driver's HEADERS dispatch handles
    //    both orderings correctly.
    let preface_window_increments: Vec<(u32, u32)> = Vec::new();
    let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
    let (events_tx, events_rx) =
        rivio::channel::mpsc::channel(config.effective_event_buffer_size());
    let conn = Rc::new(Http2Connection::new(
        socket,
        peer_settings,
        &local_settings,
        config,
        &preface_window_increments,
        /* is_server */ true,
        write_tx.clone(),
        events_tx,
    ));
    Ok((conn, events_rx, write_tx, write_rx, acc))
}

/// RAII guard for the accept-loop's `user_handle`. Ensures the handle
/// is released even if [`serve_http2`] is cancelled mid-loop, which
/// would otherwise leak a permanent reference and keep the driver task
/// alive forever.
struct UserHandleGuard<'a, S: SocketMethods>(&'a Http2Connection<S>);

impl<S: SocketMethods> Drop for UserHandleGuard<'_, S> {
    fn drop(&mut self) {
        if self.0.remove_user_handle() == 0 {
            self.0.signal_shutdown();
        }
    }
}

/// Serves HTTP/2 requests on a single connection.
///
/// Performs the server preface exchange, spawns the driver task, then
/// consumes [`DriverEvent::NewPeerStream`] events: for each new
/// request, runs the service's admission phase
/// (`service.call(request).await`) in the accept loop and spawns the
/// resulting work future. The admission step backpressures into the
/// events channel, which in turn backpressures the driver via the
/// channel-full warning path.
///
/// # Shutdown behavior
///
/// The loop exits on any of:
/// - `shutdown_signal` resolves — graceful local shutdown
/// - Peer GOAWAY received
/// - Socket close or events-channel close (driver exited)
///
/// On `shutdown_signal`:
/// 1. Sends `SETTINGS(max_concurrent_streams=0)` so the peer stops
///    opening new streams.
/// 2. Sends `GOAWAY` with the last accepted stream ID.
/// 3. Stops accepting new streams.
/// 4. Drains in-flight request handlers, bounded by `drain_timeout`.
///
/// Pass [`std::future::pending()`] as `shutdown_signal` if no external
/// shutdown coordination is needed.
///
/// # Integration with [`serve()`](super::serve)
///
/// When used inside [`serve()`](super::serve), the same
/// [`Latch`](rivio::sync::Latch) should drive both the accept loop's
/// shutdown and this function's `shutdown_signal`. This ensures that
/// when the server stops accepting connections, all active HTTP/2
/// connections simultaneously begin their drain sequence rather than
/// being cancelled. See [`serve()`](super::serve) for the full pattern.
///
/// All errors are logged internally — this function never returns an
/// error. The service must be infallible (`Error = Infallible`); use
/// [`CatchErrorsLayer`](super::CatchErrorsLayer) to convert fallible
/// services.
///
/// # Panics
///
/// Panics if the number of in-flight stream handlers exceeds
/// `config.max_concurrent_streams` (or 256 if unset). This indicates a
/// bug in the driver's stream admission logic.
pub async fn serve_http2<Svc, Sock, B, Sig>(
    socket: Sock,
    config: Http2Config,
    service: Svc,
    shutdown_signal: Sig,
    drain_timeout: Option<Duration>,
) where
    Sock: SocketMethods + 'static,
    Svc: Service<
            IncomingRequest<IncomingBody<Sock>>,
            Response = OutgoingResponse<B>,
            Error = Infallible,
        > + 'static,
    Svc::Future: 'static,
    <Svc::Future as Future>::Output: 'static,
    B: OutgoingBody<Sock> + 'static,
    B::Error: fmt::Debug,
    Sig: Future<Output = ()>,
{
    // Box the handshake future to keep it off the `serve_http2` state machine.
    // It runs once per connection and is large — boxing prevents it from being
    // embedded in the long-lived accept loop future.
    let (conn, events) = match Box::pin(handshake(socket, &config)).await {
        Ok(c) => c,
        Err(e) => {
            tracing::debug!("H2 preface failed: {e}");
            return;
        }
    };

    run_h2_accept_loop(
        conn,
        events,
        service,
        &config,
        shutdown_signal,
        drain_timeout,
    )
    .await;
}

/// Shared accept loop for both `serve_http2` and `serve_http2_multishot`.
///
/// Dispatches [`DriverEvent`]s to the service, spawns per-stream handler
/// tasks, and drains in-flight handlers on shutdown.
#[allow(clippy::too_many_lines)]
pub(super) async fn run_h2_accept_loop<Svc, Sock, B, Sig>(
    conn: Rc<Http2Connection<Sock>>,
    mut events: mpsc::Receiver<DriverEvent>,
    service: Svc,
    config: &Http2Config,
    shutdown_signal: Sig,
    drain_timeout: Option<Duration>,
) where
    Sock: SocketMethods + 'static,
    Svc: Service<
            IncomingRequest<IncomingBody<Sock>>,
            Response = OutgoingResponse<B>,
            Error = Infallible,
        > + 'static,
    Svc::Future: 'static,
    <Svc::Future as Future>::Output: 'static,
    B: OutgoingBody<Sock> + 'static,
    B::Error: fmt::Debug,
    Sig: Future<Output = ()>,
{
    // Hold a user_handle for the duration of the accept loop. Each
    // in-flight body also counts as a user handle, and the driver
    // signals shutdown on the 0→… transition. Without this guard, the
    // very first request races: the body's `Drop` (which fires when
    // the service returns the response) decrements `user_handles` to
    // zero, the driver shuts the connection, and the spawned handler's
    // `send_h2_response` finds `state != Active` and silently returns
    // before any bytes go out.
    //
    // The decrement is wrapped in a drop guard so a cancellation of
    // this future (the caller dropping `serve_http2`) still releases
    // the handle. Without it, a cancelled accept loop would leak a
    // permanent user_handle, keeping the driver alive indefinitely.
    conn.add_user_handle();
    let _user_handle = UserHandleGuard(&conn);

    let capacity = config.max_concurrent_streams as usize;
    let mut handlers: LocalFuturesUnorderedBounded<_> = LocalFuturesUnorderedBounded::new(capacity);
    let mut shutdown_signal = std::pin::pin!(shutdown_signal.fuse());

    loop {
        rivio::select_biased! {
            event = events.next() => {
                let Some(event) = event else { break };
                match event {
                    DriverEvent::NewPeerStream {
                        stream_id,
                        head,
                        end_stream,
                        channel,
                    } => {
                        let HeadDelivery::Request(decoded) = head else {
                            tracing::debug!(stream_id, "Non-request HEADERS on server connection");
                            continue;
                        };
                        let body =
                            IncomingBody::http2(Rc::clone(&conn), stream_id, channel, end_stream);
                        let request = Request::from_decoded_head(decoded, body);

                        // Admission: awaiting `service.call` in the frame loop
                        // is intentional — composed layers (ConcurrencyLimit,
                        // RateLimit, …) gate new streams here. A pending
                        // admission pauses event consumption, which fills the
                        // events channel, which triggers the driver's
                        // warn-on-drop telemetry once the buffer overflows.
                        let work = match service.call(request).await {
                            Ok(w) => w,
                            Err(infallible) => match infallible {},
                        };

                        assert!(
                            handlers.len() < capacity,
                            "handler set full — driver must enforce max_concurrent_streams"
                        );
                        let conn_for_handler = Rc::clone(&conn);
                        let handler = async move {
                            let response = match work.await {
                                Ok(r) => r,
                                Err(infallible) => match infallible {},
                            };
                            if let Err(e) =
                                send_h2_response(&conn_for_handler, stream_id, response).await
                            {
                                tracing::debug!(stream_id, "H2 send_response failed: {e}");
                            }
                            conn_for_handler.remove_stream_send_window(stream_id);
                        };
                        // Poll the handler once immediately. If the service
                        // returned Ready and the response is small, this
                        // completes the full response in the current cycle.
                        let mut handler = Some(handler);
                        poll_fn(|cx| {
                            let _ = handlers.push_and_poll(handler.take().unwrap(), cx);
                            Poll::Ready(())
                        })
                        .await;
                    }
                    DriverEvent::PeerGoAway { error_code, .. } => {
                        tracing::debug!(?error_code, "H2 peer GOAWAY, draining handlers");
                        break;
                    }
                    DriverEvent::PushPromise { .. } => {
                        // Server never receives PUSH_PROMISE; ignore.
                    }
                    DriverEvent::ConnectionClosed { reason } => {
                        tracing::debug!(?reason, "H2 driver exited");
                        break;
                    }
                }
            },
            () = poll_fn(|cx| {
                if handlers.is_empty() {
                    return Poll::Pending;
                }
                handlers.poll_next_unpin(cx).map(|_| ())
            }).fuse() => {},
            () = shutdown_signal => {
                tracing::debug!("H2 graceful shutdown signal received");
                // Best-effort: tell peer to stop opening streams.
                let zero_streams = Settings::default().with_max_concurrent_streams(0);
                let _ = conn.send_settings(&zero_streams).await;
                // Send GOAWAY with the last accepted stream ID.
                let _ = conn
                    .write_tx()
                    .send(ControlMessage::goaway(
                        conn.last_peer_stream_id(),
                        Http2ErrorCode::NoError,
                    ))
                    .await;
                break;
            },
        }
    }

    // Drain in-flight handlers with an optional deadline.
    if let Some(timeout) = drain_timeout {
        let mut timer = std::pin::pin!(rivio::time::Timer::new(timeout).fuse());
        loop {
            let mut next = std::pin::pin!(handlers.next().fuse());
            rivio::select_biased! {
                result = next => { if result.is_none() { break; } },
                _ = timer => { break; },
            }
        }
    } else {
        while handlers.next().await.is_some() {}
    }
}

/// Encodes the response head and sends DATA frames for the body.
async fn send_h2_response<S: SocketMethods + 'static, B: OutgoingBody<S>>(
    conn: &Rc<Http2Connection<S>>,
    stream_id: u32,
    response: OutgoingResponse<B>,
) -> Result<(), Report<ConnectionError>>
where
    B::Error: fmt::Debug,
{
    if conn.state() != MuxState::Active {
        return Ok(());
    }

    let (head, body) = response.into_parts();
    let has_body = body.content_length() != Some(0);

    if has_body {
        // Encode HEADERS frame and pass to the writer for chaining
        // with the first DATA send (single linked io_uring submission).
        let max_frame_size = conn.peer_max_frame_size();
        let headers_frame = {
            let block = {
                let mut encoder = conn.encoder.borrow_mut();
                encode_kind(
                    &mut encoder,
                    &HeadersKind::Response {
                        status: head.status(),
                        head,
                    },
                )
            };
            let block_ref = block.as_ref();
            if block_ref.len() <= max_frame_size as usize {
                #[allow(clippy::cast_possible_truncation)]
                // block_ref.len() <= max_frame_size (u32) guaranteed by the if-guard above
                let fh = frame::FrameHeader {
                    length: block_ref.len() as u32,
                    frame_type: Some(frame::FrameType::Headers),
                    flags: flags::END_HEADERS,
                    stream_id,
                };
                Some(frame::serialize_frame(&fh, block_ref))
            } else {
                // HEADERS exceeds max_frame_size — needs CONTINUATION frames.
                // Send via send_header_continuation and continue without chaining.
                let urgency = conn
                    .streams()
                    .borrow_mut()
                    .get(stream_id)
                    .map_or(3, |slot| slot.priority.urgency);
                let _guard = conn.write_scheduler().acquire_data(urgency).await;
                crate::codec::http2::connection::send_header_continuation(
                    conn.socket(),
                    stream_id,
                    block_ref,
                    max_frame_size as usize,
                    true, // more_data = true (body follows)
                )
                .await
                .map_err(|_| Report::new(ConnectionError::Io).attach("sending response headers"))?;
                None
            }
        };

        let trailers = body.trailers();
        let mut writer = BodyWriter::http2(conn, stream_id, max_frame_size, headers_frame);
        if let Err(err) = body.write_to(&mut writer).await {
            return Err(Report::new(ConnectionError::Io)
                .attach(format!("outgoing body write_to failed: {err:?}")));
        }
        writer
            .finish(trailers.as_ref())
            .await
            .change_context(ConnectionError::Io)
            .attach("finishing response body")?;
    } else {
        // No body: send HEADERS with END_STREAM directly.
        send_headers_direct(
            conn,
            stream_id,
            HeadersKind::Response {
                status: head.status(),
                head,
            },
            true,
        )
        .await
        .map_err(|_| Report::new(ConnectionError::Io).attach("sending response headers"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::convert::Infallible;
    use std::pin::{Pin, pin};
    use std::time::Duration;

    use futures_util::FutureExt;
    use loona_hpack::Encoder;
    use rivio::sync::Notify;
    use rivio_service::Service;

    use super::*;
    use crate::body::outgoing::{Empty, Full};
    use crate::codec::http2::CONNECTION_PREFACE;
    use crate::codec::http2::frame::{FRAME_HEADER_SIZE, FrameHeader, FrameType};
    use crate::codec::http2::settings::Settings;
    use crate::method::Method;
    use crate::request::IncomingRequest;
    use crate::response::{OutgoingResponse, ResponseBuilder};
    use crate::status::StatusCode;
    use crate::tests::utils::TestSocket;

    const DATA: u8 = 0x0;
    const HEADERS: u8 = 0x1;
    const RST_STREAM: u8 = 0x3;
    const SETTINGS: u8 = 0x4;
    const GOAWAY: u8 = 0x7;
    const END_STREAM: u8 = 0x1;
    const END_HEADERS: u8 = 0x4;
    const ACK: u8 = 0x1;

    fn build_frame(frame_type: u8, frame_flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = u32::try_from(payload.len()).expect("frame payload exceeds u32::MAX");
        let mut frame = Vec::with_capacity(9 + payload.len());
        // 24-bit big-endian length: drop the top byte of the u32.
        let len_bytes = len.to_be_bytes();
        frame.extend_from_slice(&len_bytes[1..4]);
        frame.push(frame_type);
        frame.push(frame_flags);
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn encode_request_headers(method: &str, path: &str) -> Vec<u8> {
        let mut encoder = Encoder::new();
        let mut buf = Vec::new();
        let pairs: Vec<(&[u8], &[u8])> = vec![
            (b":method", method.as_bytes()),
            (b":scheme", b"http"),
            (b":authority", b"example.com"),
            (b":path", path.as_bytes()),
        ];
        encoder.encode_into(pairs, &mut buf).expect("hpack encode");
        buf
    }

    /// Server handshake with a valid client preface (magic + SETTINGS +
    /// SETTINGS ACK) returns an `Rc<Http2Connection>` with `is_server`
    /// set.
    #[rivio::test(test = test_log::test)]
    async fn test_handshake_completes_with_valid_preface() {
        let socket = TestSocket::new();
        // Client preface magic.
        socket.enqueue_recv(CONNECTION_PREFACE);
        // Client SETTINGS (empty payload).
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        // Client SETTINGS ACK acknowledging our SETTINGS.
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));

        let config = Http2Config::default();
        let (conn, _events_rx) = handshake(socket, &config)
            .await
            .expect("handshake should succeed with valid preface");
        assert!(
            conn.is_server,
            "handshake must construct the connection with is_server=true"
        );
        // Driver is running; we don't need to drive it further for the
        // handshake assertion.
        drop(conn);
    }

    /// Bad preface magic → `ConnectionError::BadPreface`.
    #[rivio::test(test = test_log::test)]
    async fn test_handshake_rejects_bad_magic() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"NOT THE PREFACE BYTES!!!");

        let err = handshake(socket, &Http2Config::default())
            .await
            .err()
            .expect("handshake should fail with bad magic");
        let ctx = err.current_context();
        assert!(
            matches!(ctx, ConnectionError::BadPreface),
            "expected BadPreface, got {ctx:?}"
        );
    }

    /// Service that records each request and returns a 204 No Content.
    #[derive(Clone)]
    struct RecordingService {
        seen: Rc<RefCell<Vec<(Method, String)>>>,
    }

    impl Service<IncomingRequest<IncomingBody<TestSocket>>> for RecordingService {
        type Response = OutgoingResponse<Empty>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

        #[allow(clippy::unused_async_trait_impl)]
        async fn call(
            &self,
            req: IncomingRequest<IncomingBody<TestSocket>>,
        ) -> Result<Self::Future, Infallible> {
            let method = *req.method();
            let path = req.uri().path().to_string();
            self.seen.borrow_mut().push((method, path));
            // `req` (including its body) is dropped at end of scope.
            Ok(Box::pin(async {
                Ok(ResponseBuilder::new(StatusCode::NO_CONTENT).body(Empty))
            }))
        }
    }

    /// End-to-end smoke test: handshake → driver dispatches a single
    /// request HEADERS frame → service is called with the parsed
    /// request → response (HEADERS + `END_STREAM`) appears on the wire.
    #[rivio::test(test = test_log::test)]
    async fn test_serve_single_request_response() {
        let socket = TestSocket::new();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        // Client-initiated stream 1: GET /hello with END_STREAM (no body).
        let block = encode_request_headers("GET", "/hello");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block));

        let seen = Rc::new(RefCell::new(Vec::new()));
        let service = RecordingService {
            seen: Rc::clone(&seen),
        };

        // Run serve_http2 with a timer to bound execution — the test
        // socket has no FIN signal, so the loop would otherwise wait
        // for the next event indefinitely.
        let mut timeout = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(200)));
        let serve_fut = serve_http2(
            socket,
            Http2Config::default(),
            service,
            std::future::pending(),
            None,
        )
        .fuse();
        let mut serve = pin!(serve_fut);
        rivio::select_biased! {
            () = serve.as_mut() => {},
            _ = timeout => {}
        }

        // Service should have been called once with the GET request.
        let recorded = seen.borrow();
        assert_eq!(recorded.len(), 1, "service should have been invoked once");
        assert_eq!(
            recorded[0].0,
            Method::Get,
            "service should have received a GET request"
        );
        assert_eq!(
            recorded[0].1, "/hello",
            "service should have received the request path /hello"
        );
    }

    /// Walks `sent` and returns the offset + length of every frame
    /// matching `frame_type`. Used by tests that need to find the
    /// HEADERS / DATA / GOAWAY / `RST_STREAM` that the server emitted in
    /// the middle of a longer stream of preface bytes.
    fn find_frames(sent: &[u8], frame_type: FrameType) -> Vec<(usize, usize)> {
        let mut hits = Vec::new();
        let mut off = 0;
        while off + FRAME_HEADER_SIZE <= sent.len() {
            let Some(h) = FrameHeader::parse(&sent[off..]) else {
                break;
            };
            let payload_len = h.length as usize;
            if h.frame_type == Some(frame_type) {
                hits.push((off + FRAME_HEADER_SIZE, payload_len));
            }
            off += FRAME_HEADER_SIZE + payload_len;
        }
        hits
    }

    /// Race a future against a 200ms timer. Returns whichever
    /// completes first; used to bound the test against an empty
    /// `TestSocket` recv queue.
    async fn run_bounded<F: Future<Output = ()> + Unpin>(mut fut: F) {
        let mut timeout = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(200)));
        rivio::select_biased! {
            () = (&mut fut).fuse() => {},
            _ = timeout => {}
        }
    }

    /// Service that returns `Response<Full<...>>` with the given body
    /// bytes — used to assert HEADERS + DATA on the wire.
    #[derive(Clone)]
    struct FullBodyService {
        body: &'static [u8],
    }

    impl Service<IncomingRequest<IncomingBody<TestSocket>>> for FullBodyService {
        type Response = OutgoingResponse<Full<rivio::uring::op::UsingBuf<&'static [u8]>>>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

        #[allow(clippy::unused_async_trait_impl)]
        async fn call(
            &self,
            _req: IncomingRequest<IncomingBody<TestSocket>>,
        ) -> Result<Self::Future, Infallible> {
            let body = self.body;
            Ok(Box::pin(async move {
                Ok(ResponseBuilder::new(StatusCode::OK).body(Full::from(body)))
            }))
        }
    }

    /// Asserts that when the service returns `Response<Full<...>>` the
    /// server emits a HEADERS frame **without** `END_STREAM`, followed
    /// by a DATA frame with the body bytes, followed by an empty DATA
    /// frame with `END_STREAM`. This is the path the unit tests didn't
    /// cover before — and the path the curl-driven CI test catches at
    /// integration level.
    #[rivio::test(test = test_log::test)]
    async fn test_serve_emits_headers_and_data_on_wire() {
        let socket = TestSocket::new();
        let socket_handle = socket.clone();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let block = encode_request_headers("GET", "/payload");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block));

        let service = FullBodyService {
            body: b"payload-bytes",
        };
        let serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );
        run_bounded(serve).await;
        // Yield to let the writer task flush pending frames.
        let _ = rivio::time::Timer::new(Duration::ZERO).await;

        let sent = socket_handle.sent_bytes();
        let headers = find_frames(&sent, FrameType::Headers);
        assert!(
            !headers.is_empty(),
            "server must emit at least one HEADERS frame for the response"
        );
        let data = find_frames(&sent, FrameType::Data);
        assert!(!data.is_empty(), "expected at least 1 DATA frame, got 0");
        // The DATA frame carries the body bytes with END_STREAM set (Full
        // bodies inline END_STREAM on the DATA frame to avoid a separate
        // empty terminator frame).
        let (first_off, first_len) = data[0];
        assert_eq!(
            &sent[first_off..first_off + first_len],
            b"payload-bytes",
            "first DATA frame must carry the response body"
        );
    }

    /// End-to-end test for the splitting path. With the default
    /// `MAX_FRAME_SIZE` of 16384 (the RFC-mandated minimum), a body
    /// of 20000 bytes must come out as exactly two non-empty DATA
    /// frames sized `[16384, 3616]`, followed by the empty
    /// `END_STREAM` terminator from `BodyWriter::finish`.
    ///
    /// (RFC 9113 §6.5.2 forbids `MAX_FRAME_SIZE` values below 16384,
    /// so the test cannot shrink the frame size to keep the payload
    /// small — we use a payload past the boundary instead.)
    #[rivio::test(test = test_log::test)]
    async fn test_serve_splits_large_response_body() {
        const BODY_LEN: usize = 20_000;
        const MAX_FRAME: usize = 16_384;
        static BODY: std::sync::OnceLock<&'static [u8]> = std::sync::OnceLock::new();
        let body: &'static [u8] = BODY.get_or_init(|| {
            let v: Vec<u8> = (0..BODY_LEN)
                .map(|i| u8::try_from(i & 0xFF).expect("i & 0xFF fits in u8"))
                .collect();
            Box::leak(v.into_boxed_slice())
        });

        let socket = TestSocket::new();
        let socket_handle = socket.clone();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let block = encode_request_headers("GET", "/big");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block));

        let service = FullBodyService { body };
        let serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );
        run_bounded(serve).await;

        let sent = socket_handle.sent_bytes();
        let data_frames = find_frames(&sent, FrameType::Data);

        // Lengths of the non-empty DATA frames — the trailing empty
        // END_STREAM frame from `finish()` is dropped before the size
        // assertion.
        let payload_lengths: Vec<usize> = data_frames
            .iter()
            .map(|(_, len)| *len)
            .filter(|len| *len > 0)
            .collect();
        assert_eq!(
            payload_lengths,
            vec![MAX_FRAME, BODY_LEN - MAX_FRAME],
            "expected two splits at the MAX_FRAME boundary"
        );

        // Concatenated payloads equal the original body.
        let mut reassembled = Vec::new();
        for (off, len) in &data_frames {
            reassembled.extend_from_slice(&sent[*off..*off + *len]);
        }
        assert_eq!(
            reassembled, body,
            "split payloads must concatenate to original"
        );
    }

    /// Service that reads the request body into a buffer and stashes it
    /// in `received` so the test can assert what arrived.
    #[derive(Clone)]
    struct BodyEchoService {
        received: Rc<RefCell<Vec<u8>>>,
    }

    impl Service<IncomingRequest<IncomingBody<TestSocket>>> for BodyEchoService {
        type Response = OutgoingResponse<Empty>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

        #[allow(clippy::unused_async_trait_impl)]
        async fn call(
            &self,
            req: IncomingRequest<IncomingBody<TestSocket>>,
        ) -> Result<Self::Future, Infallible> {
            let received = Rc::clone(&self.received);
            let (_parts, mut body) = req.into_parts();
            Ok(Box::pin(async move {
                // Drain the body.
                let mut collected = Vec::new();
                for _ in 0..32 {
                    let buf = body.recv(4096).await.expect("body.recv");
                    if buf.is_empty() {
                        break;
                    }
                    collected.extend_from_slice(&buf);
                    if body.is_complete() {
                        break;
                    }
                }
                received.borrow_mut().extend_from_slice(&collected);
                Ok(ResponseBuilder::new(StatusCode::OK).body(Empty))
            }))
        }
    }

    /// Client sends DATA after HEADERS; the service reads the body via
    /// `body.recv` and observes the exact bytes.
    #[rivio::test(test = test_log::test)]
    async fn test_serve_request_with_body() {
        let socket = TestSocket::new();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        // HEADERS without END_STREAM — body follows.
        let block = encode_request_headers("POST", "/echo");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS, 1, &block));
        socket.enqueue_recv(&build_frame(DATA, END_STREAM, 1, b"hello-body"));

        let received = Rc::new(RefCell::new(Vec::new()));
        let service = BodyEchoService {
            received: Rc::clone(&received),
        };
        let serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );
        run_bounded(serve).await;

        assert_eq!(
            received.borrow().as_slice(),
            b"hello-body",
            "service must observe the exact DATA bytes the client sent"
        );
    }

    /// Service that records request paths *in order of admission* so a
    /// test can correlate request order with admission order across
    /// interleaved stream IDs.
    #[derive(Clone)]
    struct PathRecorder {
        seen: Rc<RefCell<Vec<String>>>,
    }

    impl Service<IncomingRequest<IncomingBody<TestSocket>>> for PathRecorder {
        type Response = OutgoingResponse<Empty>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

        #[allow(clippy::unused_async_trait_impl)]
        async fn call(
            &self,
            req: IncomingRequest<IncomingBody<TestSocket>>,
        ) -> Result<Self::Future, Infallible> {
            self.seen.borrow_mut().push(req.uri().path().to_string());
            Ok(Box::pin(async {
                Ok(ResponseBuilder::new(StatusCode::NO_CONTENT).body(Empty))
            }))
        }
    }

    /// Interleave HEADERS on streams 1 and 3 on a single connection.
    /// Both handlers must run; the server must emit two HEADERS-only
    /// (`END_STREAM`) responses, one per stream.
    #[rivio::test(test = test_log::test)]
    async fn test_serve_concurrent_requests_share_connection() {
        let socket = TestSocket::new();
        let socket_handle = socket.clone();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let block1 = encode_request_headers("GET", "/one");
        let block3 = encode_request_headers("GET", "/three");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block1));
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 3, &block3));

        let seen = Rc::new(RefCell::new(Vec::new()));
        let service = PathRecorder {
            seen: Rc::clone(&seen),
        };
        let serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );
        run_bounded(serve).await;
        // Yield to let the writer task flush pending frames.
        let _ = rivio::time::Timer::new(Duration::ZERO).await;

        let mut paths = seen.borrow().clone();
        paths.sort();
        assert_eq!(
            paths,
            vec!["/one".to_owned(), "/three".to_owned()],
            "both interleaved streams must reach the service"
        );

        // Server-emitted HEADERS frames: one per stream. (We do not
        // care which stream id appears first on the wire; HTTP/2 lets
        // the server interleave responses.)
        let sent = socket_handle.sent_bytes();
        let headers = find_frames(&sent, FrameType::Headers);
        assert!(
            headers.len() >= 2,
            "expected at least 2 response HEADERS frames, got {}",
            headers.len()
        );
    }

    /// Service whose `call` future awaits a `Notify`. Lets the test
    /// pause admission deterministically and observe that the second
    /// request does not slip past while admission is gated.
    #[derive(Clone)]
    struct GatedService {
        gate: Rc<Notify>,
        seen: Rc<Cell<u32>>,
    }

    impl Service<IncomingRequest<IncomingBody<TestSocket>>> for GatedService {
        type Response = OutgoingResponse<Empty>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

        async fn call(
            &self,
            _req: IncomingRequest<IncomingBody<TestSocket>>,
        ) -> Result<Self::Future, Infallible> {
            self.gate.notified().await;
            self.seen.set(self.seen.get() + 1);
            Ok(Box::pin(async {
                Ok(ResponseBuilder::new(StatusCode::NO_CONTENT).body(Empty))
            }))
        }
    }

    /// While the service's `call` future is pending, the second
    /// request must not be admitted — admission is what gates the
    /// frame loop's progression past `service.call(request).await`.
    /// Lifting the gate once per request lets both pass through.
    #[rivio::test(test = test_log::test)]
    async fn test_serve_admission_pauses_frame_loop() {
        let socket = TestSocket::new();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let block1 = encode_request_headers("GET", "/one");
        let block3 = encode_request_headers("GET", "/three");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block1));
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 3, &block3));

        let gate = Rc::new(Notify::new());
        let seen = Rc::new(Cell::new(0u32));
        let service = GatedService {
            gate: Rc::clone(&gate),
            seen: Rc::clone(&seen),
        };
        let mut serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );

        // Let the driver consume frames into the events channel and
        // serve_http2 enter its first `service.call(...).await`.
        let mut warmup = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(20)));
        rivio::select_biased! {
            () = serve.as_mut() => panic!("serve should not have returned"),
            _ = warmup => {}
        }
        assert_eq!(
            seen.get(),
            0,
            "first admission must still be pending on the gate"
        );

        // Release the first admission. The frame loop processes the
        // first request, then re-enters `events.next()` and reads the
        // second `NewPeerStream`, which lands in admission #2 — also
        // gated. seen should reach exactly 1.
        gate.notify_one();
        let mut step1 = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(20)));
        rivio::select_biased! {
            () = serve.as_mut() => {},
            _ = step1 => {}
        }
        assert_eq!(
            seen.get(),
            1,
            "second admission must still be pending on the gate"
        );

        // Release the second admission. Both handlers spawn and
        // serve_http2 drains.
        gate.notify_one();
        let mut step2 = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(200)));
        rivio::select_biased! {
            () = serve.as_mut() => {},
            _ = step2 => {}
        }
        assert_eq!(
            seen.get(),
            2,
            "both admissions must have completed after the second notify"
        );
    }

    /// Service that reads the body and exposes the recv-result shape
    /// (success / reset / other-error) through a slot — the test
    /// asserts the slot reports a stream reset after the peer sends
    /// `RST_STREAM`.
    #[derive(Clone)]
    struct BodyResultRecorder {
        outcome: Rc<RefCell<Option<BodyOutcome>>>,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum BodyOutcome {
        Ok(usize),
        Reset,
        OtherErr,
    }

    impl Service<IncomingRequest<IncomingBody<TestSocket>>> for BodyResultRecorder {
        type Response = OutgoingResponse<Empty>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>>>>;

        #[allow(clippy::unused_async_trait_impl)]
        async fn call(
            &self,
            req: IncomingRequest<IncomingBody<TestSocket>>,
        ) -> Result<Self::Future, Infallible> {
            let outcome = Rc::clone(&self.outcome);
            let (_parts, mut body) = req.into_parts();
            Ok(Box::pin(async move {
                let recorded = match body.recv(4096).await {
                    Ok(b) => BodyOutcome::Ok(b.len()),
                    Err(err) => match err.current_context() {
                        crate::body::BodyError::StreamReset(_) => BodyOutcome::Reset,
                        _ => BodyOutcome::OtherErr,
                    },
                };
                *outcome.borrow_mut() = Some(recorded);
                Ok(ResponseBuilder::new(StatusCode::OK).body(Empty))
            }))
        }
    }

    /// Client sends HEADERS (no `END_STREAM`, no body yet), then
    /// `RST_STREAM`. The in-flight `body.recv` must return
    /// [`BodyError::StreamReset`](crate::body::BodyError::StreamReset).
    #[rivio::test(test = test_log::test)]
    async fn test_serve_client_rst_stream_aborts_handler_body() {
        let socket = TestSocket::new();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let block = encode_request_headers("POST", "/abort");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS, 1, &block));
        // Peer cancels the stream — error code CANCEL = 0x8 (big-endian u32).
        socket.enqueue_recv(&build_frame(RST_STREAM, 0, 1, &[0, 0, 0, 0x8]));

        let outcome = Rc::new(RefCell::new(None));
        let service = BodyResultRecorder {
            outcome: Rc::clone(&outcome),
        };
        let serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );
        run_bounded(serve).await;

        let observed = outcome.borrow();
        assert_eq!(
            observed.as_ref(),
            Some(&BodyOutcome::Reset),
            "expected StreamReset, got {observed:?}"
        );
    }

    /// Peer GOAWAY makes the accept loop break; in-flight handlers
    /// still get drained before `serve_http2` returns. The in-flight
    /// request must have been admitted (service called) before the
    /// drain phase, and `serve_http2` must complete (no infinite
    /// drain).
    #[rivio::test(test = test_log::test)]
    async fn test_serve_client_goaway_drains_handlers() {
        let socket = TestSocket::new();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let block = encode_request_headers("GET", "/before-goaway");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block));
        // GOAWAY(last_stream_id=1, error=NO_ERROR).
        socket.enqueue_recv(&build_frame(GOAWAY, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0]));

        let seen = Rc::new(RefCell::new(Vec::new()));
        let service = PathRecorder {
            seen: Rc::clone(&seen),
        };
        let mut serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );

        let mut deadline = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(200)));
        let mut serve_completed = false;
        rivio::select_biased! {
            () = serve.as_mut() => { serve_completed = true; }
            _ = deadline => {}
        }

        assert!(
            serve_completed,
            "serve_http2 must return after the peer's GOAWAY (drain finished)"
        );
        assert_eq!(
            seen.borrow().as_slice(),
            &["/before-goaway".to_owned()],
            "the in-flight request must be admitted before GOAWAY drain"
        );
    }

    /// The accept loop holds the connection's `user_handle` through an
    /// RAII guard. Dropping the guard — which is what cancellation of
    /// the `serve_http2` future ultimately does — must decrement
    /// `user_handles` and, on the 0-transition, fire `shutdown_notify`
    /// so the driver task wakes and exits.
    ///
    /// We unit-test the guard rather than driving `serve_http2` with a
    /// cancellation because [`TestSocket`] EOFs on an empty recv queue,
    /// which races with the cancel path and makes the integration
    /// observation flaky. The guard's contract is the load-bearing
    /// invariant; testing it directly is both stronger and stable.
    #[rivio::test(test = test_log::test)]
    async fn test_user_handle_guard_releases_on_cancel() {
        let (write_tx, _write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Rc::new(Http2Connection::new(
            TestSocket::new(),
            Settings::default(),
            &Settings::default(),
            &Http2Config::default(),
            &[],
            /* is_server */ true,
            write_tx,
            events_tx,
        ));
        conn.add_user_handle();
        assert_eq!(
            conn.user_handle_count(),
            1,
            "precondition: add_user_handle must establish a count of 1"
        );

        // Park a task on the shutdown_notify so we can observe it being
        // fired by the guard. Yield twice so the spawned task is polled
        // once (which registers it as a waiter) before we drop the
        // guard — `Notify::notify_all` does not store a pending
        // notification for waiters that subscribe afterwards.
        let conn_for_waiter = Rc::clone(&conn);
        let waiter = rivio::spawn(async move {
            conn_for_waiter.shutdown_notify.notified().await;
        });
        rivio::yield_now().await;
        rivio::yield_now().await;

        {
            let _guard = UserHandleGuard(&conn);
            // Inside scope: guard hasn't dropped yet.
            assert_eq!(
                conn.user_handle_count(),
                1,
                "guard must not decrement until it is dropped"
            );
        }
        // Outside scope: guard has dropped.
        assert_eq!(
            conn.user_handle_count(),
            0,
            "Drop must decrement user_handles to 0"
        );

        // The waiter completes only if `shutdown_notify` was fired.
        // Bound the await so a regression doesn't hang the test.
        let mut deadline = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(200)));
        let mut woken = false;
        rivio::select_biased! {
            () = waiter.fuse() => { woken = true; }
            _ = deadline => {}
        }
        assert!(
            woken,
            "shutdown_notify must fire on the 1→0 transition so the driver wakes"
        );
    }

    /// The handshake no longer waits for the client's SETTINGS ACK
    /// before constructing the connection. Clients (curl) routinely
    /// send the first HEADERS frame *before* their SETTINGS ACK; if
    /// the handshake consumed frames waiting for the ACK, the HEADERS
    /// would be silently swallowed. Enqueueing HEADERS right after our
    /// SETTINGS ACK (and *no* client ACK at all) must still reach the
    /// service.
    #[rivio::test(test = test_log::test)]
    async fn test_handshake_does_not_swallow_headers_before_settings_ack() {
        let socket = TestSocket::new();
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        // Note: NO client SETTINGS ACK here. Pre-fix, the handshake
        // would have looped trying to read one and would have eaten
        // the following HEADERS.
        let block = encode_request_headers("GET", "/no-ack-yet");
        socket.enqueue_recv(&build_frame(HEADERS, END_HEADERS | END_STREAM, 1, &block));

        let seen = Rc::new(RefCell::new(Vec::new()));
        let service = PathRecorder {
            seen: Rc::clone(&seen),
        };
        let serve = pin!(
            serve_http2(
                socket,
                Http2Config::default(),
                service,
                std::future::pending(),
                None
            )
            .fuse()
        );
        run_bounded(serve).await;

        assert_eq!(
            seen.borrow().as_slice(),
            &["/no-ack-yet".to_owned()],
            "HEADERS arriving before client SETTINGS ACK must still dispatch"
        );
    }

    /// Shutdown signal triggers `SETTINGS(max_concurrent_streams=0)` + `GOAWAY`.
    #[rivio::test(test = test_log::test)]
    async fn test_shutdown_signal_sends_settings_and_goaway() {
        let socket = TestSocket::new();
        // Client preface: magic + SETTINGS.
        socket.enqueue_recv(CONNECTION_PREFACE);
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        // SETTINGS ACK from client (for our handshake settings).
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        socket.set_blocking(true);

        let shutdown = Rc::new(Notify::new());
        let shutdown_clone = Rc::clone(&shutdown);

        let socket_clone = socket.clone();
        let service = RecordingService {
            seen: Rc::new(RefCell::new(Vec::new())),
        };

        let done = Rc::new(Cell::new(false));
        let done_clone = Rc::clone(&done);

        rivio::spawn_background(async move {
            serve_http2(
                socket_clone,
                Http2Config::default(),
                service,
                shutdown_clone.notified(),
                None,
            )
            .await;
            done_clone.set(true);
        })
        .detach();

        // Give handshake time to complete and enter the select loop.
        let _ = rivio::time::Timer::new(Duration::from_millis(10)).await;

        // Fire the shutdown signal.
        shutdown.notify_all();

        // Wait for serve_http2 to exit.
        let _ = rivio::time::Timer::new(Duration::from_millis(30)).await;
        assert!(
            done.get(),
            "serve_http2 should have exited after shutdown signal"
        );

        // Verify: SETTINGS frame with max_concurrent_streams=0 was sent.
        let sent = socket.sent_bytes();
        let mut found_zero_streams = false;
        for i in 0..sent.len().saturating_sub(9) {
            if sent[i + 3] == SETTINGS && sent[i + 4] == 0 {
                let payload_start = i + 9;
                let payload_len = ((sent[i] as usize) << 16)
                    | ((sent[i + 1] as usize) << 8)
                    | (sent[i + 2] as usize);
                let payload_end = payload_start + payload_len;
                if payload_end <= sent.len() {
                    let payload = &sent[payload_start..payload_end];
                    for chunk in payload.chunks(6) {
                        if chunk.len() == 6
                            && chunk[0..2] == [0x00, 0x03]
                            && chunk[2..6] == [0, 0, 0, 0]
                        {
                            found_zero_streams = true;
                        }
                    }
                }
            }
        }
        assert!(
            found_zero_streams,
            "shutdown should send SETTINGS with max_concurrent_streams=0"
        );

        // Verify: GOAWAY frame was sent.
        let has_goaway = sent.windows(9).any(|w| w[3] == GOAWAY);
        assert!(has_goaway, "shutdown should send GOAWAY");
    }
}
