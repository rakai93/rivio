//! Server-side HTTP/2 push support (RFC 9113 §8.4).
//!
//! When `Http2Config::enable_push` is `true` and the peer advertises
//! `SETTINGS_ENABLE_PUSH=1`, a [`Pusher`] can be obtained from the
//! request body via [`Pusher::from_request`]. The handler can use it to
//! proactively push resources to the client.

use std::fmt;
use std::rc::Rc;

use rivio::net::socket::SocketMethods;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::{BodyWriter, OutgoingBody};
use crate::codec::http2::connection::{Http2Connection, MuxState};
use crate::codec::http2::write_queue::{
    HeadersKind, send_headers_direct, send_push_promise_via_writer,
};
use crate::method::Method;
use crate::request::IncomingRequest;
use crate::request_builder::RequestBuilder;
use crate::response::OutgoingResponse;
use crate::version::Version;

/// Handle for pushing resources to the client on this HTTP/2 connection.
///
/// Obtained via [`Pusher::from_request`] when:
/// - The connection is HTTP/2,
/// - The server has [`Http2Config::enable_push`](crate::codec::http2::connection::Http2Config)
///   set to `true`, AND
/// - The peer's SETTINGS has `ENABLE_PUSH=1`.
///
/// # Example
///
/// ```no_run
/// # use rivio::net::socket::SocketMethods;
/// # use rivio_http::body::incoming::IncomingBody;
/// # use rivio_http::body::outgoing::Full;
/// # use rivio_http::request::IncomingRequest;
/// # use rivio_http::server::http2::Pusher;
/// # use rivio_http::prelude::{Method, Response};
/// async fn handler<S: SocketMethods + 'static>(req: IncomingRequest<IncomingBody<S>>) {
///     if let Some(pusher) = Pusher::from_request(&req) {
///         let css_response = Response::ok(Full::from(b"body{color:red}".as_slice()));
///         let _ = pusher.push_request(Method::Get, "/style.css")
///             .push(css_response).await;
///     }
/// }
/// ```
#[derive(Clone)]
pub struct Pusher<S: SocketMethods> {
    conn: Rc<Http2Connection<S>>,
    associated_stream_id: u32,
}

impl<S: SocketMethods> fmt::Debug for Pusher<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pusher")
            .field("associated_stream_id", &self.associated_stream_id)
            .finish_non_exhaustive()
    }
}

impl<S: SocketMethods + 'static> Pusher<S> {
    /// Constructs a `Pusher` from an incoming request if server push is
    /// available on this connection.
    ///
    /// Returns `None` if:
    /// - The request arrived over HTTP/1.1 (not HTTP/2).
    /// - The server did not configure `Http2Config::enable_push = true`.
    /// - The peer has disabled push (`SETTINGS_ENABLE_PUSH=0`).
    pub fn from_request(request: &IncomingRequest<IncomingBody<S>>) -> Option<Self> {
        let (conn, stream_id) = request.body().h2_push_context()?;
        Some(Self {
            conn,
            associated_stream_id: stream_id,
        })
    }

    /// Creates a push request builder for the given method and path.
    ///
    /// Returns a [`PushRequest`] that supports `.header()` chaining and
    /// is finalized with `.push(response)`. See the [`Pusher`] struct
    /// documentation for a complete usage example.
    pub fn push_request(&self, method: Method, path: &str) -> PushRequest<'_, S> {
        let buf = rivio::alloc_io_buffer(method.as_str().len() + 1 + path.len() + 12 + 128);
        let builder = RequestBuilder::new(buf, method, path, Version::H2);
        PushRequest {
            pusher: self,
            builder,
        }
    }
}

/// A push promise request builder.
///
/// Created via [`Pusher::push_request`]. Supports `.header()` chaining
/// and is finalized by calling [`.push(response)`](Self::push).
#[must_use]
pub struct PushRequest<'a, S: SocketMethods> {
    pusher: &'a Pusher<S>,
    builder: RequestBuilder,
}

impl<S: SocketMethods> fmt::Debug for PushRequest<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PushRequest")
            .field("pusher", &self.pusher)
            .finish_non_exhaustive()
    }
}

impl<S: SocketMethods + 'static> PushRequest<'_, S> {
    /// Appends a header to the push promise.
    pub fn header(mut self, name: &str, value: &[u8]) -> Self {
        self.builder.header(name, value);
        self
    }

    /// Sends the `PUSH_PROMISE` and delivers the response on the promised stream.
    ///
    /// # Errors
    ///
    /// Returns [`PushError`] if:
    /// - The connection is closing or draining.
    /// - Push stream IDs are exhausted.
    /// - The peer disabled push via a runtime SETTINGS update.
    /// - An I/O error occurred.
    ///
    /// # Panics
    ///
    /// Panics if the response status code is not a valid HTTP status code
    /// (should never occur since `StatusCode` validates on construction).
    pub async fn push<B: OutgoingBody<S>>(
        self,
        response: OutgoingResponse<B>,
    ) -> Result<(), PushError>
    where
        B::Error: fmt::Debug,
    {
        let conn = &self.pusher.conn;
        let associated_stream_id = self.pusher.associated_stream_id;

        // Re-check peer push support (may have been disabled via runtime SETTINGS).
        if !conn.peer_push_enabled() {
            tracing::debug!(associated_stream_id, "Push aborted: peer has disabled push");
            return Err(PushError::PushDisabled);
        }

        if conn.state() != MuxState::Active {
            tracing::debug!(associated_stream_id, "Push aborted: connection is closing");
            return Err(PushError::ConnectionClosed);
        }

        // Allocate an even-numbered stream ID for the pushed response.
        let Some(promised_stream_id) = conn.allocate_stream_id().await else {
            tracing::debug!(
                associated_stream_id,
                "Push aborted: stream ID space exhausted"
            );
            return Err(PushError::StreamIdExhausted);
        };

        tracing::debug!(
            associated_stream_id,
            promised_stream_id,
            "Sending PUSH_PROMISE"
        );

        // Build the request head from the builder's method + path.
        let request = self.builder.body(());
        let (request_head, ()) = request.into_parts();

        // Send PUSH_PROMISE frame.
        send_push_promise_via_writer(
            conn.write_tx(),
            associated_stream_id,
            promised_stream_id,
            request_head,
            Some(b"https".to_vec()),
        )
        .await
        .map_err(|_| PushError::Io)?;

        // Register the stream's send window (for flow control on DATA frames).
        conn.register_stream_send_window(promised_stream_id);

        // Send the response on the promised stream.
        let (head, body) = response.into_parts();
        let has_body = body.content_length() != Some(0);

        send_headers_direct(
            conn,
            promised_stream_id,
            HeadersKind::Response {
                status: head.status(),
                head,
            },
            !has_body,
        )
        .await
        .map_err(|_| PushError::Io)?;

        if has_body {
            let trailers = body.trailers();
            let max_frame_size = conn.peer_max_frame_size();
            let mut writer = BodyWriter::http2(conn, promised_stream_id, max_frame_size, None);
            body.write_to(&mut writer)
                .await
                .map_err(|_| PushError::Io)?;
            writer
                .finish(trailers.as_ref())
                .await
                .map_err(|_| PushError::Io)?;
        }

        conn.remove_stream_send_window(promised_stream_id);
        conn.decrement_active_streams();
        tracing::debug!(
            associated_stream_id,
            promised_stream_id,
            "Server push completed"
        );

        Ok(())
    }
}

/// Error returned by [`PushRequest::push`].
#[derive(Debug, thiserror::Error)]
pub enum PushError {
    /// The connection is closed or draining — no new pushes can be sent.
    #[error("connection closed or draining")]
    ConnectionClosed,
    /// Push stream IDs have been exhausted (31-bit even ID space full).
    #[error("push stream ID space exhausted")]
    StreamIdExhausted,
    /// The peer disabled push via a runtime `SETTINGS(ENABLE_PUSH=0)`
    /// update after the `Pusher` was created.
    #[error("peer has disabled server push")]
    PushDisabled,
    /// An I/O error occurred while sending the push frames.
    #[error("I/O error sending push")]
    Io,
}
