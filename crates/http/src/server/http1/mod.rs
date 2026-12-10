//! Server-side HTTP/1.1 connection.
//!
//! Handles request parsing and response writing for a single TCP connection
//! with keep-alive support.

#[cfg(kernel_6_1)]
pub mod multishot;
pub mod upgrade;

use std::convert::Infallible;
use std::rc::Rc;
use std::time::Duration;

use bytes::Buf;
use error_stack::{Report, ResultExt};
use rivio::net::socket::SocketMethods;
use rivio::uring::op::RecvFlags;
use rivio_codec::BufAccumulator;
use rivio_codec::parser::drive_once::{DriveError, drive_once};
use rivio_service::Service;

use crate::body::incoming::{BodyFraming, IncomingBody};
use crate::body::outgoing::OutgoingBody;
use crate::codec::http1;
use crate::codec::http1::decoder::Http1RequestHeadDecoder;
use crate::codec::http1::state::Http1ConnState;
use crate::request::{IncomingRequest, Request};
use crate::response::OutgoingResponse;
use crate::status::StatusCode;

use self::upgrade::Upgraded;

/// Server-side HTTP/1.1 connection error.
#[derive(Debug, thiserror::Error)]
pub enum ConnectionError {
    /// An I/O error occurred.
    #[error("I/O error")]
    Io,

    /// The remote peer closed the connection.
    #[error("connection closed by peer")]
    ConnectionClosed,

    /// The request was malformed.
    #[error("malformed request")]
    MalformedRequest,

    /// Request headers exceeded the size limit.
    #[error("request headers too large")]
    HeaderTooLarge,

    /// The keep-alive idle timeout expired.
    #[error("keep-alive timeout")]
    IdleTimeout,
}

#[allow(clippy::duration_suboptimal_units)] // from_mins is unstable
const DEFAULT_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(60);

/// Configuration for the HTTP/1.1 connection handler.
#[derive(Debug, Clone)]
pub struct Http1Config {
    /// Maximum total size of request headers in bytes.
    pub max_header_size: usize,

    /// Maximum number of individual request headers.
    pub max_header_count: usize,

    /// Idle timeout between requests on a keep-alive connection.
    pub keep_alive_timeout: Duration,

    /// Whether to allow HTTP Upgrade (101 Switching Protocols) requests.
    ///
    /// When `true`, if the service handler returns a `101` response,
    /// [`serve_http1`] sends the response, extracts the underlying socket, and
    /// returns `Some(Upgraded)` so the caller can drive the new protocol.
    ///
    /// When `false` (default), a handler-generated 101 response is sent
    /// normally but the loop exits without extracting the socket (returns
    /// `None`).
    pub allow_upgrades: bool,
}

impl Default for Http1Config {
    fn default() -> Self {
        Self {
            max_header_size: 64 * 1024,
            max_header_count: 128,
            keep_alive_timeout: DEFAULT_KEEP_ALIVE_TIMEOUT,
            allow_upgrades: false,
        }
    }
}

/// Serves HTTP/1.1 requests on a connection using the provided service.
///
/// Parses requests, dispatches to `service`, and sends responses in a
/// keep-alive loop until the connection is closed or an error occurs.
/// All errors are logged internally — this function never returns an error.
///
/// Returns `Some(Upgraded)` if [`Http1Config::allow_upgrades`] is `true` and
/// the service handler returned a `101 Switching Protocols` response. The
/// caller can then drive the negotiated protocol on the extracted socket.
/// Returns `None` in all other cases (normal close, error, upgrade disabled).
///
/// # Panics
///
/// Panics (framework bug) if `Rc<Http1ConnState>` has outstanding clones
/// when extracting the socket after a 101 upgrade. This indicates the
/// incoming body was not fully consumed or dropped before the handler
/// returned.
///
/// The service must be infallible (`Error = Infallible`). Use
/// [`CatchErrorsLayer`](super::CatchErrorsLayer) to convert fallible
/// services.
pub async fn serve_http1<S, Sock, B>(
    socket: Sock,
    config: Http1Config,
    service: S,
) -> Option<Upgraded<Sock>>
where
    Sock: SocketMethods,
    S: Service<
            IncomingRequest<IncomingBody<Sock>>,
            Response = OutgoingResponse<B>,
            Error = Infallible,
        >,
    B: OutgoingBody<Sock>,
{
    let state = Rc::new(Http1ConnState::new(socket));
    let mut buf_size = 1024;

    tracing::debug!("H1 connection opened");

    loop {
        // 1. Parse request headers (with keep-alive idle timeout).
        let (head, leftover) =
            match Box::pin(receive_request_head(state.socket(), &config, &mut buf_size)).await {
                Ok(r) => r,
                Err(e) => {
                    tracing::debug!("Closing connection: {e}");
                    break;
                }
            };

        // Check Connection: close before dispatching (request is moved into call).
        let close = parts_indicate_close(&head);

        // 2. Build Request<IncomingBody<Sock>>.
        let incoming = build_incoming_body(&head, state.clone(), &config, leftover);
        let (parts, ()) = head.into_parts();
        let request = Request::from_parts(parts, incoming);

        // 3. Dispatch to service (infallible).
        let response = service.call(request).await.unwrap().await.unwrap();

        // Capture status before sending (response is consumed by send_response).
        let is_upgrade = response.status() == StatusCode::SWITCHING_PROTOCOLS;

        // 4. Send response (boxed to reduce state machine size).
        if let Err(e) = Box::pin(send_response(state.socket(), response)).await {
            tracing::debug!("Closing connection: {e}");
            break;
        }

        // 5. Handle upgrade: extract socket and return it to caller.
        if is_upgrade && config.allow_upgrades {
            tracing::debug!("HTTP upgrade accepted, handing off socket to caller");
            let socket = Rc::try_unwrap(state)
                .unwrap_or_else(|_| {
                    panic!("serve_http1: Rc<Http1ConnState> should have strong_count == 1")
                })
                .into_socket();

            return Some(Upgraded::new(socket));
        }

        // 6. Connection: close or 101 without allow_upgrades → stop serving.
        if close {
            tracing::debug!("Connection: close requested, closing connection");
            break;
        }
        if is_upgrade {
            tracing::debug!(
                "101 upgrade response sent but allow_upgrades=false; closing connection"
            );
            break;
        }
    }

    // State is dropped here. Callers should wrap the inner socket in
    // CloseGuard for silent close on cancellation/drop.
    None
}

/// Returns true if the request indicates the connection should be closed.
pub(crate) fn parts_indicate_close<Buf: AsRef<[u8]>, B>(request: &Request<Buf, B>) -> bool {
    request
        .headers()
        .get("connection")
        .is_some_and(|v| v.eq_ignore_ascii_case(b"close"))
}

/// Receives data from the socket and parses request headers, with keep-alive
/// idle timeout. Returns the parsed request head and any leftover bytes that
/// were read past the header terminator (body prefix) as a [`BufAccumulator`].
async fn receive_request_head<S: SocketMethods>(
    socket: &S,
    config: &Http1Config,
    buf_size: &mut usize,
) -> Result<(IncomingRequest<()>, BufAccumulator), Report<ConnectionError>> {
    let mut decoder = Http1RequestHeadDecoder::new(config.max_header_count, config.max_header_size);
    let mut acc = BufAccumulator::new();

    // Race the first recv against the keep-alive timeout.
    let first_buf = rivio::alloc_io_buffer(*buf_size);
    let first = rivio::time::timeout(
        config.keep_alive_timeout,
        socket.recv(first_buf, RecvFlags::empty()),
    )
    .await
    .map_err(|_| Report::new(ConnectionError::IdleTimeout))?
    .change_context(ConnectionError::Io)?;

    if first.remaining() == 0 {
        return Err(Report::new(ConnectionError::ConnectionClosed));
    }

    acc.push(first);

    // Drive the decoder — subsequent recvs are NOT raced against a timeout.
    let (request, _header_len) = drive_once(&mut decoder, &mut acc, || {
        *buf_size = (*buf_size * 2).min(config.max_header_size);
        let size = *buf_size;
        async move {
            let buf = rivio::alloc_io_buffer(size);
            socket.recv(buf, RecvFlags::empty()).await
        }
    })
    .await
    .map_err(|e| match e {
        DriveError::Decode(e) => {
            if e.current_context() == &crate::codec::http1::ParseError::HeaderTooLarge {
                e.change_context(ConnectionError::HeaderTooLarge)
            } else if e.current_context() == &crate::codec::http1::ParseError::IncompleteHeaders {
                e.change_context(ConnectionError::ConnectionClosed)
            } else {
                e.change_context(ConnectionError::MalformedRequest)
            }
        }
        DriveError::Recv(e) => e.change_context(ConnectionError::Io),
    })?;

    Ok((request, acc))
}

/// Builds an `IncomingBody` from request headers.
///
/// When the request carries `Expect: 100-continue`, the body is constructed
/// with `needs_continue = true` so it lazily sends `100 Continue` on the
/// first `recv()` call — allowing the service to reject early without
/// sending the interim response.
pub(crate) fn build_incoming_body<S: SocketMethods>(
    head: &IncomingRequest<()>,
    state: Rc<Http1ConnState<S>>,
    config: &Http1Config,
    leftover: BufAccumulator,
) -> IncomingBody<S> {
    let headers = head.headers();

    let needs_continue = headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case(b"100-continue"));

    let (framing, remaining) = if headers
        .get("transfer-encoding")
        .is_some_and(|te| te.eq_ignore_ascii_case(b"chunked"))
    {
        (BodyFraming::Chunked, 0)
    } else if let Some(len) = headers
        .get("content-length")
        .and_then(|cl| std::str::from_utf8(cl).ok())
        .and_then(|s| s.parse::<u64>().ok())
    {
        if len == 0 {
            (BodyFraming::Done, 0)
        } else {
            (BodyFraming::ContentLength, len)
        }
    } else {
        (BodyFraming::Done, 0)
    };

    IncomingBody::http1(
        state,
        framing,
        remaining,
        config.max_header_size,
        needs_continue,
        leftover,
        #[cfg(feature = "client")]
        None,
        #[cfg(feature = "client")]
        None,
    )
}

/// Serializes and sends a response on the socket (headers + body).
pub(crate) async fn send_response<S: SocketMethods, B: OutgoingBody<S>>(
    socket: &S,
    response: OutgoingResponse<B>,
) -> Result<(), Report<ConnectionError>> {
    http1::body_framing::send_response(socket, response)
        .await
        .change_context(ConnectionError::Io)
}
