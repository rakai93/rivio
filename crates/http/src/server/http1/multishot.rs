//! Multishot recvmsg variant of the HTTP/1.1 server loop.
//!
//! [`serve_http1_multishot`] uses a single `recvmsg_multishot` operation for the
//! entire connection lifetime, delivering data into provided buffers with one
//! CQE per arrival — eliminating per-request SQE submission overhead.

use std::convert::Infallible;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;

use bytes::Buf;
use error_stack::Report;
use rivio::memory::io::{IoBuffer, IoMemory};
use rivio::net::socket::SocketMethods;
use rivio::uring::memory::provided_buffer::Group;
use rivio::uring::op::{RecvMsgFlags, RecvMsgMultishotModifier};
use rivio_codec::BufAccumulator;
use rivio_codec::parser::drive_once::{DriveError, drive_once};
use rivio_service::Service;

use crate::body::incoming::{BodyFraming, IncomingBody};
use crate::body::outgoing::OutgoingBody;
use crate::codec::http1::decoder::Http1RequestHeadDecoder;
use crate::codec::http1::state::Http1ConnState;
use crate::request::{IncomingRequest, Request};
use crate::response::OutgoingResponse;
use crate::status::StatusCode;

use super::{ConnectionError, Http1Config, parts_indicate_close, send_response};

/// Result of a connection that was upgraded via HTTP/1.1 101 Switching Protocols
/// while using the multishot server loop.
///
/// Contains the socket and any leftover buffers that were received after the
/// upgrade response was sent but before the multishot stream was drained.
#[derive(Debug)]
pub struct MultishotUpgraded<S> {
    socket: S,
    leftover: Vec<IoBuffer>,
}

impl<S> MultishotUpgraded<S> {
    /// Returns a reference to the underlying socket.
    pub fn socket(&self) -> &S {
        &self.socket
    }

    /// Returns a mutable reference to the underlying socket.
    pub fn socket_mut(&mut self) -> &mut S {
        &mut self.socket
    }

    /// Consumes this wrapper and returns the raw socket.
    pub fn into_socket(self) -> S {
        self.socket
    }

    /// Returns any data buffers that were received between the upgrade response
    /// and the multishot stream being drained.
    pub fn leftover(&self) -> &[IoBuffer] {
        &self.leftover
    }

    /// Consumes this wrapper and returns the socket and leftover buffers.
    pub fn into_parts(self) -> (S, Vec<IoBuffer>) {
        (self.socket, self.leftover)
    }
}

/// Serves HTTP/1.1 requests on a connection using multishot recvmsg.
///
/// This is a kernel 6.1+ alternative to [`super::serve_http1`] that uses a
/// single `recvmsg_multishot` operation for the entire connection lifetime,
/// reducing per-request I/O submission overhead.
///
/// # Buffer group sizing
///
/// Each provided buffer chunk must be large enough for the `io_uring_recvmsg_out`
/// header, socket address, control messages, and payload. For TLS connections,
/// [`TlsStream::recvmsg_many`](rivio_ktls::TlsStream) reserves at least
/// `CMSG_SPACE(1)` (24 bytes on `x86_64`) for kTLS control message headers —
/// this reduces usable payload space per buffer accordingly.
/// A chunk size of 8–16 KiB is recommended.
///
/// # Backpressure
///
/// When the provided buffer group is exhausted (all chunks in-use), the kernel
/// fails the multishot operation. This error propagates as a connection close.
///
/// # Panics
///
/// Panics if `Rc<Http1ConnState>` has outstanding clones when extracting
/// the socket after a 101 upgrade. This indicates the incoming body was not
/// fully consumed or dropped before the handler returned.
pub async fn serve_http1_multishot<S, Sock, B>(
    socket: Sock,
    config: Http1Config,
    service: S,
    group: Group<IoMemory>,
) -> Option<MultishotUpgraded<Sock>>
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

    // Ensure the provided buffer group has been registered with the kernel
    // before starting the multishot operation. Without this, the first poll
    // would fail because no buffers are available yet.
    rivio::await_group_ready(&group).await;

    state.start_multishot_stream(
        group,
        RecvMsgFlags::default(),
        RecvMsgMultishotModifier::default(),
    );

    tracing::debug!("H1 multishot connection opened");

    loop {
        // 1. Parse request headers (with keep-alive idle timeout).
        let (head, leftover) = match Box::pin(receive_request_head_multishot(&state, &config)).await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!("Closing multishot connection: {e}");
                break;
            }
        };

        // Check Connection: close before dispatching (request is moved into call).
        let close = parts_indicate_close(&head);

        // 2. Build Request<IncomingBody<Sock>>.
        let incoming = build_incoming_body_multishot(&head, state.clone(), &config, leftover);
        let (parts, ()) = head.into_parts();
        let request = Request::from_parts(parts, incoming);

        // 3. Dispatch to service (infallible).
        let response = service.call(request).await.unwrap().await.unwrap();

        // Capture status before sending (response is consumed by send_response).
        let is_upgrade = response.status() == StatusCode::SWITCHING_PROTOCOLS;

        // 4. Send response (boxed to reduce state machine size).
        if let Err(e) = Box::pin(send_response(state.socket(), response)).await {
            tracing::debug!("Closing multishot connection: {e}");
            break;
        }

        // 5. Handle upgrade: drain leftover buffers, extract socket.
        if is_upgrade && config.allow_upgrades {
            tracing::debug!("HTTP multishot upgrade accepted, handing off socket to caller");
            // TODO: drain any buffered results from the stream into leftover
            let leftover = Vec::new();
            let socket = Rc::try_unwrap(state)
                .unwrap_or_else(|_| {
                    panic!(
                        "serve_http1_multishot: Rc<Http1ConnState> should have strong_count == 1"
                    )
                })
                .into_socket();

            return Some(MultishotUpgraded { socket, leftover });
        }

        // 6. Connection: close or 101 without allow_upgrades → stop serving.
        if close {
            tracing::debug!("Connection: close requested, closing multishot connection");
            break;
        }
        if is_upgrade {
            tracing::debug!(
                "101 upgrade response sent but allow_upgrades=false; closing connection"
            );
            break;
        }
    }

    None
}

/// Receives request headers from the multishot stream with keep-alive timeout.
///
/// Polls `state.poll_stream()` for buffers, scanning each for the `\r\n\r\n`
/// header terminator. Uses [`BufAccumulator`] to manage buffer chain and
/// [`Http1RequestHeadDecoder`] for parsing.
async fn receive_request_head_multishot<S: SocketMethods>(
    state: &Rc<Http1ConnState<S>>,
    config: &Http1Config,
) -> Result<(IncomingRequest<()>, BufAccumulator), Report<ConnectionError>> {
    let mut decoder = Http1RequestHeadDecoder::new(config.max_header_count, config.max_header_size);
    let mut acc = BufAccumulator::new();

    // Race the first stream poll against the keep-alive timeout.
    let first = match rivio::time::timeout(config.keep_alive_timeout, poll_next_buf(state)).await {
        Err(_) => return Err(Report::new(ConnectionError::IdleTimeout)),
        Ok(None) => return Err(Report::new(ConnectionError::ConnectionClosed)),
        Ok(Some(Err(e))) => return Err(e.change_context(ConnectionError::Io)),
        Ok(Some(Ok(b))) => b,
    };

    if first.remaining() == 0 {
        return Err(Report::new(ConnectionError::ConnectionClosed));
    }

    acc.push(first);

    // Drive the decoder — subsequent polls are NOT raced against timeout.
    let (request, _header_len) = drive_once(&mut decoder, &mut acc, || async {
        match poll_next_buf(state).await {
            Some(Ok(b)) => Ok(b),
            Some(Err(e)) => Err(e),
            None => Ok(IoBuffer::empty()),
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

/// Builds an `IncomingBody` from request headers using the multishot body variant.
fn build_incoming_body_multishot<S: SocketMethods>(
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

    IncomingBody::http1_multishot(
        state,
        framing,
        remaining,
        config.max_header_size,
        needs_continue,
        leftover,
    )
}

/// Polls the multishot stream for the next application-data buffer.
///
/// Converts `RecvMsgMultishotResult` → `IoBuffer` via `into_buffer()`.
async fn poll_next_buf<S: SocketMethods>(
    state: &Http1ConnState<S>,
) -> Option<rivio::Result<IoBuffer>> {
    poll_fn(|cx| match state.poll_stream(cx) {
        Poll::Ready(Some(Ok(msg))) => Poll::Ready(Some(Ok(msg.into_buffer()))),
        Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
        Poll::Ready(None) => Poll::Ready(None),
        Poll::Pending => Poll::Pending,
    })
    .await
}
