//! Shared body framing logic for HTTP/1.1 connections.
//!
//! Determines the incoming body framing mode from headers and provides
//! a helper for sending outgoing bodies with proper header injection.

#[cfg(feature = "client")]
use std::rc::Rc;

use rivio::net::socket::SocketMethods;
#[cfg(feature = "client")]
use rivio_codec::BufAccumulator;

#[cfg(feature = "server")]
use bytes::BufMut;
#[cfg(feature = "server")]
use rivio::uring::op::SendFlags;

#[cfg(feature = "client")]
use crate::headers::Headers;
#[cfg(feature = "client")]
use crate::method::Method;
#[cfg(feature = "client")]
use crate::status::StatusCode;

#[cfg(feature = "client")]
use crate::body::incoming::{BodyFraming, IncomingBody};
#[cfg(feature = "server")]
use crate::body::outgoing::{BodyWriter, OutgoingBody};
#[cfg(feature = "client")]
use crate::codec::http1::state::Http1ConnState;

#[cfg(feature = "server")]
use crate::response::OutgoingResponse;

/// Determines the incoming body framing from headers.
///
/// For responses (client): `eof_on_missing = true` (no framing → EOF-delimited).
/// For requests (server): `eof_on_missing = false` (no framing → empty body).
///
/// When `needs_continue` is `true` (server-side, request had
/// `Expect: 100-continue`), the body lazily sends a `100 Continue`
/// response on the first `recv()` call.
///
/// # Note
///
/// This helper does **not** apply the HEAD / 1xx / 204 / 304 "no body"
/// shortcut from RFC 9112 §6.3 — those rules depend on the request method as
/// well as the response status, which the codec does not see. The client must
/// short-circuit *before* calling this function (see
/// [`response_has_no_body`]).
#[cfg(feature = "client")]
#[allow(clippy::needless_pass_by_value, clippy::too_many_arguments)]
pub fn incoming_body_from_headers<S: SocketMethods>(
    headers: Headers<'_>,
    state: Rc<Http1ConnState<S>>,
    max_trailing_header_size: usize,
    eof_on_missing: bool,
    needs_continue: bool,
    acc: BufAccumulator,
    #[cfg(feature = "client")] pool: Option<std::rc::Weak<crate::client::pool::Pool<S>>>,
    #[cfg(feature = "client")] pool_key: Option<crate::origin::Origin>,
) -> IncomingBody<S> {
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
    } else if eof_on_missing {
        (BodyFraming::Eof, 0)
    } else {
        (BodyFraming::Done, 0)
    };

    IncomingBody::http1(
        state,
        framing,
        remaining,
        max_trailing_header_size,
        needs_continue,
        acc,
        #[cfg(feature = "client")]
        pool,
        #[cfg(feature = "client")]
        pool_key,
    )
}

/// Returns `true` if a response with the given request method and response
/// status MUST NOT have a message body per RFC 9112 §6.3 — even if
/// `Content-Length` or `Transfer-Encoding: chunked` is advertised.
///
/// The cases are:
///
/// * any response to a `HEAD` request,
/// * `1xx` responses except `101 Switching Protocols` (which transitions to a
///   different protocol; the existing connection model handles those via
///   ALPN/upgrade outside this helper),
/// * `204 No Content`,
/// * `304 Not Modified`.
///
/// Callers (typically the HTTP/1.1 client after parsing the response head)
/// should construct an empty (`BodyFraming::Done`) body in these cases instead
/// of trusting the framing headers, which would otherwise cause the body
/// reader to wait forever for bytes that will never arrive.
#[cfg(feature = "client")]
#[must_use]
pub fn response_has_no_body(method: Method, status: StatusCode) -> bool {
    if method == Method::Head {
        return true;
    }
    if status == StatusCode::NO_CONTENT || status == StatusCode::NOT_MODIFIED {
        return true;
    }
    if status.is_informational() && status != StatusCode::SWITCHING_PROTOCOLS {
        return true;
    }
    false
}

/// Sends an HTTP/1.1 response (status + headers + body) on the socket.
///
/// Automatically injects `Content-Length` if known and not already present.
/// If the body has no known content length, injects `Transfer-Encoding: chunked`
/// and uses chunked framing via [`BodyWriter`].
///
/// Uses `SendFlags::MORE` for TCP coalescing when the body has content.
///
/// # Errors
///
/// Returns an I/O error if the socket send fails.
#[cfg(feature = "server")]
#[allow(clippy::inline_always)] // profiled hot path: called for every HTTP/1.1 response
#[inline(always)]
pub async fn send_response<S: SocketMethods, B: OutgoingBody<S>>(
    socket: &S,
    mut response: OutgoingResponse<B>,
) -> rivio::Result<()> {
    let content_length = response.body().content_length();
    if !response.headers().contains_key("content-length")
        && let Some(len) = content_length
    {
        response.append_header("content-length", len.to_string().as_bytes());
    }
    if content_length.is_none() && !response.headers().contains_key("transfer-encoding") {
        response.append_header("transfer-encoding", b"chunked");
    }

    response.finalize_headers();
    let (mut header_buf, body) = response.take_buffer();

    // Fast path: inline small Content-Length bodies into the header buffer to
    // avoid a second io_uring SEND submission. Only for bodies that write via
    // BodyWriter::send (not sendfile or zero-copy).
    if let Some(len) = content_length.filter(|_| body.is_inline_safe()) {
        // bodies larger than usize cannot fit in buffer anyway
        #[allow(clippy::cast_possible_truncation)]
        let len = len as usize;
        if len > 0 && len <= header_buf.remaining_mut() {
            let mut writer = BodyWriter::http1_inline(&mut header_buf);
            body.write_to(&mut writer)
                .await
                .map_err(|_| error_stack::Report::new(rivio::Error::IO))?;
            socket.send(header_buf, SendFlags::empty()).await?;
            return Ok(());
        }
    }

    // Standard path: send header + body separately.
    let has_body = content_length != Some(0);
    let flags = if has_body {
        SendFlags::MORE
    } else {
        SendFlags::empty()
    };
    socket.send(header_buf, flags).await?;

    if has_body {
        let trailers = body.trailers();
        let mut writer = if content_length.is_some() {
            BodyWriter::http1(socket, false)
        } else {
            BodyWriter::http1(socket, true)
        };
        body.write_to(&mut writer)
            .await
            .map_err(|_| error_stack::Report::new(rivio::Error::IO))?;
        writer.finish(trailers.as_ref()).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "client")]
    use super::*;

    /// `response_has_no_body` returns `true` for any HEAD response — the
    /// framing-by-headers result must be overridden.
    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_no_body_for_head() {
        assert!(response_has_no_body(Method::Head, StatusCode::OK));
        assert!(response_has_no_body(
            Method::Head,
            StatusCode::PARTIAL_CONTENT
        ));
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_no_body_for_204_and_304() {
        assert!(response_has_no_body(Method::Get, StatusCode::NO_CONTENT));
        assert!(response_has_no_body(Method::Get, StatusCode::NOT_MODIFIED));
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_no_body_for_1xx_except_101() {
        assert!(response_has_no_body(Method::Get, StatusCode::CONTINUE));
        assert!(response_has_no_body(Method::Get, StatusCode::PROCESSING));
        // 101 is the documented exception (it transitions to a new protocol).
        assert!(!response_has_no_body(
            Method::Get,
            StatusCode::SWITCHING_PROTOCOLS
        ));
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_normal_responses_do_have_a_body() {
        assert!(!response_has_no_body(Method::Get, StatusCode::OK));
        assert!(!response_has_no_body(Method::Post, StatusCode::CREATED));
    }
}
