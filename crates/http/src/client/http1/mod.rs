//! HTTP/1.1 client protocol helpers.
//!
//! Provides [`receive_response_headers`] for parsing HTTP/1.1 response headers
//! and [`Http1Config`] for protocol configuration.

pub mod upgrade;

use std::rc::{Rc, Weak};
use std::time::Duration;

use error_stack::{Report, ResultExt};
use futures_util::FutureExt;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::{RecvFlags, SendFlags};
use rivio_codec::BufAccumulator;
use rivio_codec::parser::drive_once::{DriveError, drive_once};
use rivio_codec::parser::{DecodeResult, Decoder};

use crate::body::incoming::{BodyFraming, IncomingBody};
use crate::body::outgoing::{BodyWriter, BoxBody, OutgoingBody};
use crate::client::pool::Pool;
use crate::codec::http1;
use crate::codec::http1::ParseError;
use crate::codec::http1::decoder::Http1ResponseHeadDecoder;
use crate::codec::http1::state::{Http1ConnState, Http1Health};
use crate::headers::Headers;
use crate::origin::Origin;
use crate::request::OutgoingRequest;
use crate::response::{IncomingResponse, Response};
use crate::status::StatusCode;

use self::upgrade::Upgraded;
use super::error::ClientError;

/// Initial peek buffer size for header parsing.
const INITIAL_PEEK_SIZE: usize = 1024;

/// Default maximum response header size (64 KiB).
const DEFAULT_MAX_HEADER_SIZE: usize = 64 * 1024;

/// Default maximum number of response headers.
const DEFAULT_MAX_HEADER_COUNT: usize = 128;

/// HTTP/1.1 protocol configuration.
#[derive(Debug, Clone)]
pub struct Http1Config {
    /// Maximum total size of response headers in bytes.
    /// Responses with headers exceeding this limit are rejected.
    pub(crate) max_header_size: usize,

    /// Maximum number of individual response headers.
    /// Responses with more headers than this are rejected during parsing.
    pub(crate) max_header_count: usize,

    /// Whether the client allows the server to keep the connection open after
    /// a response. When `false`, every request carries `Connection: close`
    /// and the connection is marked unreusable as soon as the request is sent
    /// (so a subsequent `Connection::send` fails fast with
    /// [`ClientError::ConnectionClosing`] instead of attempting to reuse the
    /// half-closed socket).
    ///
    /// HTTP/1.1's default is keep-alive, so when `true` the client sends
    /// no `Connection` header (matching `reqwest` / `hyper`).
    pub(crate) keep_alive: bool,

    /// How long to wait for a `100 Continue` response before sending the body
    /// anyway. Only relevant when the request carries `Expect: 100-continue`.
    ///
    /// RFC 9110 §10.1.1 says a client SHOULD send the body after a
    /// "reasonable" timeout. Defaults to 1 second (matching Go and hyper).
    pub(crate) expect_continue_timeout: Duration,
}

impl Default for Http1Config {
    fn default() -> Self {
        Self {
            max_header_size: DEFAULT_MAX_HEADER_SIZE,
            max_header_count: DEFAULT_MAX_HEADER_COUNT,
            keep_alive: true,
            expect_continue_timeout: Duration::from_secs(1),
        }
    }
}

/// Receives HTTP/1.1 response headers using peek-then-consume.
///
/// Peeks with exponentially growing buffers until `\r\n\r\n` is found,
/// parses the headers, then consumes exactly the header bytes from the socket.
///
/// Returns [`ClientError::ConnectionClosed`] when the peer FIN's before
/// headers are complete (instead of growing the peek buffer indefinitely and
/// eventually mis-reporting the situation as `HeaderTooLarge`).
pub(crate) async fn receive_response_headers<S: SocketMethods>(
    socket: &S,
    config: &Http1Config,
) -> Result<(IncomingResponse<()>, BufAccumulator), Report<ClientError>> {
    receive_response_headers_with(socket, config, BufAccumulator::new()).await
}

/// Same as [`receive_response_headers`] but starts with a pre-filled accumulator
/// (e.g. leftover bytes from a prior 100 Continue exchange).
async fn receive_response_headers_with<S: SocketMethods>(
    socket: &S,
    config: &Http1Config,
    mut acc: BufAccumulator,
) -> Result<(IncomingResponse<()>, BufAccumulator), Report<ClientError>> {
    let mut decoder =
        Http1ResponseHeadDecoder::new(config.max_header_count, config.max_header_size);
    let mut recv_size = INITIAL_PEEK_SIZE;

    let (response, _header_len) = drive_once(&mut decoder, &mut acc, || {
        let size = recv_size;
        recv_size = (recv_size * 2).min(config.max_header_size);
        async move {
            let buf = rivio::alloc_io_buffer(size + 4);
            socket.recv(buf, RecvFlags::empty()).await
        }
    })
    .await
    .map_err(|e| match e {
        DriveError::Decode(e) => {
            if e.current_context() == &ParseError::HeaderTooLarge {
                e.change_context(ClientError::HeaderTooLarge)
            } else if e.current_context() == &ParseError::IncompleteHeaders {
                e.change_context(ClientError::ConnectionClosed)
            } else {
                e.change_context(ClientError::MalformedResponse)
            }
        }
        DriveError::Recv(e) => e.change_context(ClientError::Io),
    })?;

    Ok((response, acc))
}

/// Result of waiting for a `100 Continue` interim response.
#[allow(clippy::large_enum_variant)] // FinalResponse is the rare path; boxing adds complexity
enum ContinueResult {
    /// Server sent `100 Continue` — proceed with body. Accumulator holds any leftover.
    Continue(BufAccumulator),
    /// Server sent a final (non-1xx) response — skip body.
    FinalResponse(IncomingResponse<()>, BufAccumulator),
    /// Timeout elapsed — send body anyway per RFC 9110 §10.1.1.
    Timeout,
}

/// Waits for either a `100 Continue` response or a final status, with timeout.
///
/// Races the response peek against [`Http1Config::expect_continue_timeout`].
/// Informational responses other than 100 (e.g. `102 Processing`) are consumed
/// and the loop retries.
async fn wait_for_continue<S: SocketMethods>(
    socket: &S,
    config: &Http1Config,
) -> Result<ContinueResult, Report<ClientError>> {
    let mut decoder =
        Http1ResponseHeadDecoder::new(config.max_header_count, config.max_header_size);
    let mut acc = BufAccumulator::new();
    let mut recv_size = INITIAL_PEEK_SIZE;
    let mut timer = std::pin::pin!(rivio::time::Timer::new(config.expect_continue_timeout));

    loop {
        // Try to decode from already-buffered data first (leftover from previous 1xx).
        match decoder.decode(&mut acc) {
            Ok(DecodeResult::Frame((response, _))) => {
                if response.status() == StatusCode::CONTINUE {
                    return Ok(ContinueResult::Continue(acc));
                }
                if response.status().is_informational() {
                    continue;
                }
                return Ok(ContinueResult::FinalResponse(response, acc));
            }
            Ok(DecodeResult::NeedData) => {}
            Err(e) => {
                return Err(if e.current_context() == &ParseError::HeaderTooLarge {
                    e.change_context(ClientError::HeaderTooLarge)
                } else if e.current_context() == &ParseError::IncompleteHeaders {
                    e.change_context(ClientError::ConnectionClosed)
                } else {
                    e.change_context(ClientError::MalformedResponse)
                });
            }
        }

        // Need more data — race recv against timeout.
        let buf = rivio::alloc_io_buffer(recv_size + 4);
        let mut recv = std::pin::pin!(socket.recv(buf, RecvFlags::empty()).fuse());

        let buf = rivio::select_biased! {
            result = recv => result.change_context(ClientError::Io)?,
            _ = timer.as_mut() => return Ok(ContinueResult::Timeout),
        };

        if buf.as_ref().is_empty() {
            return Err(Report::new(ClientError::ConnectionClosed));
        }

        acc.push(buf);
        recv_size = (recv_size * 2).min(config.max_header_size);
    }
}

/// Returns `true` if the value of a `Connection` header indicates the peer
/// wants to close after the current response.
///
/// `Connection` is a comma-separated list of tokens (RFC 9110 §7.6.1). Any
/// case-insensitive `close` token requests teardown.
///
/// Quoted-string forms (`Connection: "close"`) are intentionally not handled
/// — every server we care about emits the bare token, and accepting the
/// quoted form would require a full RFC 9110 §5.6.4 parser that the rest of
/// this codec does not currently use.
#[allow(clippy::needless_pass_by_value)] // Headers is a lightweight borrowed view
fn connection_header_says_close(headers: Headers<'_>) -> bool {
    let Some(value) = headers.get("connection") else {
        return false;
    };
    let Ok(value) = std::str::from_utf8(value) else {
        return false;
    };
    value
        .split(',')
        .any(|tok| tok.trim().eq_ignore_ascii_case("close"))
}

/// Parses `Keep-Alive: timeout=N` (in seconds) from the response headers.
///
/// The header is a comma-separated list of `key=value` parameters; we look
/// for the `timeout` parameter and ignore the rest (`max=N`, vendor
/// extensions). Returns `None` if the header is absent, malformed, or names
/// no `timeout` parameter — in those cases the pool falls back to its own
/// `idle_timeout` default.
///
/// References:
/// - <https://datatracker.ietf.org/doc/html/draft-thomson-hybi-http-timeout-03#section-2>
/// - Mozilla docs on the (informational) `Keep-Alive` header.
#[allow(clippy::needless_pass_by_value)] // Headers is a lightweight borrowed view
fn parse_keep_alive_timeout(headers: Headers<'_>) -> Option<Duration> {
    let value = std::str::from_utf8(headers.get("keep-alive")?).ok()?;
    value.split(',').find_map(|param| {
        let (key, val) = param.split_once('=')?;
        if !key.trim().eq_ignore_ascii_case("timeout") {
            return None;
        }
        val.trim().parse::<u64>().ok().map(Duration::from_secs)
    })
}

/// RAII guard that calls [`Http1ConnState::poison`] on drop.
///
/// Used by [`send_request`] to make a request/response cycle
/// **cancellation-safe**: if the surrounding future is dropped mid-await
/// (e.g. via `select_biased!{ _ = timeout => …, _ = conn.send(req) => … }`),
/// the inner socket may have a half-sent request or unread response in its
/// kernel buffers. Without this guard, the next `Connection::send` call would
/// pass the precheck (state still `Healthy`) and write fresh request bytes
/// on top of the leftover ones — protocol corruption that no liveness probe
/// catches.
///
/// On the success path, [`send_request`] calls [`std::mem::forget`] on the
/// guard so the body's own contract (poison on early drop / `UnexpectedEof`)
/// takes over from there.
struct PoisonOnDrop<'a, S: SocketMethods> {
    state: &'a Http1ConnState<S>,
}

impl<S: SocketMethods> Drop for PoisonOnDrop<'_, S> {
    fn drop(&mut self) {
        self.state.poison();
    }
}

/// Sends an HTTP/1.1 request on an existing state and returns the response.
///
/// Updates `state.health()` along the way:
///
/// * any I/O / parse failure → [`Http1Health::Poisoned`] so the owning
///   `Connection` cannot reuse the socket on the next call,
/// * a successful response carrying `Connection: close` →
///   [`Http1Health::DoNotReuse`].
///
/// The body shares the same `Rc<Http1ConnState<S>>`, which lets it propagate
/// "body dropped early" → `Poisoned` from its own `Drop`.
///
/// # Errors
///
/// Returns [`ClientError`] if the request send, response header receive, or
/// body write fails. The connection state is poisoned on every error path so
/// a subsequent send short-circuits with [`ClientError::ConnectionPoisoned`].
#[allow(clippy::too_many_lines)] // header injection + framing decisions are inherently linear
pub(crate) async fn send_request<S: SocketMethods>(
    state: &Rc<Http1ConnState<S>>,
    config: &Http1Config,
    mut request: OutgoingRequest<BoxBody<S>>,
    pool: Option<&Weak<Pool<S>>>,
    pool_key: Option<&Origin>,
) -> Result<IncomingResponse<IncomingBody<S>>, Report<ClientError>> {
    let cancel_guard = PoisonOnDrop { state };

    let has_content_length = request.body().content_length().is_some();
    let has_body = request.body().content_length() != Some(0);

    if let Some(len) = request.body().content_length() {
        if !request.headers().contains_key("content-length") {
            request.append_header("content-length", len.to_string().as_bytes());
        }
    } else if !request.headers().contains_key("transfer-encoding") {
        request.append_header("transfer-encoding", b"chunked");
    }

    // Honour `keep_alive=false` by sending `Connection: close` (only when the
    // caller has not already set the header). HTTP/1.1's default is
    // keep-alive, so the `keep_alive=true` path emits nothing — matching
    // reqwest / hyper.
    if !config.keep_alive && !request.headers().contains_key("connection") {
        request.append_header("connection", b"close");
    }

    let expect_continue = has_body
        && request
            .headers()
            .get("expect")
            .is_some_and(|v| v.eq_ignore_ascii_case(b"100-continue"));
    if expect_continue {
        tracing::trace!("Sending Expect: 100-continue request");
    }

    let method = *request.method();
    request.finalize_headers();
    let (header_buf, body) = request.take_buffer();

    let flags = if has_body {
        SendFlags::MORE
    } else {
        SendFlags::empty()
    };
    if let Err(err) = state.socket().send(header_buf, flags).await {
        return Err(err.change_context(ClientError::Io));
    }

    // If Expect: 100-continue, wait for an interim 100 or early final response.
    let (early_response, continue_acc) = if expect_continue {
        match wait_for_continue(state.socket(), config).await? {
            ContinueResult::Continue(acc) => (None, acc),
            ContinueResult::Timeout => (None, BufAccumulator::new()),
            ContinueResult::FinalResponse(response, acc) => (Some(response), acc),
        }
    } else {
        (None, BufAccumulator::new())
    };

    if has_body && early_response.is_none() {
        let trailers = body.trailers();
        let mut writer = if has_content_length {
            BodyWriter::http1(state.socket(), false)
        } else {
            BodyWriter::http1(state.socket(), true)
        };
        body.write_to(&mut writer)
            .await
            .map_err(|_| Report::new(ClientError::Io))?;
        if let Err(err) = writer.finish(trailers.as_ref()).await {
            return Err(err.change_context(ClientError::Io));
        }
    }

    if !config.keep_alive {
        tracing::trace!("Keep-alive disabled, marking connection do-not-reuse");
        state.do_not_reuse();
    }

    let (response, acc) = match early_response {
        Some(response) => (response, continue_acc),
        None => receive_response_headers_with(state.socket(), config, continue_acc).await?,
    };

    if connection_header_says_close(response.headers()) {
        tracing::trace!("Server sent Connection: close, marking connection do-not-reuse");
        state.do_not_reuse();
    }

    state.set_server_keep_alive_timeout(parse_keep_alive_timeout(response.headers()));

    let (resp_parts, ()) = response.into_parts();

    std::mem::forget(cancel_guard);

    let (body_pool, body_key) = if state.health() == Http1Health::Healthy {
        (pool.cloned(), pool_key.cloned())
    } else {
        (None, None)
    };

    let incoming = if http1::body_framing::response_has_no_body(method, resp_parts.status()) {
        IncomingBody::http1(
            state.clone(),
            BodyFraming::Done,
            0,
            config.max_header_size,
            false,
            acc,
            body_pool,
            body_key,
        )
    } else {
        http1::body_framing::incoming_body_from_headers(
            resp_parts.headers(),
            state.clone(),
            config.max_header_size,
            true,
            false,
            acc,
            body_pool,
            body_key,
        )
    };

    Ok(Response::from_parts(resp_parts, incoming))
}

/// Sends an HTTP Upgrade request and extracts the socket on success (101).
///
/// This is a streamlined variant of [`send_request`] for protocol upgrade
/// flows. The caller passes owned `Rc<Http1ConnState>` because on the 101
/// path we must `Rc::try_unwrap` → `into_socket()` to hand the raw socket
/// to the caller.
///
/// On a non-101 response the connection is consumed (poisoned) and the
/// response head is returned inside [`ClientError::UpgradeRejected`].
///
/// # Cancellation safety
///
/// Uses `PoisonOnDrop` so that a cancelled future never leaves the socket
/// in an ambiguous framing state.
pub(crate) async fn send_upgrade_request<S: SocketMethods>(
    state: Rc<Http1ConnState<S>>,
    config: &Http1Config,
    mut request: OutgoingRequest<BoxBody<S>>,
) -> Result<Upgraded<S>, Report<ClientError>> {
    let cancel_guard = PoisonOnDrop { state: &state };

    let has_content_length = request.body().content_length().is_some();
    let has_body = request.body().content_length() != Some(0);

    if let Some(len) = request.body().content_length() {
        if !request.headers().contains_key("content-length") {
            request.append_header("content-length", len.to_string().as_bytes());
        }
    } else if !request.headers().contains_key("transfer-encoding") {
        request.append_header("transfer-encoding", b"chunked");
    }

    request.finalize_headers();
    let (header_buf, body) = request.take_buffer();

    let flags = if has_body {
        SendFlags::MORE
    } else {
        SendFlags::empty()
    };
    if let Err(err) = state.socket().send(header_buf, flags).await {
        return Err(err.change_context(ClientError::Io));
    }

    // Send body if present.
    if has_body {
        let trailers = body.trailers();
        let mut writer = if has_content_length {
            BodyWriter::http1(state.socket(), false)
        } else {
            BodyWriter::http1(state.socket(), true)
        };
        body.write_to(&mut writer)
            .await
            .map_err(|_| Report::new(ClientError::Io))?;
        if let Err(err) = writer.finish(trailers.as_ref()).await {
            return Err(err.change_context(ClientError::Io));
        }
    }

    let (response, acc) = receive_response_headers(state.socket(), config).await?;

    if response.status() != StatusCode::SWITCHING_PROTOCOLS {
        // Server declined — return the response head. The connection is
        // consumed (cancel_guard will poison on drop).
        let status = response.status();
        tracing::debug!(%status, "Upgrade request rejected by server");
        return Err(Report::new(ClientError::UpgradeRejected(status)));
    }

    // Success — 101 received. Defuse the cancel guard and extract the socket.
    std::mem::forget(cancel_guard);

    let (resp_parts, ()) = response.into_parts();

    // SAFETY: Connection::upgrade() discards the pool reference and body
    // before calling us, so the only Rc holder is `state` itself.
    let socket = Rc::try_unwrap(state)
        .unwrap_or_else(|_| panic!("upgrade: Rc<Http1ConnState> should have strong_count == 1"))
        .into_socket();

    Ok(Upgraded::new(socket, resp_parts, acc))
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use crate::method::Method;
    use crate::version::Version;

    use crate::body::outgoing::{Empty, OutgoingBody};
    use crate::client::connection::Connection;
    use crate::client::pool::{Pool, PoolConfig};
    use crate::client::request_service;
    use crate::codec::http1::state::{Http1ConnState, Http1Health};
    use crate::origin::Origin;
    use crate::request_builder::{RequestBuilder, extract_host, split_uri};
    use crate::tests::utils::TestSocket;

    use super::*;

    fn make_request(
        method: Method,
        uri: &str,
    ) -> crate::request::OutgoingRequest<BoxBody<TestSocket>> {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::Http11);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        builder.body(BoxBody::new(Empty))
    }

    fn make_request_with_body<B: OutgoingBody<TestSocket> + 'static>(
        method: Method,
        uri: &str,
        body: B,
    ) -> crate::request::OutgoingRequest<BoxBody<TestSocket>>
    where
        B::Error: crate::body::outgoing::IntoBodyError,
    {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::Http11);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        builder.body(BoxBody::new(body))
    }

    fn make_request_with_headers(
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
    ) -> crate::request::OutgoingRequest<BoxBody<TestSocket>> {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::Http11);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        for (name, value) in headers {
            builder.header(name, value.as_bytes());
        }
        builder.body(BoxBody::new(Empty))
    }

    fn make_request_with_headers_and_body<B: OutgoingBody<TestSocket> + 'static>(
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: B,
    ) -> crate::request::OutgoingRequest<BoxBody<TestSocket>>
    where
        B::Error: crate::body::outgoing::IntoBodyError,
    {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::Http11);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        for (name, value) in headers {
            builder.header(name, value.as_bytes());
        }
        builder.body(BoxBody::new(body))
    }

    fn http_response(status: u16, body: &str) -> Vec<u8> {
        if body.is_empty() {
            format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n").into_bytes()
        } else {
            format!(
                "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        }
    }

    fn make_conn(socket: TestSocket, config: Http1Config) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        let request_svc: request_service::RequestService<TestSocket> =
            rivio_service::util::SharedService::new(request_service::RawSendService);
        Connection::from_http1(state, config, request_svc)
    }

    #[rivio::test(test = test_log::test)]
    async fn test_get_request_roundtrip() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, "hello"));

        let mut conn = make_conn(socket, Http1Config::default());
        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        assert_eq!(response.status(), 200);
        let mut body = response.into_body();
        let buf = body.recv(64).await.unwrap();
        assert_eq!(&*buf, b"hello");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_empty_body_response() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(204, ""));

        let mut conn = make_conn(socket, Http1Config::default());
        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        assert_eq!(response.status(), 204);
        assert!(response.body().is_complete());
    }

    /// Default config sends no Connection header (HTTP/1.1 keep-alive default,
    /// matches reqwest / hyper).
    #[rivio::test(test = test_log::test)]
    async fn test_default_keep_alive_emits_no_connection_header() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state.socket().enqueue_recv(&http_response(200, ""));

        let request = make_request(Method::Get, "http://example.com/");
        let _ = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        let sent_str = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(
            !sent_str.to_ascii_lowercase().contains("connection:"),
            "default keep-alive must not emit a Connection header, got:\n{sent_str}"
        );
    }

    /// Disabling keep-alive emits `Connection: close` on the wire.
    #[rivio::test(test = test_log::test)]
    async fn test_keep_alive_false_sends_connection_close_header() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state.socket().enqueue_recv(&http_response(200, ""));

        let config = Http1Config {
            keep_alive: false,
            ..Http1Config::default()
        };

        let request = make_request(Method::Get, "http://example.com/");
        let _ = send_request(&state, &config, request, None, None)
            .await
            .unwrap();

        let sent_str = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(
            sent_str.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got:\n{sent_str}"
        );
    }

    /// Disabling keep-alive marks the connection `DoNotReuse` immediately so
    /// the next `Connection::send` short-circuits with
    /// `ClientError::ConnectionClosing`.
    #[rivio::test(test = test_log::test)]
    async fn test_keep_alive_false_marks_state_do_not_reuse() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state.socket().enqueue_recv(&http_response(200, ""));

        let config = Http1Config {
            keep_alive: false,
            ..Http1Config::default()
        };

        let request = make_request(Method::Get, "http://example.com/");
        let _ = send_request(&state, &config, request, None, None)
            .await
            .unwrap();

        assert_eq!(state.health(), Http1Health::DoNotReuse);
    }

    /// A response carrying `Connection: close` marks the state `DoNotReuse`.
    /// The token-list parser also handles `Connection: keep-alive, close`.
    #[rivio::test(test = test_log::test)]
    async fn test_response_connection_close_marks_do_not_reuse() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");

        let request = make_request(Method::Get, "http://example.com/");
        let _ = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(state.health(), Http1Health::DoNotReuse);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_response_connection_close_in_token_list() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state.socket().enqueue_recv(
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive, close\r\n\r\n",
        );

        let request = make_request(Method::Get, "http://example.com/");
        let _ = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(state.health(), Http1Health::DoNotReuse);
    }

    /// A response that marks the connection `DoNotReuse` (server `Connection:
    /// close`, or `keep_alive=false`) must not even *attempt* to check the
    /// state into the pool from the body's `Drop`. We verify this by
    /// observing that the pool's idle set stays empty after the body drops,
    /// even though the body fully consumed the response.
    #[rivio::test(test = test_log::test)]
    async fn test_do_not_reuse_state_never_attempts_pool_checkin() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");

        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key: Origin = "http://example.com".parse().unwrap();

        let request = make_request(Method::Get, "http://example.com/");
        let response = send_request(
            &state,
            &Http1Config::default(),
            request,
            Some(&Rc::downgrade(&pool)),
            Some(&key),
        )
        .await
        .unwrap();
        assert_eq!(state.health(), Http1Health::DoNotReuse);
        // Drop the response → drops the body → would historically have
        // *attempted* checkin. With the new design the body holds no
        // pool/key for a non-healthy state, so no attempt is made.
        drop(response);
        // Drop our local clone so the body's `Rc::strong_count(state) == 1`
        // check could otherwise have succeeded.
        drop(state);

        assert!(
            pool.checkout(&key).await.is_none(),
            "pool must be empty: a `DoNotReuse` state must not be checked in"
        );
    }

    /// Same guarantee for a poisoned state — a body whose recv hits
    /// `UnexpectedEof` mid-read must not attempt pool checkin.
    #[rivio::test(test = test_log::test)]
    async fn test_poisoned_state_never_attempts_pool_checkin() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        // Headers say CL=5 but only 2 bytes of body arrive; then FIN.
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhe");
        state.socket().enqueue_recv(b""); // FIN

        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key: Origin = "http://example.com".parse().unwrap();

        let request = make_request(Method::Get, "http://example.com/");
        let response = send_request(
            &state,
            &Http1Config::default(),
            request,
            Some(&Rc::downgrade(&pool)),
            Some(&key),
        )
        .await
        .unwrap();
        let mut body = response.into_body();
        // First recv returns the 2 bytes; second recv returns UnexpectedEof.
        let _ = body.recv(64).await.unwrap();
        let err = body.recv(64).await.unwrap_err();
        assert!(matches!(
            err.current_context(),
            crate::body::BodyError::UnexpectedEof
        ));
        assert_eq!(state.health(), Http1Health::Poisoned);

        drop(body);
        drop(state);

        assert!(
            pool.checkout(&key).await.is_none(),
            "pool must be empty: a `Poisoned` state must not be checked in"
        );
    }

    /// Peer FIN before any response bytes maps to `ConnectionClosed`, not the
    /// existing `HeaderTooLarge` mis-diagnosis.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_response_headers_peer_fin_returns_connection_closed() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b""); // immediate FIN

        let err = receive_response_headers(&socket, &Http1Config::default())
            .await
            .unwrap_err();
        assert!(matches!(
            err.current_context(),
            ClientError::ConnectionClosed
        ));
    }

    /// HEAD response with a non-zero `Content-Length` advisory must not block
    /// — body framing is overridden to `Done`.
    #[rivio::test(test = test_log::test)]
    async fn test_head_response_with_content_length_yields_empty_body() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n");

        let mut conn = make_conn(socket, Http1Config::default());
        let response = conn
            .request(Method::Head, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        assert_eq!(response.status(), 200);
        assert!(
            response.body().is_complete(),
            "HEAD response body must be empty regardless of Content-Length"
        );
    }

    #[rivio::test(test = test_log::test)]
    async fn test_204_response_with_content_length_yields_empty_body() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 204 No Content\r\nContent-Length: 100\r\n\r\n");

        let mut conn = make_conn(socket, Http1Config::default());
        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        assert_eq!(response.status(), 204);
        assert!(response.body().is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_304_response_with_content_length_yields_empty_body() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 304 Not Modified\r\nContent-Length: 100\r\n\r\n");

        let mut conn = make_conn(socket, Http1Config::default());
        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        assert_eq!(response.status(), 304);
        assert!(response.body().is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_host_header_injected() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, ""));

        let state = Rc::new(Http1ConnState::new(socket));
        let request = make_request(Method::Get, "http://example.com:8080/path");
        send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        let sent_str = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(sent_str.contains("host: example.com:8080\r\n"));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_header_too_large() {
        let socket = TestSocket::new();
        // Enqueue a response that never completes headers (no \r\n\r\n).
        let big_header = "X-Big: ".to_string() + &"a".repeat(200);
        socket.enqueue_recv(format!("HTTP/1.1 200 OK\r\n{big_header}\r\n").as_bytes());

        let config = Http1Config {
            max_header_size: 100,
            ..Default::default()
        };

        let mut conn = make_conn(socket, config);
        let result = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await;
        assert!(result.is_err());
    }

    /// Header range entry: (`name_range`, `value_range`).
    type HeaderEntry = (std::ops::Range<usize>, std::ops::Range<usize>);

    /// Builds a raw header buffer and ranges for use with `Headers<'_>`.
    fn make_headers(values: &[(&str, &str)]) -> (Vec<u8>, Vec<HeaderEntry>) {
        let mut buf = Vec::new();
        let mut entries = Vec::new();
        for (name, value) in values {
            let name_start = buf.len();
            buf.extend_from_slice(name.as_bytes());
            let name_end = buf.len();
            buf.extend_from_slice(b": ");
            let value_start = buf.len();
            buf.extend_from_slice(value.as_bytes());
            let value_end = buf.len();
            buf.extend_from_slice(b"\r\n");
            entries.push((name_start..name_end, value_start..value_end));
        }
        (buf, entries)
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_only() {
        let (buf, entries) = make_headers(&[("keep-alive", "timeout=5")]);
        assert_eq!(
            parse_keep_alive_timeout(Headers::new(&buf, &entries)),
            Some(Duration::from_secs(5))
        );
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_with_max() {
        let (buf, entries) = make_headers(&[("keep-alive", "timeout=5, max=1000")]);
        assert_eq!(
            parse_keep_alive_timeout(Headers::new(&buf, &entries)),
            Some(Duration::from_secs(5))
        );
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_zero() {
        let (buf, entries) = make_headers(&[("keep-alive", "timeout=0")]);
        assert_eq!(
            parse_keep_alive_timeout(Headers::new(&buf, &entries)),
            Some(Duration::from_secs(0))
        );
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_uppercase_param_name() {
        let (buf, entries) = make_headers(&[("keep-alive", "TIMEOUT=7")]);
        assert_eq!(
            parse_keep_alive_timeout(Headers::new(&buf, &entries)),
            Some(Duration::from_secs(7))
        );
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_missing_header() {
        let (buf, entries) = make_headers(&[]);
        assert_eq!(parse_keep_alive_timeout(Headers::new(&buf, &entries)), None);
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_no_timeout_param() {
        let (buf, entries) = make_headers(&[("keep-alive", "max=1000")]);
        assert_eq!(parse_keep_alive_timeout(Headers::new(&buf, &entries)), None);
    }

    #[test_log::test]
    fn test_parse_keep_alive_timeout_non_numeric() {
        let (buf, entries) = make_headers(&[("keep-alive", "timeout=fast")]);
        assert_eq!(parse_keep_alive_timeout(Headers::new(&buf, &entries)), None);
    }

    /// `send_request` captures the server's `Keep-Alive: timeout=N` hint on
    /// the connection state.
    #[rivio::test(test = test_log::test)]
    async fn test_send_request_captures_keep_alive_hint() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state.socket().enqueue_recv(
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=5, max=1000\r\n\r\n",
        );

        let request = make_request(Method::Get, "http://example.com/");
        send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(
            state.server_keep_alive_timeout(),
            Some(Duration::from_secs(5))
        );
    }

    /// A subsequent response without a `Keep-Alive` header clears the stale
    /// hint from the previous cycle so the pool falls back to its own
    /// `idle_timeout` default.
    #[rivio::test(test = test_log::test)]
    async fn test_send_request_clears_keep_alive_hint_when_absent() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        // Cycle 1: hint set.
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nKeep-Alive: timeout=5\r\n\r\n");
        send_request(
            &state,
            &Http1Config::default(),
            make_request(Method::Get, "http://example.com/"),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            state.server_keep_alive_timeout(),
            Some(Duration::from_secs(5))
        );

        // Cycle 2: no hint, must clear.
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        send_request(
            &state,
            &Http1Config::default(),
            make_request(Method::Get, "http://example.com/"),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(state.server_keep_alive_timeout(), None);
    }

    /// When `Expect: 100-continue` is set and the server sends 100, the body
    /// is sent after the interim response and the final response is returned.
    #[rivio::test(test = test_log::test)]
    async fn test_expect_continue_sends_body_after_100() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        // Server sends 100 Continue, then a final 200 response.
        state.socket().enqueue_recv(
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
        );

        let body: crate::body::outgoing::Full<_> = "hello".into();
        let request = make_request_with_headers_and_body(
            Method::Post,
            "http://example.com/upload",
            &[("expect", "100-continue")],
            body,
        );
        let response = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(response.status(), 200);
        // Verify body was sent (after headers).
        let sent = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(sent.contains("hello"), "body must be sent, got:\n{sent}");
    }

    /// When `Expect: 100-continue` is set and the server sends a final 4xx
    /// response immediately, the body is never sent.
    #[rivio::test(test = test_log::test)]
    async fn test_expect_continue_server_rejects_skips_body() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        // Server rejects immediately with 417 Expectation Failed.
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 417 Expectation Failed\r\nContent-Length: 0\r\n\r\n");

        let body: crate::body::outgoing::Full<_> = "large payload".into();
        let request = make_request_with_headers_and_body(
            Method::Post,
            "http://example.com/upload",
            &[("expect", "100-continue")],
            body,
        );
        let response = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(response.status(), 417);
        // Body must NOT have been sent.
        let sent = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(
            !sent.contains("large payload"),
            "body must not be sent when server rejects, got:\n{sent}"
        );
    }

    /// When the server sends other 1xx responses (e.g. 102 Processing) before
    /// 100 Continue, they are consumed and the client waits until 100 arrives.
    #[rivio::test(test = test_log::test)]
    async fn test_expect_continue_skips_other_1xx() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        // Server sends 102 Processing, then 100 Continue, then final 200.
        state.socket().enqueue_recv(
            b"HTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
        );

        let body: crate::body::outgoing::Full<_> = "payload".into();
        let request = make_request_with_headers_and_body(
            Method::Post,
            "http://example.com/upload",
            &[("expect", "100-continue")],
            body,
        );
        let response = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(response.status(), 200);
        let sent = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(
            sent.contains("payload"),
            "body must be sent after 102+100, got:\n{sent}"
        );
    }

    /// Without `Expect: 100-continue`, the body is sent immediately (no
    /// waiting for 100) — regression test.
    #[rivio::test(test = test_log::test)]
    async fn test_no_expect_header_sends_body_immediately() {
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        state
            .socket()
            .enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");

        let body: crate::body::outgoing::Full<_> = "payload".into();
        let request = make_request_with_body(Method::Post, "http://example.com/upload", body);
        let response = send_request(&state, &Http1Config::default(), request, None, None)
            .await
            .unwrap();

        assert_eq!(response.status(), 200);
        let sent = String::from_utf8_lossy(&state.socket().sent_bytes()).into_owned();
        assert!(
            sent.contains("payload"),
            "body must be sent without Expect header, got:\n{sent}"
        );
    }

    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_success_returns_socket() {
        let socket = TestSocket::new();
        socket.enqueue_recv(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: upgrade\r\n\r\n",
        );
        let state = Rc::new(Http1ConnState::new(socket));

        let request = make_request_with_headers(
            Method::Get,
            "http://example.com/ws",
            &[("upgrade", "websocket"), ("connection", "upgrade")],
        );

        let upgraded = send_upgrade_request(state, &Http1Config::default(), request)
            .await
            .unwrap();

        assert_eq!(
            upgraded.response_parts().status(),
            StatusCode::SWITCHING_PROTOCOLS
        );
        assert_eq!(
            upgraded.response_parts().headers().get("upgrade").unwrap(),
            b"websocket"
        );
    }

    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_rejected_returns_error_with_response() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\n\r\n");
        let state = Rc::new(Http1ConnState::new(socket));

        let request = make_request_with_headers(
            Method::Get,
            "http://example.com/ws",
            &[("upgrade", "websocket"), ("connection", "upgrade")],
        );

        let err = send_upgrade_request(state, &Http1Config::default(), request)
            .await
            .unwrap_err();

        match err.current_context() {
            ClientError::UpgradeRejected(status) => {
                assert_eq!(*status, StatusCode::from_u16(426).unwrap());
            }
            other => panic!("expected UpgradeRejected, got: {other:?}"),
        }
    }

    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_sends_host_header() {
        let socket = TestSocket::new();
        socket.enqueue_recv(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: custom\r\nConnection: upgrade\r\n\r\n",
        );
        let state = Rc::new(Http1ConnState::new(socket));

        let request = make_request_with_headers(
            Method::Get,
            "http://example.com/proto",
            &[("upgrade", "custom"), ("connection", "upgrade")],
        );

        let upgraded = send_upgrade_request(state, &Http1Config::default(), request)
            .await
            .unwrap();

        // Verify Host header was injected (check the socket that's now inside Upgraded).
        let sent = String::from_utf8_lossy(&upgraded.socket().sent_bytes()).into_owned();
        assert!(
            sent.contains("host: example.com\r\n"),
            "Host header must be injected, sent:\n{sent}"
        );
    }
}
