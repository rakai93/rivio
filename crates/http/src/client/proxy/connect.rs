//! CONNECT tunnel handshake over an established TCP stream.
//!
//! Implements the HTTP CONNECT method to establish a tunnel through an HTTP
//! proxy. After a successful handshake, the TCP stream becomes a transparent
//! byte pipe to the target host.
//!
//! Uses the existing HTTP/1.1 request/response codec rather than manual
//! string formatting, ensuring consistent header serialization and efficient
//! buffer management via [`IoBuffer`](rivio::memory::io::IoBuffer).

use error_stack::{Report, ResultExt};
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::uring::AnySocketAddr;
use rivio::uring::op::SendFlags;

use crate::body::outgoing::{BoxBody, Empty};
use crate::client::error::ClientError;
use crate::client::http1::{Http1Config, receive_response_headers};
use crate::method::Method;
use crate::request::OutgoingRequest;
use crate::request_builder::RequestBuilder;
use crate::version::Version;

use super::BasicAuth;

/// Performs the HTTP CONNECT tunnel handshake over `stream`.
///
/// Builds a proper HTTP/1.1 CONNECT request using the existing codec,
/// sends it, and reads back the response using the standard response parser.
/// On a 2xx status the stream is a transparent tunnel to the target.
///
/// # Errors
///
/// - [`ClientError::ProxyConnectionFailed`] if sending the request or reading
///   the response fails due to I/O.
/// - [`ClientError::ProxyConnectRejected`] if the proxy responds with a
///   non-2xx status code.
pub(crate) async fn connect_tunnel(
    stream: &TcpStream<AnySocketAddr>,
    target_host: &str,
    target_port: u16,
    auth: Option<&BasicAuth>,
) -> Result<(), Report<ClientError>> {
    let request = build_connect_request(target_host, target_port, auth);
    send_request(stream, request).await?;
    read_and_validate_response(stream).await
}

/// Builds a CONNECT request using the standard [`RequestBuilder`].
///
/// The request-target for CONNECT is in authority-form: `host:port`.
fn build_connect_request(
    host: &str,
    port: u16,
    auth: Option<&BasicAuth>,
) -> OutgoingRequest<BoxBody<TcpStream<AnySocketAddr>>> {
    let authority = format!("{host}:{port}");
    let buf = rivio::alloc_io_buffer(256);
    let mut builder = RequestBuilder::new(buf, Method::Connect, &authority, Version::Http11);
    builder.header("host", authority.as_bytes());

    if let Some(credentials) = auth {
        let encoded = credentials.encode();
        let value = format!("Basic {encoded}");
        builder.header("proxy-authorization", value.as_bytes());
    }

    builder.body(BoxBody::new(Empty))
}

/// Sends the finalized CONNECT request over the socket.
async fn send_request(
    stream: &TcpStream<AnySocketAddr>,
    mut request: OutgoingRequest<BoxBody<TcpStream<AnySocketAddr>>>,
) -> Result<(), Report<ClientError>> {
    request.finalize_headers();
    let (header_buf, _body) = request.take_buffer();
    stream
        .send(header_buf, SendFlags::empty())
        .await
        .change_context(ClientError::ProxyConnectionFailed)?;
    Ok(())
}

/// Reads the proxy response and validates the status code.
async fn read_and_validate_response(
    stream: &TcpStream<AnySocketAddr>,
) -> Result<(), Report<ClientError>> {
    let config = Http1Config::default();
    let (response, acc) = receive_response_headers(stream, &config)
        .await
        .change_context(ClientError::ProxyConnectionFailed)?;

    debug_assert!(
        acc.is_empty(),
        "proxy CONNECT response should not carry trailing data"
    );

    let status = response.status().as_u16();
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(Report::new(ClientError::ProxyConnectRejected(status)))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Buf;

    use super::*;

    /// Verifies the CONNECT request is properly formatted using the HTTP codec.
    #[test_log::test]
    fn test_build_connect_request_no_auth() {
        let mut request = build_connect_request("example.com", 443, None);
        request.finalize_headers();
        let (buf, _) = request.take_buffer();
        let data = std::str::from_utf8(buf.chunk()).unwrap();

        assert!(
            data.starts_with("CONNECT example.com:443 HTTP/1.1\r\n"),
            "request line mismatch: {data}"
        );
        assert!(
            data.contains("host: example.com:443\r\n"),
            "missing host header: {data}"
        );
        assert!(
            data.ends_with("\r\n\r\n"),
            "missing header terminator: {data}"
        );
    }

    #[test_log::test]
    fn test_build_connect_request_with_auth() {
        let auth = BasicAuth::new("user", "pass");
        let mut request = build_connect_request("example.com", 443, Some(&auth));
        request.finalize_headers();
        let (buf, _) = request.take_buffer();
        let data = std::str::from_utf8(buf.chunk()).unwrap();

        assert!(
            data.contains("proxy-authorization: Basic dXNlcjpwYXNz\r\n"),
            "missing or wrong auth header: {data}"
        );
    }

    #[test_log::test]
    fn test_build_connect_request_ipv6_host() {
        let mut request = build_connect_request("::1", 8443, None);
        request.finalize_headers();
        let (buf, _) = request.take_buffer();
        let data = std::str::from_utf8(buf.chunk()).unwrap();

        assert!(
            data.starts_with("CONNECT ::1:8443 HTTP/1.1\r\n"),
            "IPv6 authority-form mismatch: {data}"
        );
        assert!(
            data.contains("host: ::1:8443\r\n"),
            "missing host header: {data}"
        );
    }
}
