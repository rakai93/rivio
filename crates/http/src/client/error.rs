//! Error types for the HTTP client.
//!
//! All client operations return [`error_stack::Report<ClientError>`] on failure.
//! The report carries the [`ClientError`] variant indicating what went wrong,
//! with additional context attached via `error_stack`.
//!
//! # Example
//!
//! ```no_run
//! use rivio_http::prelude::*;
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::new();
//!     match client.get("http://example.com/").send(Empty).await {
//!         Ok(response) => println!("Status: {}", response.status()),
//!         Err(report) => {
//!             let error: &ClientError = report.current_context();
//!             eprintln!("Request failed: {error}");
//!         }
//!     }
//! }
//! ```

#[cfg(feature = "http2")]
use crate::codec::http2::Http2ErrorCode;
#[cfg(feature = "http1")]
use crate::status::StatusCode;

/// Errors produced by the HTTP client during connection and request handling.
///
/// Each variant represents a specific failure mode. Use
/// [`Report::current_context()`](error_stack::Report::current_context) to
/// inspect the error and [`Report::downcast_ref()`](error_stack::Report::downcast_ref)
/// to check for attached context from lower layers.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The request URI was malformed (missing host, invalid scheme, etc.).
    #[error("invalid URI")]
    InvalidUri,

    /// DNS resolution returned no addresses for the given hostname.
    #[error("DNS resolution failed")]
    DnsResolutionFailed,

    /// TCP connection timed out before completing.
    #[error("connect timeout")]
    ConnectTimeout,

    /// The TLS handshake with the remote endpoint failed.
    #[error("TLS handshake failed")]
    TlsHandshake,

    /// An I/O error occurred during connection, send, or receive.
    #[error("I/O error")]
    Io,

    /// The response headers exceeded the configured maximum size.
    #[error("response headers exceed maximum size")]
    HeaderTooLarge,

    /// The response headers could not be parsed.
    #[error("malformed response")]
    MalformedResponse,

    /// An HTTP/2 protocol error occurred (invalid frame, settings violation).
    #[cfg(feature = "http2")]
    #[error("HTTP/2 protocol error")]
    Http2Protocol,

    /// A received HTTP/2 frame exceeded the local `max_frame_size`.
    #[cfg(feature = "http2")]
    #[error("HTTP/2 frame size error")]
    Http2FrameSize,

    /// The server reset the HTTP/2 stream with an error code.
    #[cfg(feature = "http2")]
    #[error("HTTP/2 stream reset: {0}")]
    StreamReset(Http2ErrorCode),

    /// The server sent a GOAWAY frame, refusing new streams.
    #[cfg(feature = "http2")]
    #[error("HTTP/2 GOAWAY: last_stream={last_stream_id}, error={error_code}")]
    GoAway {
        last_stream_id: u32,
        error_code: Http2ErrorCode,
    },

    /// The request headers exceed the peer's advertised `max_header_list_size`.
    #[cfg(feature = "http2")]
    #[error("request headers exceed peer's max_header_list_size")]
    HeaderListTooLarge,

    /// HTTP/2 is required but the connection negotiated HTTP/1.1.
    #[cfg(feature = "http2")]
    #[error("HTTP/2 required but not negotiated")]
    Http2Required,

    /// The HTTP/2 connection has fewer available streams than requested.
    #[cfg(feature = "http2")]
    #[error("HTTP/2 connection has insufficient stream capacity")]
    InsufficientCapacity,

    /// A previous response body was dropped before being fully consumed, or an
    /// I/O error broke the framing on this connection. The connection cannot
    /// be reused — acquire a new one.
    #[error("connection poisoned by an earlier failure")]
    ConnectionPoisoned,

    /// The peer signalled `Connection: close` on the previous response. No
    /// further requests can be sent on this connection — acquire a new one.
    #[error("connection is closing — peer sent `Connection: close`")]
    ConnectionClosing,

    /// The peer closed the connection before sending response headers.
    #[error("connection closed before response headers were received")]
    ConnectionClosed,

    /// Too many redirects were followed (exceeds configured maximum).
    #[error("too many redirects")]
    TooManyRedirects,

    /// A redirect loop was detected (same URL visited twice).
    #[error("redirect loop detected")]
    RedirectLoop,

    /// `Connection::close` was called while a response body still borrows the
    /// connection. Drop the body first.
    #[error("a response body is still outstanding on this connection")]
    BodyOutstanding,

    /// The proxy rejected the CONNECT request with the given HTTP status code.
    #[cfg(feature = "proxy")]
    #[error("proxy CONNECT rejected with status {0}")]
    ProxyConnectRejected(u16),

    /// Failed to connect to the proxy server.
    #[cfg(feature = "proxy")]
    #[error("proxy connection failed")]
    ProxyConnectionFailed,

    /// The configured proxy URL is malformed.
    #[cfg(feature = "proxy")]
    #[error("invalid proxy URL")]
    InvalidProxyUrl,

    /// The server declined the HTTP Upgrade request (non-101 response).
    ///
    /// Contains the status code from the rejection response. Inspect the
    /// status to determine why the upgrade was refused.
    #[cfg(feature = "http1")]
    #[error("upgrade rejected: server responded {0}")]
    UpgradeRejected(StatusCode),

    /// [`Connection::upgrade`](super::Connection::upgrade) was called on an
    /// HTTP/2 connection. Protocol upgrades are an HTTP/1.1-only mechanism;
    /// HTTP/2 uses ALPN negotiation instead.
    #[cfg(feature = "http1")]
    #[error("upgrade requires HTTP/1.1, but the connection is HTTP/2")]
    UpgradeOnHttp2,

    /// The request body could not be serialized (JSON/XML/form encoding failure).
    #[cfg(any(feature = "json", feature = "xml", feature = "form"))]
    #[error("body serialization failed")]
    Body,
}
