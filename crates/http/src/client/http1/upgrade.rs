//! Client-side HTTP/1.1 protocol upgrade.
//!
//! After a successful `101 Switching Protocols` exchange, the underlying TCP
//! (or TLS) socket transitions from HTTP to the negotiated protocol (e.g.
//! WebSocket). [`Upgraded`] wraps that raw socket together with the 101
//! response metadata so the caller can drive the new protocol directly.
//!
//! # Example
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::body::outgoing::BoxBody;
//! use rivio_http::request_builder::{RequestBuilder, split_uri};
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::new();
//!     let conn = client.connection("http://example.com/").await.unwrap();
//!
//!     let uri = "http://example.com/ws";
//!     let (_, path) = split_uri(uri);
//!     let buffer = rivio::alloc_io_buffer(512);
//!     let mut builder = RequestBuilder::new(buffer, Method::Get, path, Version::Http11);
//!     builder.header("host", b"example.com");
//!     builder.header("upgrade", b"websocket");
//!     builder.header("connection", b"upgrade");
//!     builder.header("sec-websocket-version", b"13");
//!     builder.header("sec-websocket-key", b"dGhlIHNhbXBsZSBub25jZQ==");
//!     let request = builder.body(BoxBody::new(Empty));
//!
//!     let upgraded = conn.upgrade(request).await.unwrap();
//!     // `upgraded.socket()` is now a raw TCP/TLS stream speaking WebSocket.
//! }
//! ```

use std::fmt;

use rivio::memory::io_view::IoBufferView;
use rivio_codec::BufAccumulator;

use crate::response::ResponseHead;

/// A successfully upgraded HTTP/1.1 client connection.
///
/// After a `101 Switching Protocols` exchange completes, this type wraps the
/// raw socket that now speaks the negotiated protocol (e.g. WebSocket, CONNECT
/// tunnel, or any other protocol requested via the `Upgrade` header).
///
/// The HTTP response headers from the 101 response are preserved in
/// [`response_parts`](Self::response_parts) for protocol-specific validation
/// (e.g. verifying `Sec-WebSocket-Accept`).
///
/// # Extracting the socket
///
/// Use [`into_socket`](Self::into_socket) to take ownership of the raw stream
/// for direct I/O, or [`socket`](Self::socket) / [`socket_mut`](Self::socket_mut)
/// for borrowed access.
pub struct Upgraded<S> {
    socket: S,
    response_parts: ResponseHead<IoBufferView>,
    /// Any bytes received after the 101 response that belong to the new protocol.
    acc: BufAccumulator,
}

impl<S> Upgraded<S> {
    /// Creates a new `Upgraded` from the raw socket and the 101 response head.
    pub(crate) fn new(
        socket: S,
        response_parts: ResponseHead<IoBufferView>,
        acc: BufAccumulator,
    ) -> Self {
        Self {
            socket,
            response_parts,
            acc,
        }
    }

    /// Returns a reference to the underlying socket.
    pub fn socket(&self) -> &S {
        &self.socket
    }

    /// Returns a mutable reference to the underlying socket.
    pub fn socket_mut(&mut self) -> &mut S {
        &mut self.socket
    }

    /// Returns the HTTP response parts (status, headers, version) from the
    /// 101 Switching Protocols response.
    ///
    /// Useful for protocol-specific validation — e.g. checking
    /// `Sec-WebSocket-Accept` or the `Upgrade` header value.
    pub fn response_parts(&self) -> &ResponseHead<IoBufferView> {
        &self.response_parts
    }

    /// Returns a reference to leftover bytes received after the 101 response.
    ///
    /// These are the first bytes of the new protocol that arrived in the same
    /// recv buffer as (or immediately after) the upgrade response headers.
    pub fn accumulator(&self) -> &BufAccumulator {
        &self.acc
    }

    /// Returns a mutable reference to leftover bytes received after the 101 response.
    pub fn accumulator_mut(&mut self) -> &mut BufAccumulator {
        &mut self.acc
    }

    /// Consumes this wrapper and returns the raw socket, 101 response parts,
    /// and any leftover bytes.
    pub fn into_parts(self) -> (S, ResponseHead<IoBufferView>, BufAccumulator) {
        (self.socket, self.response_parts, self.acc)
    }

    /// Consumes this wrapper and returns the raw socket, discarding the
    /// response metadata.
    pub fn into_socket(self) -> S {
        self.socket
    }
}

impl<S: fmt::Debug> fmt::Debug for Upgraded<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upgraded")
            .field("socket", &self.socket)
            .field("status", &self.response_parts.status())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::response::ResponseBuilder;
    use crate::status::StatusCode;

    fn make_101_parts() -> ResponseHead<IoBufferView> {
        let mut builder = ResponseBuilder::new(StatusCode::SWITCHING_PROTOCOLS);
        builder.header("upgrade", b"websocket");
        builder.header("connection", b"upgrade");
        let response = builder.body(());
        let head = response.into_parts().0;
        ResponseHead {
            buffer: head.buffer.freeze(),
            status: head.status,
            version: head.version,
            headers: head.headers,
        }
    }

    #[test_log::test]
    fn test_socket_returns_reference() {
        let upgraded = Upgraded::new(42u32, make_101_parts(), BufAccumulator::new());
        assert_eq!(*upgraded.socket(), 42);
    }

    #[test_log::test]
    fn test_socket_mut_returns_mutable_reference() {
        let mut upgraded = Upgraded::new(42u32, make_101_parts(), BufAccumulator::new());
        *upgraded.socket_mut() = 99;
        assert_eq!(*upgraded.socket(), 99);
    }

    #[test_log::test]
    fn test_response_parts_preserves_headers() {
        let upgraded = Upgraded::new((), make_101_parts(), BufAccumulator::new());
        assert_eq!(
            upgraded.response_parts().status(),
            StatusCode::SWITCHING_PROTOCOLS
        );
        assert_eq!(
            upgraded.response_parts().headers().get("upgrade"),
            Some(b"websocket".as_slice())
        );
    }

    #[test_log::test]
    fn test_into_parts_decomposes() {
        let upgraded = Upgraded::new(7u8, make_101_parts(), BufAccumulator::new());
        let (socket, parts, _acc) = upgraded.into_parts();
        assert_eq!(socket, 7);
        assert_eq!(parts.status(), StatusCode::SWITCHING_PROTOCOLS);
    }

    #[test_log::test]
    fn test_into_socket_discards_parts() {
        let upgraded = Upgraded::new(
            String::from("hello"),
            make_101_parts(),
            BufAccumulator::new(),
        );
        let socket = upgraded.into_socket();
        assert_eq!(socket, "hello");
    }
}
