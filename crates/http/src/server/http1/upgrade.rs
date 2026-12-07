//! Server-side HTTP/1.1 protocol upgrade.
//!
//! After a handler responds with `101 Switching Protocols` and
//! [`Http1Config::allow_upgrades`](super::Http1Config) is enabled,
//! [`serve_http1`](super::serve_http1) extracts the underlying socket and
//! returns it wrapped in [`Upgraded`].
//!
//! # Example
//!
//! ```no_run
//! use std::convert::Infallible;
//!
//! use rivio::close_guard::CloseGuard;
//! use rivio::net::socket::SocketMethods;
//! use rivio_http::body::outgoing::Empty;
//! use rivio_http::prelude::*;
//! use rivio_http::request::Request;
//! use rivio_http::server::{Http1Config, serve_http1};
//! use rivio_service::service_fn;
//!
//! async fn upgrade_handler(
//!     req: IncomingRequest<IncomingBody<impl SocketMethods>>,
//! ) -> Result<OutgoingResponse<Empty>, Infallible> {
//!     if req.headers().get("upgrade").is_some_and(|v| v == b"websocket") {
//!         let mut builder = ResponseBuilder::new(StatusCode::SWITCHING_PROTOCOLS);
//!         builder.header("upgrade", b"websocket");
//!         builder.header("connection", b"upgrade");
//!         return Ok(builder.body(Empty));
//!     }
//!     Ok(Response::ok(Empty))
//! }
//!
//! #[rivio::main]
//! async fn main() {
//!     let socket: CloseGuard<rivio::net::TcpStream<rivio::uring::AnySocketAddr>> = todo!();
//!     let config = Http1Config { allow_upgrades: true, ..Http1Config::default() };
//!     if let Some(upgraded) = serve_http1(socket, config, service_fn(upgrade_handler)).await {
//!         // `upgraded.into_socket()` now speaks the negotiated protocol.
//!     }
//! }
//! ```

use std::fmt;

/// A server-side upgraded HTTP/1.1 connection.
///
/// After the handler responds with `101 Switching Protocols`,
/// [`serve_http1`](super::serve_http1) sends the response and extracts the
/// underlying socket. This type wraps that socket, signalling that it now
/// speaks the negotiated protocol rather than HTTP.
///
/// # Extracting the socket
///
/// Use [`into_socket`](Self::into_socket) to take ownership of the raw stream
/// for direct I/O, or [`socket`](Self::socket) / [`socket_mut`](Self::socket_mut)
/// for borrowed access.
pub struct Upgraded<S> {
    socket: S,
}

impl<S> Upgraded<S> {
    /// Creates a new `Upgraded` wrapping the extracted socket.
    pub(crate) fn new(socket: S) -> Self {
        Self { socket }
    }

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
}

impl<S: fmt::Debug> fmt::Debug for Upgraded<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upgraded")
            .field("socket", &self.socket)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_socket_returns_reference() {
        let upgraded = Upgraded::new(42u32);
        assert_eq!(*upgraded.socket(), 42);
    }

    #[test_log::test]
    fn test_socket_mut_returns_mutable_reference() {
        let mut upgraded = Upgraded::new(42u32);
        *upgraded.socket_mut() = 99;
        assert_eq!(*upgraded.socket(), 99);
    }

    #[test_log::test]
    fn test_into_socket_extracts() {
        let upgraded = Upgraded::new(String::from("hello"));
        assert_eq!(upgraded.into_socket(), "hello");
    }
}
