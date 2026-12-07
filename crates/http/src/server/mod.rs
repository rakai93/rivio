//! HTTP server for accepting and serving connections.
//!
//! The [`serve`] function accepts connections from a listener and dispatches
//! them to an accept service. Each connection's lifecycle (including optional TLS and
//! protocol negotiation) runs as a spawned task.
//!
//! Use [`serve_http1`] / [`serve_http2`] to serve a single connection,
//! and [`CatchErrorsLayer`] to make fallible services infallible.
//!
//! # Example
//!
//! ```no_run
//! use std::convert::Infallible;
//! use std::net::Ipv4Addr;
//!
//! use rivio::net::TcpListener;
//! use rivio::net::socket::SocketMethods;
//! use rivio::uring::Ipv4SocketAddr;
//! use rivio_http::body::outgoing::Empty;
//! use rivio_http::prelude::*;
//! use rivio_http::server::{AcceptContext, CatchErrorsLayer, ServerConfig};
//! use rivio_service::{Layer, service_fn};
//!
//! #[rivio::main]
//! async fn main() {
//!     let addr = Ipv4SocketAddr::new(Ipv4Addr::UNSPECIFIED, 3000);
//!     let listener = TcpListener::bind(addr).await.unwrap();
//!
//!     let accept_service = service_fn(move |ctx: AcceptContext<_>| async move {
//!         let service = CatchErrorsLayer::internal_server_error()
//!             .layer(service_fn(|_req: IncomingRequest<IncomingBody<_>>| async {
//!                 Ok::<_, std::io::Error>(Response::ok(Empty))
//!             }));
//!         serve_http1(ctx.socket, Http1Config::default(), service).await;
//!         Ok::<(), Infallible>(())
//!     });
//!
//!     serve(listener, accept_service, rivio::signal::shutdown(), ServerConfig::default()).await;
//! }
//! ```

use std::time::Duration;

use rivio::net::TcpStream;
use rivio::uring::AsSocketAddr;

pub mod catch_errors;
#[cfg(feature = "http1")]
pub mod http1;
#[cfg(feature = "http2")]
pub mod http2;
mod native;
#[cfg(feature = "router")]
pub mod router;

#[cfg(feature = "http2")]
pub use crate::codec::http2::connection::Http2Config;
pub use catch_errors::{CatchErrorsLayer, CatchErrorsService};
#[cfg(all(feature = "http1", kernel_6_1))]
pub use http1::multishot::{MultishotUpgraded, serve_http1_multishot};
#[cfg(feature = "http1")]
pub use http1::upgrade::Upgraded;
#[cfg(feature = "http1")]
pub use http1::{ConnectionError, Http1Config, serve_http1};
#[cfg(all(feature = "http2", kernel_6_1))]
pub use http2::multishot::serve_http2_multishot;
#[cfg(feature = "http2")]
pub use http2::{ConnectionError as Http2ConnectionError, serve_http2};
pub use native::serve;

/// Configuration for the [`serve`] accept loop.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use rivio_http::server::ServerConfig;
///
/// // Wait up to 30 seconds for in-flight connections during shutdown
/// let config = ServerConfig {
///     drain_timeout: Some(Duration::from_secs(30)),
/// };
///
/// // Wait indefinitely (default)
/// let config = ServerConfig::default();
/// ```
#[derive(Debug, Clone, Default)]
pub struct ServerConfig {
    /// How long to wait for in-flight connections during graceful shutdown.
    /// `None` means wait indefinitely.
    pub drain_timeout: Option<Duration>,
}

/// Context passed to the accept service for each accepted connection.
pub struct AcceptContext<A: AsSocketAddr> {
    /// The accepted TCP connection.
    pub socket: TcpStream<A>,
}
