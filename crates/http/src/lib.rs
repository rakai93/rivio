//! HTTP library built on the [rivio] async runtime.
//!
//! `rivio-http` provides an HTTP client and server that integrate with
//! rivio's thread-per-core, io_uring-based I/O model.
//!
//! # Features
//!
//! | Feature | Description |
//! |---------|-------------|
//! | `client` | Enables the [`client`] module with the native HTTP client |
//! | `server` | Enables the [`server`] module with the native HTTP server |
//! | `http1` | Enables HTTP/1.1 support |
//! | `http2` | Enables HTTP/2 support |
//! | `tls` | Enables TLS support via `rivio-ktls` |
//! | `aws_lc_rs` | Uses AWS-LC as the TLS crypto backend |
//! | `ring` | Uses ring as the TLS crypto backend |
//! | `full` | Enables all features |
//!
//! # Quick start
//!
//! ```no_run
//! use rivio_http::prelude::*;
//!
//! # #[rivio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let client = Client::new();
//!
//! // Build request first including Method, URL, headers and more
//! let response = client.get("https://some.url.com/hello").send(Empty).await?;
//! assert_eq!(response.status(), StatusCode::OK);
//! # Ok(())
//! # }
//! ```
//!
//! # Error handling
//!
//! Client errors are reported as [`error_stack::Report<ClientError>`](client::ClientError)
//! values with attached context describing the failure.
//!
//! [`rivio-ktls`]: rivio_ktls

#![warn(clippy::pedantic, clippy::undocumented_unsafe_blocks)]
#![allow(clippy::must_use_candidate)]

#[cfg(not(any(feature = "http1", feature = "http2")))]
compile_error!("at least one of `http1` or `http2` must be enabled");

#[cfg(not(any(feature = "client", feature = "server")))]
compile_error!("at least one of `client` or `server` must be enabled");

#[cfg(all(feature = "http2", not(feature = "tls")))]
compile_error!("`http2` requires `tls` (h2c / prior-knowledge cleartext is not supported)");

#[cfg(not(kernel_5_19))]
compile_error!("rivio-http requires Linux kernel >= 5.19");

pub mod body;
#[cfg(feature = "client")]
pub mod client;
pub(crate) mod codec;
pub mod headers;
pub mod method;
pub mod origin;
pub mod request;
pub mod request_builder;
pub mod response;
#[cfg(feature = "server")]
pub mod server;
pub mod status;
#[cfg(test)]
mod tests;
pub mod version;

/// Commonly used types and functions for easy importing.
///
/// This module re-exports the types most frequently needed when working with
/// `rivio-http`. A single `use rivio_http::prelude::*;` brings in the
/// client, request/response types, body constructors, and HTTP primitives.
///
/// # What's included
///
/// - **Client**: [`Client`](crate::client::Client), [`Connection`](crate::client::Connection),
///   [`MultiplexedConnection`](crate::client::MultiplexedConnection),
///   [`PoolConfig`](crate::client::PoolConfig), [`Protocol`](crate::client::Protocol),
///   [`ClientError`](crate::client::ClientError)
/// - **Server**: [`serve`](crate::server::serve),
///   [`serve_http1`](crate::server::serve_http1),
///   [`serve_http2`](crate::server::serve_http2),
///   [`Http1Config`](crate::server::Http1Config),
///   [`Http2Config`](crate::server::Http2Config)
/// - **Body types**: [`Empty`](crate::body::outgoing::Empty),
///   [`Full`](crate::body::outgoing::Full),
///   [`FileSend`](crate::body::outgoing::FileSend),
///   [`StreamBody`](crate::body::outgoing::StreamBody),
///   [`Multipart`](crate::body::outgoing::Multipart),
///   [`MultipartBuilder`](crate::body::outgoing::MultipartBuilder),
///   [`OutgoingBody`](crate::body::outgoing::OutgoingBody),
///   [`IncomingBody`](crate::body::incoming::IncomingBody)
/// - **HTTP primitives**: [`Method`], [`StatusCode`], [`Version`],
///   [`Headers`](crate::headers::Headers), [`Origin`](crate::origin::Origin)
/// - **Request/Response**: [`Request`](crate::request::Request),
///   [`Response`](crate::response::Response),
///   [`ResponseBuilder`](crate::response::ResponseBuilder),
///   [`Url`](crate::request::Url)
pub mod prelude {
    pub use crate::headers::Headers;
    pub use crate::method::Method;
    pub use crate::origin::Origin;
    pub use crate::request::{IncomingRequest, OutgoingRequest, Request, Url};
    pub use crate::request_builder::RequestBuilder;
    pub use crate::response::{IncomingResponse, OutgoingResponse, Response, ResponseBuilder};
    pub use crate::status::StatusCode;
    pub use crate::version::Version;

    pub use crate::body::BodyError;
    #[cfg(all(feature = "form", feature = "client"))]
    pub use crate::body::form::SendFormBody;
    #[cfg(feature = "form")]
    pub use crate::body::form::{FormBody, FormResponseBody};
    #[cfg(feature = "client")]
    pub use crate::body::incoming::BoundIncomingBody;
    pub use crate::body::incoming::IncomingBody;
    #[cfg(all(feature = "json", feature = "client"))]
    pub use crate::body::json::SendJsonBody;
    #[cfg(feature = "json")]
    pub use crate::body::json::{JsonBody, JsonResponseBody};
    pub use crate::body::outgoing::{
        Empty, FileSend, Full, Multipart, MultipartBuilder, OutgoingBody, Part, StreamBody,
    };
    #[cfg(all(feature = "xml", feature = "client"))]
    pub use crate::body::xml::SendXmlBody;
    #[cfg(feature = "xml")]
    pub use crate::body::xml::{XmlBody, XmlResponseBody};
    #[cfg(all(feature = "client", feature = "http2"))]
    pub use crate::client::MultiplexedConnection;
    #[cfg(all(feature = "client", feature = "http1"))]
    pub use crate::client::Upgraded;
    #[cfg(feature = "client")]
    pub use crate::client::{Client, ClientError, Connection, PoolConfig, Protocol};
    #[cfg(feature = "server")]
    pub use crate::server::serve;
    #[cfg(all(feature = "server", feature = "http1"))]
    pub use crate::server::{Http1Config, serve_http1};
    #[cfg(all(feature = "server", feature = "http2"))]
    pub use crate::server::{Http2Config, serve_http2};
}
