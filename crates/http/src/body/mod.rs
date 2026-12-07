//! HTTP body types for requests and responses.
//!
//! Bodies are split into two categories:
//!
//! - **Outgoing** ([`outgoing`]): body types written to connections when sending
//!   requests or responses. See [`OutgoingBody`](outgoing::OutgoingBody) for the
//!   trait, and built-in implementations like [`Empty`](outgoing::Empty),
//!   [`Full`](outgoing::Full), [`StreamBody`](outgoing::StreamBody), and
//!   [`Multipart`](outgoing::Multipart).
//!
//! - **Incoming** ([`incoming`]): body types received from the network.
//!   [`IncomingBody`](incoming::IncomingBody) provides a unified interface for
//!   reading both HTTP/1.1 and HTTP/2 response (or request) bodies.

pub mod error;
#[cfg(feature = "form")]
pub mod form;
pub mod incoming;
#[cfg(feature = "json")]
pub mod json;
pub mod outgoing;
#[cfg(feature = "xml")]
pub mod xml;

pub use error::BodyError;
