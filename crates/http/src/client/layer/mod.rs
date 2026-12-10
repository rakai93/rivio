//! HTTP-specific middleware layers for the client request stack.
//!
//! These layers integrate with [`ClientBuilder::layer()`](super::ClientBuilder::layer)
//! and wrap each send operation.
//!
//! # Available layers
//!
//! | Layer | Description | Feature |
//! |-------|-------------|---------|
//! | [`DefaultHeadersLayer`] | Injects headers unless already present | — |
//! | [`CookieLayer`] | Automatic `Set-Cookie` / `Cookie` management | `cookie-store` |
//!
//! Generic layers from `rivio_service` (e.g. `ConcurrencyLimitLayer`,
//! `TimeoutLayer`, `RetryLayer`) also work on the client's request stack.

#[cfg(feature = "cookie-store")]
mod cookie_store;
mod default_headers;

#[cfg(feature = "cookie-store")]
pub use cookie_store::{CookieHeader, CookieLayer, CookieService, CookieStore, MemoryCookieStore};
pub use default_headers::{DefaultHeadersLayer, DefaultHeadersService};
