//! HTTP/1.1 codec: request/response parsing and serialization.

pub(crate) mod body_framing;
pub(crate) mod decoder;
pub(crate) mod request;
pub(crate) mod response;
pub(crate) mod state;

/// Errors during HTTP/1.1 header parsing.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    /// The headers were syntactically invalid.
    #[error("malformed headers")]
    MalformedHeaders,

    /// More headers than the configured limit.
    #[error("too many headers")]
    TooManyHeaders,

    /// The total header size exceeded the configured limit.
    #[error("header too large")]
    HeaderTooLarge,

    /// The connection closed before complete headers were received.
    #[error("incomplete headers at EOF")]
    IncompleteHeaders,

    /// The status code was not a valid HTTP status.
    #[cfg(feature = "client")]
    #[error("invalid status code")]
    InvalidStatus,
}
