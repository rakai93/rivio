//! Error types for body operations.

#[cfg(feature = "http2")]
use crate::codec::http2::Http2ErrorCode;

/// Errors produced during body read, write, or serialization operations.
#[derive(Debug, thiserror::Error)]
pub enum BodyError {
    /// An I/O error occurred during a socket operation.
    #[error("I/O error")]
    Io,

    /// The body framing is malformed (invalid chunk header, unexpected EOF, etc.).
    #[error("malformed body framing")]
    MalformedFraming,

    /// The peer closed the connection before the body's framing completed
    /// (Content-Length not satisfied, terminal chunk not received, etc.).
    #[error("peer closed connection before body completed")]
    UnexpectedEof,

    /// Serialization or deserialization of the body failed.
    #[cfg(any(feature = "json", feature = "form", feature = "xml"))]
    #[error("serialization/deserialization failed")]
    Serde,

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

    /// The peer sent a GOAWAY frame, refusing new streams.
    #[cfg(feature = "http2")]
    #[error("HTTP/2 GOAWAY: last_stream={last_stream_id}, error={error_code}")]
    GoAway {
        last_stream_id: u32,
        error_code: Http2ErrorCode,
    },
}
