//! HTTP/2 codec: frame parsing, HPACK, settings, and flow control.
//!
//! This module provides shared protocol machinery used by both the HTTP/2
//! client and server. The protocol is symmetric — framing, HPACK, and flow
//! control work identically in both directions.

pub mod connection;
pub mod driver;
pub mod flow;
pub mod frame;
pub(crate) mod frame_reader;
pub mod hpack;
pub mod settings;
pub(crate) mod stream_channel;
pub mod stream_table;
pub mod write_queue;
pub mod write_scheduler;

/// HTTP/2 error codes defined in RFC 9113 section 7.
///
/// These error codes are carried in `RST_STREAM` and `GOAWAY` frames to indicate
/// the reason for stream or connection termination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum Http2ErrorCode {
    /// Graceful shutdown or no error.
    NoError = 0x0,
    /// An unspecific protocol error was detected.
    ProtocolError = 0x1,
    /// An internal error occurred.
    InternalError = 0x2,
    /// A flow control limit was violated.
    FlowControlError = 0x3,
    /// A SETTINGS acknowledgement was not received in time.
    SettingsTimeout = 0x4,
    /// A frame was received on a half-closed or idle stream.
    StreamClosed = 0x5,
    /// A frame with an invalid size was received.
    FrameSizeError = 0x6,
    /// The endpoint refuses the stream prior to performing any application processing.
    RefusedStream = 0x7,
    /// The endpoint is no longer willing to receive the stream.
    Cancel = 0x8,
    /// The endpoint is unable to maintain the HPACK compression context.
    CompressionError = 0x9,
    /// The underlying TCP connection error.
    ConnectError = 0xa,
    /// The endpoint detected that its peer is generating excessive load.
    EnhanceYourCalm = 0xb,
    /// The transport-layer security negotiation is inadequate.
    InadequateSecurity = 0xc,
    /// The endpoint requires HTTP/1.1 instead.
    Http11Required = 0xd,
    /// An unrecognized error code from the peer.
    Unknown(u32),
}

impl Http2ErrorCode {
    /// Converts a raw `u32` error code into an [`Http2ErrorCode`].
    #[must_use]
    pub fn from_u32(code: u32) -> Self {
        match code {
            0x0 => Self::NoError,
            0x1 => Self::ProtocolError,
            0x2 => Self::InternalError,
            0x3 => Self::FlowControlError,
            0x4 => Self::SettingsTimeout,
            0x5 => Self::StreamClosed,
            0x6 => Self::FrameSizeError,
            0x7 => Self::RefusedStream,
            0x8 => Self::Cancel,
            0x9 => Self::CompressionError,
            0xa => Self::ConnectError,
            0xb => Self::EnhanceYourCalm,
            0xc => Self::InadequateSecurity,
            0xd => Self::Http11Required,
            other => Self::Unknown(other),
        }
    }

    /// Whether this error code indicates the request can be retried on a new
    /// stream or connection.
    ///
    /// `RefusedStream` means no processing occurred, `Cancel` and `NoError`
    /// indicate graceful termination — all are safe to retry.
    #[must_use]
    pub fn is_retriable(self) -> bool {
        matches!(self, Self::RefusedStream | Self::Cancel | Self::NoError)
    }

    /// Converts the error code to its raw `u32` representation. Used when
    /// serialising `RST_STREAM` and `GOAWAY` frame payloads.
    #[must_use]
    pub fn as_u32(self) -> u32 {
        match self {
            Self::NoError => 0x0,
            Self::ProtocolError => 0x1,
            Self::InternalError => 0x2,
            Self::FlowControlError => 0x3,
            Self::SettingsTimeout => 0x4,
            Self::StreamClosed => 0x5,
            Self::FrameSizeError => 0x6,
            Self::RefusedStream => 0x7,
            Self::Cancel => 0x8,
            Self::CompressionError => 0x9,
            Self::ConnectError => 0xa,
            Self::EnhanceYourCalm => 0xb,
            Self::InadequateSecurity => 0xc,
            Self::Http11Required => 0xd,
            Self::Unknown(code) => code,
        }
    }
}

impl std::fmt::Display for Http2ErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoError => write!(f, "NO_ERROR (0x0)"),
            Self::ProtocolError => write!(f, "PROTOCOL_ERROR (0x1)"),
            Self::InternalError => write!(f, "INTERNAL_ERROR (0x2)"),
            Self::FlowControlError => write!(f, "FLOW_CONTROL_ERROR (0x3)"),
            Self::SettingsTimeout => write!(f, "SETTINGS_TIMEOUT (0x4)"),
            Self::StreamClosed => write!(f, "STREAM_CLOSED (0x5)"),
            Self::FrameSizeError => write!(f, "FRAME_SIZE_ERROR (0x6)"),
            Self::RefusedStream => write!(f, "REFUSED_STREAM (0x7)"),
            Self::Cancel => write!(f, "CANCEL (0x8)"),
            Self::CompressionError => write!(f, "COMPRESSION_ERROR (0x9)"),
            Self::ConnectError => write!(f, "CONNECT_ERROR (0xa)"),
            Self::EnhanceYourCalm => write!(f, "ENHANCE_YOUR_CALM (0xb)"),
            Self::InadequateSecurity => write!(f, "INADEQUATE_SECURITY (0xc)"),
            Self::Http11Required => write!(f, "HTTP_1_1_REQUIRED (0xd)"),
            Self::Unknown(code) => write!(f, "UNKNOWN (0x{code:x})"),
        }
    }
}

/// Parses a GOAWAY frame payload (RFC 9113 §6.8).
///
/// The payload is at least 8 bytes: 4 bytes for `last_stream_id` (MSB reserved)
/// and 4 bytes for `error_code`. Additional debug data is ignored.
#[must_use]
pub fn parse_goaway(payload: &[u8]) -> (u32, Http2ErrorCode) {
    if payload.len() < 8 {
        return (0, Http2ErrorCode::NoError);
    }
    let last_stream_id =
        u32::from_be_bytes([payload[0] & 0x7F, payload[1], payload[2], payload[3]]);
    let error_code_raw = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
    (last_stream_id, Http2ErrorCode::from_u32(error_code_raw))
}

/// Parses a `RST_STREAM` frame payload (RFC 9113 §6.4).
///
/// The payload is exactly 4 bytes containing the error code.
#[must_use]
pub fn parse_rst_stream(payload: &[u8]) -> Http2ErrorCode {
    if payload.len() < 4 {
        return Http2ErrorCode::InternalError;
    }
    let code = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    Http2ErrorCode::from_u32(code)
}

/// The HTTP/2 connection preface sent by clients (RFC 9113 §3.4).
///
/// This 24-byte magic string must be the first bytes sent on an HTTP/2
/// connection, followed immediately by a SETTINGS frame.
pub const CONNECTION_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Errors in HTTP/2 protocol processing.
#[derive(Debug, thiserror::Error)]
pub enum Http2Error {
    /// Frame payload size is invalid for the frame type.
    #[error("invalid frame size")]
    FrameSize,

    /// A protocol constraint was violated (e.g. invalid SETTINGS value).
    #[error("protocol error")]
    Protocol,

    /// Flow control window exceeded (`WINDOW_UPDATE` would overflow 2^31-1).
    #[error("flow control error")]
    FlowControl,

    /// HPACK header compression/decompression failed.
    #[error("HPACK error: {0}")]
    Hpack(#[from] hpack::HpackError),

    /// The accumulated header block exceeds the local `max_header_list_size`.
    #[error("header list too large")]
    HeaderListSize,

    /// An I/O error occurred during frame reading or writing.
    #[error("I/O error")]
    Io,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_from_u32_known_codes() {
        assert_eq!(Http2ErrorCode::from_u32(0x0), Http2ErrorCode::NoError);
        assert_eq!(Http2ErrorCode::from_u32(0x1), Http2ErrorCode::ProtocolError);
        assert_eq!(Http2ErrorCode::from_u32(0x2), Http2ErrorCode::InternalError);
        assert_eq!(
            Http2ErrorCode::from_u32(0x3),
            Http2ErrorCode::FlowControlError
        );
        assert_eq!(
            Http2ErrorCode::from_u32(0x4),
            Http2ErrorCode::SettingsTimeout
        );
        assert_eq!(Http2ErrorCode::from_u32(0x5), Http2ErrorCode::StreamClosed);
        assert_eq!(
            Http2ErrorCode::from_u32(0x6),
            Http2ErrorCode::FrameSizeError
        );
        assert_eq!(Http2ErrorCode::from_u32(0x7), Http2ErrorCode::RefusedStream);
        assert_eq!(Http2ErrorCode::from_u32(0x8), Http2ErrorCode::Cancel);
        assert_eq!(
            Http2ErrorCode::from_u32(0x9),
            Http2ErrorCode::CompressionError
        );
        assert_eq!(Http2ErrorCode::from_u32(0xa), Http2ErrorCode::ConnectError);
        assert_eq!(
            Http2ErrorCode::from_u32(0xb),
            Http2ErrorCode::EnhanceYourCalm
        );
        assert_eq!(
            Http2ErrorCode::from_u32(0xc),
            Http2ErrorCode::InadequateSecurity
        );
        assert_eq!(
            Http2ErrorCode::from_u32(0xd),
            Http2ErrorCode::Http11Required
        );
    }

    #[test_log::test]
    fn test_from_u32_unknown_code() {
        assert_eq!(
            Http2ErrorCode::from_u32(0xff),
            Http2ErrorCode::Unknown(0xff)
        );
        assert_eq!(
            Http2ErrorCode::from_u32(0x100),
            Http2ErrorCode::Unknown(0x100)
        );
    }

    #[test_log::test]
    fn test_is_retriable() {
        assert!(Http2ErrorCode::NoError.is_retriable());
        assert!(Http2ErrorCode::RefusedStream.is_retriable());
        assert!(Http2ErrorCode::Cancel.is_retriable());

        assert!(!Http2ErrorCode::ProtocolError.is_retriable());
        assert!(!Http2ErrorCode::InternalError.is_retriable());
        assert!(!Http2ErrorCode::FlowControlError.is_retriable());
        assert!(!Http2ErrorCode::StreamClosed.is_retriable());
        assert!(!Http2ErrorCode::FrameSizeError.is_retriable());
        assert!(!Http2ErrorCode::Unknown(0xff).is_retriable());
    }

    #[test_log::test]
    fn test_display() {
        assert_eq!(Http2ErrorCode::NoError.to_string(), "NO_ERROR (0x0)");
        assert_eq!(
            Http2ErrorCode::ProtocolError.to_string(),
            "PROTOCOL_ERROR (0x1)"
        );
        assert_eq!(
            Http2ErrorCode::RefusedStream.to_string(),
            "REFUSED_STREAM (0x7)"
        );
        assert_eq!(Http2ErrorCode::Unknown(0x42).to_string(), "UNKNOWN (0x42)");
    }
}
