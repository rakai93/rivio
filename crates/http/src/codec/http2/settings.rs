//! HTTP/2 SETTINGS frame codec (RFC 9113 §6.5).
//!
//! Provides [`Settings`] for parsing and serializing SETTINGS frames.
//! Each setting is a 6-byte pair (identifier:16 + value:32).

use rivio::memory::io::IoBuffer;

use super::frame::{self, FrameHeader, FrameType, flags};

/// SETTINGS parameter identifiers (RFC 9113 §6.5.2).
mod id {
    pub const HEADER_TABLE_SIZE: u16 = 0x1;
    pub const ENABLE_PUSH: u16 = 0x2;
    pub const MAX_CONCURRENT_STREAMS: u16 = 0x3;
    pub const INITIAL_WINDOW_SIZE: u16 = 0x4;
    pub const MAX_FRAME_SIZE: u16 = 0x5;
    pub const MAX_HEADER_LIST_SIZE: u16 = 0x6;
}

/// RFC 9218: Signal that RFC 7540 priority semantics are not used.
pub(crate) const SETTINGS_NO_RFC7540_PRIORITIES: u16 = 0x09;

/// Default initial window size (RFC 9113 §6.9.2).
const DEFAULT_INITIAL_WINDOW_SIZE: u32 = 65_535;

/// Default max frame size (RFC 9113 §6.5.2).
const DEFAULT_MAX_FRAME_SIZE: u32 = 16_384;

/// Maximum allowed max frame size (RFC 9113 §6.5.2).
const MAX_ALLOWED_FRAME_SIZE: u32 = 16_777_215;

/// HTTP/2 connection settings.
///
/// Represents the parameters exchanged in SETTINGS frames during the
/// connection preface and throughout the connection lifetime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// Maximum size of the HPACK dynamic table (default: 4096).
    pub header_table_size: u32,
    /// Whether server push is enabled (default: true, clients typically disable).
    pub enable_push: bool,
    /// Maximum number of concurrent streams (default: unlimited).
    pub max_concurrent_streams: Option<u32>,
    /// Initial flow control window size for new streams (default: 65535).
    pub initial_window_size: u32,
    /// Maximum frame payload size (default: 16384, max: 16777215).
    pub max_frame_size: u32,
    /// Advisory maximum header list size (default: unlimited).
    pub max_header_list_size: Option<u32>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            header_table_size: 4096,
            enable_push: true,
            max_concurrent_streams: None,
            initial_window_size: DEFAULT_INITIAL_WINDOW_SIZE,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            max_header_list_size: None,
        }
    }
}

impl Settings {
    /// Returns a copy with `max_concurrent_streams` set to `value`.
    #[must_use]
    pub fn with_max_concurrent_streams(mut self, value: u32) -> Self {
        self.max_concurrent_streams = Some(value);
        self
    }

    /// Parses a SETTINGS frame payload (sequence of id:16 + value:32 pairs).
    ///
    /// Updates `self` with any recognized settings from the payload.
    /// Unknown settings are ignored per RFC 9113 §6.5.2.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The payload length is not a multiple of 6
    /// - `INITIAL_WINDOW_SIZE` exceeds 2^31 - 1
    /// - `MAX_FRAME_SIZE` is outside the allowed range [16384, 16777215]
    /// - `ENABLE_PUSH` is not 0 or 1
    pub fn apply(&mut self, payload: &[u8]) -> Result<(), super::Http2Error> {
        if !payload.len().is_multiple_of(6) {
            return Err(super::Http2Error::FrameSize);
        }

        for chunk in payload.as_chunks::<6>().0 {
            let param_id = u16::from_be_bytes([chunk[0], chunk[1]]);
            let value = u32::from_be_bytes([chunk[2], chunk[3], chunk[4], chunk[5]]);

            match param_id {
                id::HEADER_TABLE_SIZE => self.header_table_size = value,
                id::ENABLE_PUSH => {
                    if value > 1 {
                        return Err(super::Http2Error::Protocol);
                    }
                    self.enable_push = value == 1;
                }
                id::MAX_CONCURRENT_STREAMS => self.max_concurrent_streams = Some(value),
                id::INITIAL_WINDOW_SIZE => {
                    if value > 0x7FFF_FFFF {
                        return Err(super::Http2Error::FlowControl);
                    }
                    self.initial_window_size = value;
                }
                id::MAX_FRAME_SIZE => {
                    if !(DEFAULT_MAX_FRAME_SIZE..=MAX_ALLOWED_FRAME_SIZE).contains(&value) {
                        return Err(super::Http2Error::Protocol);
                    }
                    self.max_frame_size = value;
                }
                id::MAX_HEADER_LIST_SIZE => self.max_header_list_size = Some(value),
                _ => {} // Unknown settings are ignored (RFC 9113 §6.5.2)
            }
        }

        Ok(())
    }

    /// Serializes this settings as a complete SETTINGS frame.
    ///
    /// Only includes settings that differ from the protocol defaults to
    /// minimize frame size. Always includes `SETTINGS_NO_RFC7540_PRIORITIES=1`
    /// to signal that RFC 7540 priority semantics are not used (RFC 9218).
    #[must_use]
    pub fn to_frame(&self) -> IoBuffer {
        let mut payload = Vec::with_capacity(7 * 6);

        if self.header_table_size != 4096 {
            payload.extend_from_slice(&id::HEADER_TABLE_SIZE.to_be_bytes());
            payload.extend_from_slice(&self.header_table_size.to_be_bytes());
        }
        if !self.enable_push {
            payload.extend_from_slice(&id::ENABLE_PUSH.to_be_bytes());
            payload.extend_from_slice(&0u32.to_be_bytes());
        }
        if let Some(max) = self.max_concurrent_streams {
            payload.extend_from_slice(&id::MAX_CONCURRENT_STREAMS.to_be_bytes());
            payload.extend_from_slice(&max.to_be_bytes());
        }
        if self.initial_window_size != DEFAULT_INITIAL_WINDOW_SIZE {
            payload.extend_from_slice(&id::INITIAL_WINDOW_SIZE.to_be_bytes());
            payload.extend_from_slice(&self.initial_window_size.to_be_bytes());
        }
        if self.max_frame_size != DEFAULT_MAX_FRAME_SIZE {
            payload.extend_from_slice(&id::MAX_FRAME_SIZE.to_be_bytes());
            payload.extend_from_slice(&self.max_frame_size.to_be_bytes());
        }
        if let Some(max) = self.max_header_list_size {
            payload.extend_from_slice(&id::MAX_HEADER_LIST_SIZE.to_be_bytes());
            payload.extend_from_slice(&max.to_be_bytes());
        }
        // SETTINGS_NO_RFC7540_PRIORITIES = 1 (RFC 9218 §3).
        payload.extend_from_slice(&SETTINGS_NO_RFC7540_PRIORITIES.to_be_bytes());
        payload.extend_from_slice(&1u32.to_be_bytes());

        let header = FrameHeader {
            #[allow(clippy::cast_possible_truncation)] // payload is at most 7*6 = 42 bytes
            length: payload.len() as u32,
            frame_type: Some(FrameType::Settings),
            flags: 0,
            stream_id: 0,
        };

        frame::serialize_frame(&header, &payload)
    }

    /// Creates a SETTINGS ACK frame (empty payload, ACK flag set).
    #[must_use]
    pub fn ack_frame() -> IoBuffer {
        let header = FrameHeader {
            length: 0,
            frame_type: Some(FrameType::Settings),
            flags: flags::ACK,
            stream_id: 0,
        };
        frame::serialize_frame(&header, &[])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_default_settings() {
        let s = Settings::default();
        assert_eq!(s.header_table_size, 4096);
        assert!(s.enable_push);
        assert_eq!(s.max_concurrent_streams, None);
        assert_eq!(s.initial_window_size, 65_535);
        assert_eq!(s.max_frame_size, 16_384);
        assert_eq!(s.max_header_list_size, None);
    }

    #[test_log::test]
    fn test_apply_valid_settings() {
        let mut s = Settings::default();
        // HEADER_TABLE_SIZE=8192, INITIAL_WINDOW_SIZE=131072
        let payload = [
            0x00, 0x01, 0x00, 0x00, 0x20, 0x00, // header_table_size = 8192
            0x00, 0x04, 0x00, 0x02, 0x00, 0x00, // initial_window_size = 131072
        ];
        s.apply(&payload).unwrap();
        assert_eq!(s.header_table_size, 8192);
        assert_eq!(s.initial_window_size, 131_072);
    }

    #[test_log::test]
    fn test_apply_enable_push_zero() {
        let mut s = Settings::default();
        let payload = [0x00, 0x02, 0x00, 0x00, 0x00, 0x00]; // ENABLE_PUSH=0
        s.apply(&payload).unwrap();
        assert!(!s.enable_push);
    }

    #[test_log::test]
    fn test_apply_enable_push_invalid() {
        let mut s = Settings::default();
        let payload = [0x00, 0x02, 0x00, 0x00, 0x00, 0x02]; // ENABLE_PUSH=2 (invalid)
        assert!(s.apply(&payload).is_err());
    }

    #[test_log::test]
    fn test_apply_initial_window_size_too_large() {
        let mut s = Settings::default();
        // INITIAL_WINDOW_SIZE = 0x80000000 (exceeds 2^31-1)
        let payload = [0x00, 0x04, 0x80, 0x00, 0x00, 0x00];
        assert!(s.apply(&payload).is_err());
    }

    #[test_log::test]
    fn test_apply_max_frame_size_too_small() {
        let mut s = Settings::default();
        // MAX_FRAME_SIZE = 100 (below minimum 16384)
        let payload = [0x00, 0x05, 0x00, 0x00, 0x00, 0x64];
        assert!(s.apply(&payload).is_err());
    }

    #[test_log::test]
    fn test_apply_max_frame_size_valid() {
        let mut s = Settings::default();
        // MAX_FRAME_SIZE = 32768
        let payload = [0x00, 0x05, 0x00, 0x00, 0x80, 0x00];
        s.apply(&payload).unwrap();
        assert_eq!(s.max_frame_size, 32_768);
    }

    #[test_log::test]
    fn test_apply_invalid_payload_length() {
        let mut s = Settings::default();
        let payload = [0x00, 0x01, 0x00, 0x00, 0x10]; // 5 bytes, not multiple of 6
        assert!(s.apply(&payload).is_err());
    }

    #[test_log::test]
    fn test_apply_unknown_setting_ignored() {
        let mut s = Settings::default();
        let payload = [0x00, 0xFF, 0x00, 0x00, 0x00, 0x42]; // Unknown ID 0xFF
        s.apply(&payload).unwrap(); // Should not error
    }

    #[rivio::test(test = test_log::test)]
    async fn test_to_frame_no_push_enabled() {
        let s = Settings {
            enable_push: false,
            ..Default::default()
        };
        let buf = s.to_frame();

        // Parse the frame header
        let header = FrameHeader::parse(buf.as_ref()).unwrap();
        assert_eq!(header.frame_type, Some(FrameType::Settings));
        assert_eq!(header.flags, 0);
        assert_eq!(header.stream_id, 0);

        // ENABLE_PUSH=0 (6 bytes) + SETTINGS_NO_RFC7540_PRIORITIES=1 (6 bytes) = 12 bytes
        assert_eq!(header.length, 12);

        // Verify payload contains ENABLE_PUSH=0 followed by SETTINGS_NO_RFC7540_PRIORITIES=1
        let payload = &buf.as_ref()[frame::FRAME_HEADER_SIZE..];
        assert_eq!(
            payload,
            &[
                0x00, 0x02, 0x00, 0x00, 0x00, 0x00, // ENABLE_PUSH = 0
                0x00, 0x09, 0x00, 0x00, 0x00, 0x01, // SETTINGS_NO_RFC7540_PRIORITIES = 1
            ]
        );
    }

    #[rivio::test(test = test_log::test)]
    async fn test_ack_frame() {
        let buf = Settings::ack_frame();
        let header = FrameHeader::parse(buf.as_ref()).unwrap();

        assert_eq!(header.frame_type, Some(FrameType::Settings));
        assert_eq!(header.flags, flags::ACK);
        assert_eq!(header.length, 0);
        assert_eq!(header.stream_id, 0);
        assert_eq!(buf.as_ref().len(), frame::FRAME_HEADER_SIZE);
    }
}
