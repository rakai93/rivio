//! HTTP/2 frame codec.
//!
//! Implements the 9-byte frame header defined in RFC 9113 §4.1 and provides
//! serialization functions that return [`IoBuffer`] for direct kernel submission.

use bytes::BufMut;
use rivio::memory::io::IoBuffer;

/// Size of an HTTP/2 frame header in bytes.
pub const FRAME_HEADER_SIZE: usize = 9;

/// HTTP/2 frame types (RFC 9113 §6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    Data = 0x0,
    Headers = 0x1,
    Priority = 0x2,
    RstStream = 0x3,
    Settings = 0x4,
    PushPromise = 0x5,
    Ping = 0x6,
    GoAway = 0x7,
    WindowUpdate = 0x8,
    Continuation = 0x9,
    /// RFC 9218 §4.2: `PRIORITY_UPDATE` frame.
    PriorityUpdate = 0x10,
}

impl FrameType {
    /// Converts a raw byte to a frame type, if recognized.
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0x0 => Some(Self::Data),
            0x1 => Some(Self::Headers),
            0x2 => Some(Self::Priority),
            0x3 => Some(Self::RstStream),
            0x4 => Some(Self::Settings),
            0x5 => Some(Self::PushPromise),
            0x6 => Some(Self::Ping),
            0x7 => Some(Self::GoAway),
            0x8 => Some(Self::WindowUpdate),
            0x9 => Some(Self::Continuation),
            0x10 => Some(Self::PriorityUpdate),
            _ => None,
        }
    }
}

/// Common frame flags (RFC 9113 §6).
pub mod flags {
    /// `END_STREAM` (0x1) — last frame for this stream.
    pub const END_STREAM: u8 = 0x1;
    /// `END_HEADERS` (0x4) — final HEADERS/CONTINUATION fragment.
    pub const END_HEADERS: u8 = 0x4;
    /// `PADDED` (0x8) — frame contains padding.
    pub const PADDED: u8 = 0x8;
    /// `ACK` (0x1) — SETTINGS/PING acknowledgement.
    pub const ACK: u8 = 0x1;
}

/// A parsed HTTP/2 frame header (9 bytes on the wire).
///
/// ```text
/// +-----------------------------------------------+
/// |                 Length (24)                    |
/// +---------------+---------------+---------------+
/// |   Type (8)    |   Flags (8)   |
/// +-+-------------+---------------+------+--------+
/// |R|                 Stream Identifier (31)       |
/// +-+---------------------------------------------+
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    /// Payload length (24-bit, max `16_777_215`).
    pub length: u32,
    /// Frame type (`None` for unrecognized frame types — RFC 9113 §4.1:
    /// unknown types MUST be ignored and discarded).
    pub frame_type: Option<FrameType>,
    /// Frame flags (interpretation depends on frame type).
    pub flags: u8,
    /// Stream identifier (31-bit, MSB reserved).
    pub stream_id: u32,
}

impl FrameHeader {
    /// Parses a frame header from at least 9 bytes.
    ///
    /// Returns `None` if `buf` is shorter than 9 bytes.
    pub fn parse(buf: &[u8]) -> Option<Self> {
        if buf.len() < FRAME_HEADER_SIZE {
            return None;
        }

        let length = u32::from_be_bytes([0, buf[0], buf[1], buf[2]]);
        let frame_type = FrameType::from_u8(buf[3]);
        let flags = buf[4];
        let stream_id = u32::from_be_bytes([buf[5] & 0x7F, buf[6], buf[7], buf[8]]);

        Some(Self {
            length,
            frame_type,
            flags,
            stream_id,
        })
    }

    /// Serializes this frame header into a 9-byte [`IoBuffer`].
    ///
    /// Use with [`SendFlags::MORE`](rivio::uring::op::SendFlags::MORE)
    /// when a payload follows (e.g. DATA frame body sent separately for
    /// zero-copy).
    #[must_use]
    pub fn to_io_buffer(self) -> IoBuffer {
        let mut buf = rivio::alloc_io_buffer(FRAME_HEADER_SIZE);
        self.write_to(&mut buf);
        buf
    }

    /// Writes the 9-byte header into a [`BufMut`] target.
    #[allow(clippy::cast_possible_truncation)] // 24-bit length is always < 256 per byte
    #[inline]
    pub(crate) fn write_to(&self, buf: &mut impl BufMut) {
        // Length: 24-bit big-endian
        buf.put_u8((self.length >> 16) as u8);
        buf.put_u8((self.length >> 8) as u8);
        buf.put_u8(self.length as u8);
        // Type
        buf.put_u8(
            self.frame_type
                .expect("outgoing frames must have a known type") as u8,
        );
        // Flags
        buf.put_u8(self.flags);
        // Stream ID: 31-bit (MSB reserved, always 0)
        buf.put_u32(self.stream_id & 0x7FFF_FFFF);
    }
}

/// Serializes a complete frame (header + payload) into a single [`IoBuffer`].
///
/// Use for control frames where the payload is small and already available
/// (`SETTINGS`, `PING`, `GOAWAY`, `WINDOW_UPDATE`, `RST_STREAM`).
#[must_use]
pub fn serialize_frame(header: &FrameHeader, payload: &[u8]) -> IoBuffer {
    let total = FRAME_HEADER_SIZE + payload.len();
    let mut buf = rivio::alloc_io_buffer(total);
    header.write_to(&mut buf);
    buf.put_slice(payload);
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_parse_data_frame_header() {
        // Length=5, Type=DATA(0), Flags=END_STREAM(1), StreamID=1
        let raw = [0x00, 0x00, 0x05, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01];
        let header = FrameHeader::parse(&raw).unwrap();

        assert_eq!(header.length, 5);
        assert_eq!(header.frame_type, Some(FrameType::Data));
        assert_eq!(header.flags, flags::END_STREAM);
        assert_eq!(header.stream_id, 1);
    }

    #[test_log::test]
    fn test_parse_settings_frame_header() {
        // Length=12, Type=SETTINGS(4), Flags=0, StreamID=0
        let raw = [0x00, 0x00, 0x0C, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00];
        let header = FrameHeader::parse(&raw).unwrap();

        assert_eq!(header.length, 12);
        assert_eq!(header.frame_type, Some(FrameType::Settings));
        assert_eq!(header.flags, 0);
        assert_eq!(header.stream_id, 0);
    }

    #[test_log::test]
    fn test_parse_headers_with_end_headers_flag() {
        // Length=100, Type=HEADERS(1), Flags=END_HEADERS(4)|END_STREAM(1), StreamID=3
        let raw = [0x00, 0x00, 0x64, 0x01, 0x05, 0x00, 0x00, 0x00, 0x03];
        let header = FrameHeader::parse(&raw).unwrap();

        assert_eq!(header.length, 100);
        assert_eq!(header.frame_type, Some(FrameType::Headers));
        assert_eq!(header.flags, flags::END_HEADERS | flags::END_STREAM);
        assert_eq!(header.stream_id, 3);
    }

    #[test_log::test]
    fn test_parse_too_short_returns_none() {
        assert!(FrameHeader::parse(&[0; 8]).is_none());
        assert!(FrameHeader::parse(&[]).is_none());
    }

    #[test_log::test]
    fn test_parse_unknown_frame_type_returns_none_variant() {
        let raw = [0x00, 0x00, 0x00, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00];
        let header = FrameHeader::parse(&raw).unwrap();
        assert_eq!(header.frame_type, None);
    }

    #[test_log::test]
    fn test_parse_reserved_bit_masked() {
        // Stream ID with reserved bit set (0x80000001 → should parse as 1)
        let raw = [0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, 0x01];
        let header = FrameHeader::parse(&raw).unwrap();
        assert_eq!(header.stream_id, 1);
    }

    #[test_log::test]
    fn test_parse_large_length() {
        // Length = 16384 (0x004000)
        let raw = [0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01];
        let header = FrameHeader::parse(&raw).unwrap();
        assert_eq!(header.length, 16384);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_to_io_buffer_roundtrips() {
        let header = FrameHeader {
            length: 256,
            frame_type: Some(FrameType::Data),
            flags: flags::END_STREAM,
            stream_id: 7,
        };

        let buf = header.to_io_buffer();
        assert_eq!(buf.as_ref().len(), FRAME_HEADER_SIZE);

        let parsed = FrameHeader::parse(buf.as_ref()).unwrap();
        assert_eq!(parsed, header);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_serialize_frame_complete() {
        let header = FrameHeader {
            length: 4,
            frame_type: Some(FrameType::Ping),
            flags: 0,
            stream_id: 0,
        };
        let payload = b"ping";

        let buf = serialize_frame(&header, payload);
        assert_eq!(buf.as_ref().len(), FRAME_HEADER_SIZE + 4);

        // Verify header portion roundtrips
        let parsed = FrameHeader::parse(buf.as_ref()).unwrap();
        assert_eq!(parsed, header);

        // Verify payload
        assert_eq!(&buf.as_ref()[FRAME_HEADER_SIZE..], b"ping");
    }

    #[test_log::test]
    fn test_frame_type_from_u8_all_valid() {
        assert_eq!(FrameType::from_u8(0), Some(FrameType::Data));
        assert_eq!(FrameType::from_u8(1), Some(FrameType::Headers));
        assert_eq!(FrameType::from_u8(2), Some(FrameType::Priority));
        assert_eq!(FrameType::from_u8(3), Some(FrameType::RstStream));
        assert_eq!(FrameType::from_u8(4), Some(FrameType::Settings));
        assert_eq!(FrameType::from_u8(5), Some(FrameType::PushPromise));
        assert_eq!(FrameType::from_u8(6), Some(FrameType::Ping));
        assert_eq!(FrameType::from_u8(7), Some(FrameType::GoAway));
        assert_eq!(FrameType::from_u8(8), Some(FrameType::WindowUpdate));
        assert_eq!(FrameType::from_u8(9), Some(FrameType::Continuation));
        assert_eq!(FrameType::from_u8(0x10), Some(FrameType::PriorityUpdate));
        assert_eq!(FrameType::from_u8(10), None);
    }
}
