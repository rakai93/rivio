//! HTTP/2 frame decoder for use with [`FramedRecv`](rivio_codec::parser::framed_recv::FramedRecv).
//!
//! [`Http2FrameDecoder`] implements the [`Decoder`] trait from rivio-codec, parsing
//! complete HTTP/2 frames (9-byte header + variable-length payload) from a stream of
//! arbitrarily-sized buffers delivered by multishot recv operations.

use error_stack::Report;
use rivio::memory::io_view::IoBufferView;
use rivio_codec::BufAccumulator;
use rivio_codec::parser::{DecodeResult, Decoder};

use super::frame::{self, FrameHeader, FrameType};

/// An HTTP/2 frame: header + optional payload.
pub(crate) type Http2Frame = (FrameHeader, Option<IoBufferView>);

/// Error during HTTP/2 frame decoding.
///
/// Frame-level decode errors are structural (e.g., unexpected EOF mid-frame).
/// Protocol errors (invalid frame content) are handled above the decoder.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Http2FrameDecodeError {
    #[error("unexpected EOF while reading HTTP/2 frame")]
    UnexpectedEof,
}

/// Controls how the decoder handles DATA frame payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecodeMode {
    /// Decode all frames completely (header + payload). Default.
    Full,
    /// For DATA frames: return immediately after parsing the 9-byte header
    /// without consuming the payload from the accumulator. The payload bytes
    /// remain available for the caller to read directly from the socket or
    /// stream. Non-DATA frames are still fully decoded.
    DataHeaderOnly,
}

/// Decodes HTTP/2 frames from a byte stream.
///
/// Each frame consists of a 9-byte header (3-byte length, 1-byte type, 1-byte flags,
/// 4-byte stream ID) followed by `length` bytes of payload. The decoder uses
/// [`BufAccumulator::assemble`] for the payload, which is zero-copy when the payload
/// fits within a single buffer (the common case for small frames).
///
/// In [`DecodeMode::DataHeaderOnly`] mode, DATA frames return with `payload = None`
/// as soon as the header is parsed, leaving any buffered payload bytes in the
/// accumulator for the caller to consume directly.
pub(crate) struct Http2FrameDecoder {
    state: FrameReadState,
    mode: DecodeMode,
}

enum FrameReadState {
    /// Waiting for 9 bytes to parse the next frame header.
    AwaitingHeader,
    /// Header parsed, waiting for payload bytes.
    AwaitingPayload { header: FrameHeader },
}

impl Http2FrameDecoder {
    pub(crate) fn new() -> Self {
        Self {
            state: FrameReadState::AwaitingHeader,
            mode: DecodeMode::Full,
        }
    }

    pub(crate) fn with_mode(mode: DecodeMode) -> Self {
        Self {
            state: FrameReadState::AwaitingHeader,
            mode,
        }
    }
}

impl Decoder for Http2FrameDecoder {
    type Frame = Http2Frame;
    type Error = Http2FrameDecodeError;

    fn decode(
        &mut self,
        buf: &mut BufAccumulator,
    ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
        loop {
            match self.state {
                FrameReadState::AwaitingHeader => {
                    if buf.remaining() < frame::FRAME_HEADER_SIZE {
                        return Ok(DecodeResult::NeedData);
                    }
                    let header_bytes = read_header(buf);
                    let header = FrameHeader::parse(&header_bytes)
                        .expect("9 bytes must always parse as a valid frame header structure");
                    if header.length == 0 {
                        return Ok(DecodeResult::Frame((header, None)));
                    }
                    self.state = FrameReadState::AwaitingPayload { header };
                }
                FrameReadState::AwaitingPayload { header } => {
                    // DataHeaderOnly mode: return DATA frames immediately
                    // without consuming the payload from the accumulator.
                    if self.mode == DecodeMode::DataHeaderOnly
                        && header.frame_type == Some(FrameType::Data)
                    {
                        self.state = FrameReadState::AwaitingHeader;
                        return Ok(DecodeResult::Frame((header, None)));
                    }

                    let payload_len = header.length as usize;
                    if buf.remaining() < payload_len {
                        return Ok(DecodeResult::NeedData);
                    }
                    let payload = buf.assemble(payload_len);
                    self.state = FrameReadState::AwaitingHeader;
                    return Ok(DecodeResult::Frame((header, Some(payload))));
                }
            }
        }
    }

    fn decode_eof(
        &mut self,
        _buf: &mut BufAccumulator,
    ) -> Result<Self::Frame, Report<Self::Error>> {
        Err(Report::new(Http2FrameDecodeError::UnexpectedEof))
    }
}

/// Reads exactly 9 bytes for the frame header, consuming them from the accumulator.
fn read_header(buf: &mut BufAccumulator) -> [u8; frame::FRAME_HEADER_SIZE] {
    let mut out = [0u8; frame::FRAME_HEADER_SIZE];
    // Fast path: front buffer has all 9 bytes.
    if let Some(slice) = buf.peek(frame::FRAME_HEADER_SIZE)
        && slice.len() >= frame::FRAME_HEADER_SIZE
    {
        out.copy_from_slice(slice);
        buf.advance(frame::FRAME_HEADER_SIZE);
        return out;
    }
    // Slow path: header spans buffers.
    let views = buf.consume_exact(frame::FRAME_HEADER_SIZE);
    let mut written = 0;
    for view in &views {
        let data: &[u8] = view;
        out[written..written + data.len()].copy_from_slice(data);
        written += data.len();
    }
    out
}

#[cfg(test)]
mod tests {
    use rivio::memory::io::IoBuffer;

    use super::*;

    fn decode_all(decoder: &mut Http2FrameDecoder, buf: &mut BufAccumulator) -> Vec<Http2Frame> {
        let mut frames = Vec::new();
        while let Ok(DecodeResult::Frame(frame)) = decoder.decode(buf) {
            frames.push(frame);
        }
        frames
    }

    #[test_log::test]
    fn test_single_buffer_single_frame() {
        let mut decoder = Http2FrameDecoder::new();
        let mut buf = BufAccumulator::new();

        let mut data = vec![0u8; 9 + 5];
        data[2] = 5; // length = 5
        data[3] = 0; // DATA
        data[8] = 1; // stream_id = 1
        data[9..14].copy_from_slice(b"hello");

        buf.push(IoBuffer::copy_from_slice(&data));
        let frames = decode_all(&mut decoder, &mut buf);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0.length, 5);
        assert_eq!(frames[0].0.stream_id, 1);
        assert_eq!(frames[0].1.as_ref().unwrap().as_ref(), b"hello");
    }

    #[test_log::test]
    fn test_zero_length_payload() {
        let mut decoder = Http2FrameDecoder::new();
        let mut buf = BufAccumulator::new();

        let mut data = [0u8; 9];
        data[3] = 4; // SETTINGS
        buf.push(IoBuffer::copy_from_slice(&data));

        let frames = decode_all(&mut decoder, &mut buf);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0.length, 0);
        assert!(frames[0].1.is_none());
    }

    #[test_log::test]
    fn test_multiple_frames_in_one_buffer() {
        let mut decoder = Http2FrameDecoder::new();
        let mut buf = BufAccumulator::new();

        let mut data = Vec::new();
        data.extend_from_slice(&[0, 0, 3, 0, 0, 0, 0, 0, 1]);
        data.extend_from_slice(b"abc");
        data.extend_from_slice(&[0, 0, 2, 0, 0, 0, 0, 0, 2]);
        data.extend_from_slice(b"de");

        buf.push(IoBuffer::copy_from_slice(&data));
        let frames = decode_all(&mut decoder, &mut buf);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].0.stream_id, 1);
        assert_eq!(frames[0].1.as_ref().unwrap().as_ref(), b"abc");
        assert_eq!(frames[1].0.stream_id, 2);
        assert_eq!(frames[1].1.as_ref().unwrap().as_ref(), b"de");
    }

    #[test_log::test]
    fn test_header_split_across_buffers() {
        let mut decoder = Http2FrameDecoder::new();
        let mut buf = BufAccumulator::new();

        let mut data = [0u8; 9 + 3];
        data[2] = 3;
        data[3] = 0;
        data[8] = 1;
        data[9..12].copy_from_slice(b"xyz");

        buf.push(IoBuffer::copy_from_slice(&data[..5]));
        assert!(matches!(
            decoder.decode(&mut buf).unwrap(),
            DecodeResult::NeedData
        ));

        buf.push(IoBuffer::copy_from_slice(&data[5..]));
        let frames = decode_all(&mut decoder, &mut buf);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0.length, 3);
        assert_eq!(frames[0].1.as_ref().unwrap().as_ref(), b"xyz");
    }

    #[test_log::test]
    fn test_payload_split_across_buffers() {
        let mut decoder = Http2FrameDecoder::new();
        let mut buf = BufAccumulator::new();

        let mut header_data = [0u8; 9];
        header_data[2] = 10;
        header_data[3] = 0;
        header_data[8] = 1;

        buf.push(IoBuffer::copy_from_slice(&header_data));
        assert!(matches!(
            decoder.decode(&mut buf).unwrap(),
            DecodeResult::NeedData
        ));

        buf.push(IoBuffer::copy_from_slice(b"1234"));
        assert!(matches!(
            decoder.decode(&mut buf).unwrap(),
            DecodeResult::NeedData
        ));

        buf.push(IoBuffer::copy_from_slice(b"567890"));
        let frames = decode_all(&mut decoder, &mut buf);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0.length, 10);
        assert_eq!(frames[0].1.as_ref().unwrap().as_ref(), b"1234567890");
    }

    #[test_log::test]
    fn test_decode_eof_returns_error() {
        let mut decoder = Http2FrameDecoder::new();
        let mut buf = BufAccumulator::new();
        buf.push(IoBuffer::copy_from_slice(b"partial"));
        assert!(decoder.decode_eof(&mut buf).is_err());
    }

    #[test_log::test]
    fn test_data_header_only_mode_returns_header_without_payload() {
        let mut decoder = Http2FrameDecoder::with_mode(DecodeMode::DataHeaderOnly);
        let mut buf = BufAccumulator::new();

        // DATA frame: type=0x0, length=5, stream_id=1, payload="hello"
        let mut data = vec![0u8; 9 + 5];
        data[2] = 5; // length = 5
        data[3] = 0; // DATA
        data[8] = 1; // stream_id = 1
        data[9..14].copy_from_slice(b"hello");

        buf.push(IoBuffer::copy_from_slice(&data));

        // Decoder returns header with payload=None (DataHeaderOnly mode)
        let result = decoder.decode(&mut buf).unwrap();
        match result {
            DecodeResult::Frame((header, payload)) => {
                assert_eq!(header.length, 5);
                assert_eq!(header.frame_type, Some(FrameType::Data));
                assert_eq!(header.stream_id, 1);
                assert!(
                    payload.is_none(),
                    "payload must be None in DataHeaderOnly mode"
                );
            }
            DecodeResult::NeedData => panic!("expected Frame, got NeedData"),
        }

        // Payload bytes remain in the accumulator
        assert_eq!(buf.remaining(), 5);
    }

    #[test_log::test]
    fn test_data_header_only_mode_non_data_frames_still_fully_decoded() {
        let mut decoder = Http2FrameDecoder::with_mode(DecodeMode::DataHeaderOnly);
        let mut buf = BufAccumulator::new();

        // SETTINGS frame: type=0x4, length=6 (one setting: 2 byte id + 4 byte value)
        let mut data = vec![0u8; 9 + 6];
        data[2] = 6; // length = 6
        data[3] = 4; // SETTINGS
        // stream_id=0 (connection-level)
        data[9..15].copy_from_slice(&[0, 3, 0, 0, 0, 100]); // MAX_CONCURRENT_STREAMS=100

        buf.push(IoBuffer::copy_from_slice(&data));

        let result = decoder.decode(&mut buf).unwrap();
        match result {
            DecodeResult::Frame((header, payload)) => {
                assert_eq!(header.frame_type, Some(FrameType::Settings));
                assert!(
                    payload.is_some(),
                    "non-DATA frames must be fully decoded even in DataHeaderOnly mode"
                );
                assert_eq!(payload.unwrap().as_ref(), &[0, 3, 0, 0, 0, 100]);
            }
            DecodeResult::NeedData => panic!("expected Frame, got NeedData"),
        }

        // Accumulator should be fully consumed
        assert_eq!(buf.remaining(), 0);
    }

    #[test_log::test]
    fn test_data_header_only_mode_zero_length_data_frame() {
        let mut decoder = Http2FrameDecoder::with_mode(DecodeMode::DataHeaderOnly);
        let mut buf = BufAccumulator::new();

        // DATA frame with length=0 (e.g., empty DATA+END_STREAM)
        let mut data = [0u8; 9];
        data[3] = 0; // DATA
        data[4] = 1; // END_STREAM flag
        data[8] = 1; // stream_id = 1

        buf.push(IoBuffer::copy_from_slice(&data));

        let result = decoder.decode(&mut buf).unwrap();
        match result {
            DecodeResult::Frame((header, payload)) => {
                assert_eq!(header.length, 0);
                assert_eq!(header.frame_type, Some(FrameType::Data));
                // Zero-length frames take the length==0 early return path,
                // which returns None regardless of mode.
                assert!(payload.is_none());
            }
            DecodeResult::NeedData => panic!("expected Frame, got NeedData"),
        }
        assert_eq!(buf.remaining(), 0);
    }

    #[test_log::test]
    fn test_data_header_only_mode_partial_payload_in_accumulator() {
        let mut decoder = Http2FrameDecoder::with_mode(DecodeMode::DataHeaderOnly);
        let mut buf = BufAccumulator::new();

        // DATA frame with length=100, but only push header + 30 bytes of payload
        let mut data = vec![0u8; 9 + 30];
        data[2] = 100; // length = 100
        data[3] = 0; // DATA
        data[8] = 1; // stream_id = 1
        data[9..39].fill(0xAB);

        buf.push(IoBuffer::copy_from_slice(&data));

        // In DataHeaderOnly mode, the decoder returns as soon as the header
        // is parsed — it doesn't wait for the full payload.
        let result = decoder.decode(&mut buf).unwrap();
        match result {
            DecodeResult::Frame((header, payload)) => {
                assert_eq!(header.length, 100);
                assert!(payload.is_none());
            }
            DecodeResult::NeedData => panic!("expected Frame, got NeedData"),
        }

        // The 30 payload bytes remain in the accumulator
        assert_eq!(buf.remaining(), 30);
    }
}
