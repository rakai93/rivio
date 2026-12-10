//! HTTP/1.1 request and response head decoders, and body decoder.
//!
//! These implement [`Decoder`] from rivio-codec and can be driven by
//! [`FramedRecv`](rivio_codec::parser::framed_recv::FramedRecv) or used
//! directly with a [`BufAccumulator`].

use std::str;

use error_stack::Report;
use rivio::memory::io_view::IoBufferView;
use rivio_codec::BufAccumulator;
use rivio_codec::parser::{DecodeResult, Decoder};

use super::ParseError;
use crate::headers::OwnedHeaders;

/// Decodes HTTP/1.1 request headers from a byte stream.
///
/// Scans for `\r\n\r\n` in the accumulator, then assembles contiguous header
/// bytes and delegates to [`super::request::parse_request`].
#[cfg(feature = "server")]
pub(crate) struct Http1RequestHeadDecoder {
    max_headers: usize,
    max_header_size: usize,
}

#[cfg(feature = "server")]
impl Http1RequestHeadDecoder {
    pub(crate) fn new(max_headers: usize, max_header_size: usize) -> Self {
        Self {
            max_headers,
            max_header_size,
        }
    }
}

#[cfg(feature = "server")]
impl Decoder for Http1RequestHeadDecoder {
    type Frame = (crate::request::IncomingRequest<()>, usize);
    type Error = ParseError;

    fn decode(
        &mut self,
        buf: &mut BufAccumulator,
    ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
        if buf.remaining() > self.max_header_size {
            return Err(Report::new(ParseError::HeaderTooLarge));
        }
        let header_end = match buf.find(b"\r\n\r\n") {
            Some(pos) => pos + 4,
            None => return Ok(DecodeResult::NeedData),
        };
        // assemble: zero-copy slice if data fits in front buffer, copy otherwise.
        let view = buf.assemble(header_end);
        match super::request::parse_request(view, self.max_headers)? {
            Some(result) => Ok(DecodeResult::Frame(result)),
            None => unreachable!("terminator found but httparse returned Partial"),
        }
    }

    fn decode_eof(
        &mut self,
        _buf: &mut BufAccumulator,
    ) -> Result<Self::Frame, Report<Self::Error>> {
        Err(Report::new(ParseError::IncompleteHeaders))
    }
}

/// Decodes HTTP/1.1 response headers from a byte stream.
///
/// Same pattern as [`Http1RequestHeadDecoder`] but delegates to
/// [`super::response::parse_response`].
#[cfg(feature = "client")]
pub(crate) struct Http1ResponseHeadDecoder {
    max_headers: usize,
    max_header_size: usize,
}

#[cfg(feature = "client")]
impl Http1ResponseHeadDecoder {
    pub(crate) fn new(max_headers: usize, max_header_size: usize) -> Self {
        Self {
            max_headers,
            max_header_size,
        }
    }
}

#[cfg(feature = "client")]
impl Decoder for Http1ResponseHeadDecoder {
    type Frame = (crate::response::IncomingResponse<()>, usize);
    type Error = ParseError;

    fn decode(
        &mut self,
        buf: &mut BufAccumulator,
    ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
        if buf.remaining() > self.max_header_size {
            return Err(Report::new(ParseError::HeaderTooLarge));
        }
        let header_end = match buf.find(b"\r\n\r\n") {
            Some(pos) => pos + 4,
            None => return Ok(DecodeResult::NeedData),
        };
        let view = buf.assemble(header_end);
        match super::response::parse_response(view, self.max_headers)? {
            Some(result) => Ok(DecodeResult::Frame(result)),
            None => unreachable!("terminator found but httparse returned Partial"),
        }
    }

    fn decode_eof(
        &mut self,
        _buf: &mut BufAccumulator,
    ) -> Result<Self::Frame, Report<Self::Error>> {
        Err(Report::new(ParseError::IncompleteHeaders))
    }
}

/// Frames produced by [`Http1BodyDecoder`].
#[derive(Debug)]
pub(crate) enum Http1BodyFrame {
    /// A chunk of body data.
    Data(IoBufferView),
    /// Trailer headers parsed from the terminal chunk.
    Trailers(OwnedHeaders),
    /// Body is complete. No more frames will be produced.
    Done,
}

/// Body framing error reported by [`Http1BodyDecoder`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum BodyDecodeError {
    /// Malformed chunk header or framing bytes.
    #[error("malformed body framing")]
    MalformedFraming,
    /// Trailer section exceeds the configured maximum size.
    #[error("trailers too large")]
    TrailersTooLarge,
}

/// HTTP/1.1 body decoder implementing the [`Decoder`] trait.
///
/// Encodes the full body framing state machine: `ContentLength`, `Chunked`
/// (with sub-states for chunk headers, data, trailing CRLF, and trailers),
/// and `Eof` (read-until-close, client-only).
///
/// The caller drives this decoder in a loop:
/// 1. Call `decode(&mut acc)`.
/// 2. On `NeedData`, push more data from the socket into the accumulator.
/// 3. On `Frame(Data(...))`, forward the data to the application.
/// 4. On `Frame(Trailers(...))`, stash the trailers.
/// 5. On `Frame(Done)`, the body is complete.
pub(crate) struct Http1BodyDecoder {
    state: BodyDecoderState,
    max_trailer_size: usize,
}

/// Indicates whether the caller can recv directly from the socket.
///
/// Returned by [`Http1BodyDecoder::recv_readiness`] to let callers match on a
/// single value rather than probing multiple decoder accessors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecvReadiness {
    /// The accumulator is empty and `bytes` raw data bytes can be received
    /// directly from the socket into the caller's buffer. For EOF framing,
    /// `bytes` is `u64::MAX` (no upper bound).
    Direct { bytes: u64 },
    /// The accumulator has raw data bytes that should be copied into the
    /// caller's buffer before direct recv is possible. `bytes` is the number
    /// of data bytes remaining in the current framing unit (content-length
    /// remaining, chunk remaining, or `u64::MAX` for EOF).
    DrainAccumulator { bytes: u64 },
    /// The decoder is at a framing boundary (chunk header, trailing CRLF,
    /// trailers). More wire bytes must be fed into the accumulator and the
    /// decoder driven until it reaches a data-yielding state.
    NeedDecode,
    /// The body is complete.
    Done,
}

#[derive(Debug)]
enum BodyDecoderState {
    ContentLength {
        remaining: u64,
    },
    Chunked(ChunkedState),
    #[cfg(feature = "client")]
    Eof,
    Done,
}

#[derive(Debug)]
enum ChunkedState {
    /// Waiting for the chunk size header line (`<hex>\r\n`).
    AwaitingChunkHeader,
    /// Reading chunk data bytes.
    ReadingData { remaining: u64 },
    /// Consuming the `\r\n` after chunk data.
    AwaitingDataTrailingCrlf,
    /// Terminal chunk received — waiting for trailers terminated by `\r\n\r\n`.
    AwaitingTrailers,
    /// Terminal state.
    Done,
}

impl Http1BodyDecoder {
    /// Creates a content-length decoder.
    pub(crate) fn content_length(remaining: u64, max_trailer_size: usize) -> Self {
        Self {
            state: BodyDecoderState::ContentLength { remaining },
            max_trailer_size,
        }
    }

    /// Creates a chunked transfer-encoding decoder.
    pub(crate) fn chunked(max_trailer_size: usize) -> Self {
        Self {
            state: BodyDecoderState::Chunked(ChunkedState::AwaitingChunkHeader),
            max_trailer_size,
        }
    }

    /// Creates an EOF-terminated decoder (read until connection close).
    #[cfg(feature = "client")]
    pub(crate) fn eof(max_trailer_size: usize) -> Self {
        Self {
            state: BodyDecoderState::Eof,
            max_trailer_size,
        }
    }

    /// Creates a decoder for a body that is already complete (no data expected).
    pub(crate) fn done() -> Self {
        Self {
            state: BodyDecoderState::Done,
            max_trailer_size: 0,
        }
    }

    /// Returns `true` if the decoder has reached terminal state.
    pub(crate) fn is_done(&self) -> bool {
        matches!(self.state, BodyDecoderState::Done)
    }

    /// Returns `Some(remaining)` for content-length and chunked (current chunk),
    /// `None` for EOF.
    pub(crate) fn remaining(&self) -> Option<u64> {
        match &self.state {
            BodyDecoderState::ContentLength { remaining }
            | BodyDecoderState::Chunked(ChunkedState::ReadingData { remaining }) => {
                Some(*remaining)
            }
            BodyDecoderState::Chunked(_) | BodyDecoderState::Done => Some(0),
            #[cfg(feature = "client")]
            BodyDecoderState::Eof => None,
        }
    }

    /// Returns the remaining content length for `ContentLength`-framed bodies only.
    ///
    /// Returns `None` for chunked, EOF, and done states.
    pub(crate) fn content_length_remaining(&self) -> Option<u64> {
        match &self.state {
            BodyDecoderState::ContentLength { remaining } => Some(*remaining),
            _ => None,
        }
    }

    /// Advances the content-length remaining counter by `n` bytes.
    ///
    /// Used by the fast path that recv's directly into the caller's buffer
    /// without going through the accumulator. Transitions to `Done` when
    /// remaining reaches zero.
    ///
    /// # Panics
    ///
    /// Panics if the decoder is not in `ContentLength` state or if `n > remaining`.
    pub(crate) fn advance_content_length(&mut self, n: u64) {
        match &mut self.state {
            BodyDecoderState::ContentLength { remaining } => {
                assert!(
                    n <= *remaining,
                    "advance_content_length: n ({n}) exceeds remaining ({remaining})",
                    remaining = *remaining
                );
                *remaining -= n;
                if *remaining == 0 {
                    self.state = BodyDecoderState::Done;
                }
            }
            _ => panic!("advance_content_length called in non-ContentLength state"),
        }
    }

    /// Reports whether the caller can recv directly from the socket into its
    /// own buffer, and if so, how many bytes.
    ///
    /// This centralizes the state-routing logic so callers can match on a
    /// single value rather than probing multiple accessor methods.
    pub(crate) fn recv_readiness(&self, acc_empty: bool) -> RecvReadiness {
        match &self.state {
            BodyDecoderState::Done => RecvReadiness::Done,

            BodyDecoderState::ContentLength { remaining } => {
                if acc_empty {
                    RecvReadiness::Direct { bytes: *remaining }
                } else {
                    RecvReadiness::DrainAccumulator { bytes: *remaining }
                }
            }

            #[cfg(feature = "client")]
            BodyDecoderState::Eof => {
                if acc_empty {
                    RecvReadiness::Direct { bytes: u64::MAX }
                } else {
                    RecvReadiness::DrainAccumulator { bytes: u64::MAX }
                }
            }

            BodyDecoderState::Chunked(ChunkedState::ReadingData { remaining })
                if *remaining > 0 =>
            {
                if acc_empty {
                    RecvReadiness::Direct { bytes: *remaining }
                } else {
                    RecvReadiness::DrainAccumulator { bytes: *remaining }
                }
            }

            // Chunked at a framing boundary (header, trailing CRLF, trailers, etc.)
            BodyDecoderState::Chunked(_) => RecvReadiness::NeedDecode,
        }
    }

    /// Advances the decoder's data counter by `n` bytes regardless of framing mode.
    ///
    /// Dispatches to the appropriate internal counter (content-length remaining,
    /// chunk data remaining) or is a no-op for EOF mode.
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds the remaining data in the current framing unit.
    pub(crate) fn advance_data(&mut self, n: u64) {
        match &mut self.state {
            BodyDecoderState::ContentLength { remaining } => {
                assert!(
                    n <= *remaining,
                    "advance_data: n ({n}) exceeds content-length remaining ({remaining})",
                    remaining = *remaining
                );
                *remaining -= n;
                if *remaining == 0 {
                    self.state = BodyDecoderState::Done;
                }
            }
            BodyDecoderState::Chunked(ChunkedState::ReadingData { remaining }) => {
                assert!(
                    n <= *remaining,
                    "advance_data: n ({n}) exceeds chunk remaining ({remaining})",
                    remaining = *remaining
                );
                *remaining -= n;
                if *remaining == 0 {
                    self.state = BodyDecoderState::Chunked(ChunkedState::AwaitingDataTrailingCrlf);
                }
            }
            #[cfg(feature = "client")]
            BodyDecoderState::Eof => {} // No counter to advance.
            _ => panic!("advance_data called in non-data state"),
        }
    }

    /// Returns `true` if the decoder is in EOF framing mode.
    #[cfg(feature = "client")]
    pub(crate) fn is_eof_framed(&self) -> bool {
        matches!(self.state, BodyDecoderState::Eof)
    }

    /// Transitions the decoder to `Done` state.
    ///
    /// Used by the `recv_exact` EOF path when the socket returns 0 (connection
    /// closed), signaling the natural end of an EOF-framed body.
    #[cfg(feature = "client")]
    pub(crate) fn mark_eof(&mut self) {
        debug_assert!(
            matches!(self.state, BodyDecoderState::Eof),
            "mark_eof called in non-EOF state"
        );
        self.state = BodyDecoderState::Done;
    }

    #[allow(clippy::unnecessary_wraps)] // consistent with decode_chunked signature
    fn decode_content_length(
        remaining: &mut u64,
        buf: &mut BufAccumulator,
    ) -> Result<DecodeResult<Http1BodyFrame>, Report<BodyDecodeError>> {
        if *remaining == 0 {
            return Ok(DecodeResult::Frame(Http1BodyFrame::Done));
        }
        if buf.is_empty() {
            return Ok(DecodeResult::NeedData);
        }
        // Consume up to `remaining` bytes from the front buffer.
        #[allow(clippy::cast_possible_truncation)]
        let take = (*remaining as usize).min(buf.remaining()); // capped by .min()
        let view = buf.consume(take);
        *remaining -= view.len() as u64;
        Ok(DecodeResult::Frame(Http1BodyFrame::Data(view)))
    }

    fn decode_chunked(
        chunked_state: &mut ChunkedState,
        buf: &mut BufAccumulator,
        max_trailer_size: usize,
    ) -> Result<DecodeResult<Http1BodyFrame>, Report<BodyDecodeError>> {
        match chunked_state {
            ChunkedState::AwaitingChunkHeader => {
                // Look for `\r\n` — the end of the chunk size line.
                let Some(crlf_pos) = buf.find(b"\r\n") else {
                    return Ok(DecodeResult::NeedData);
                };

                // Assemble the chunk size line for parsing.
                let line_view = buf.assemble(crlf_pos);
                let line: &[u8] = &line_view;

                // Strip chunk extensions (everything after `;`).
                let hex_part = match memchr::memchr(b';', line) {
                    Some(semi) => &line[..semi],
                    None => line,
                };

                let hex_str = str::from_utf8(hex_part)
                    .map_err(|_| Report::new(BodyDecodeError::MalformedFraming))?;
                let chunk_size = u64::from_str_radix(hex_str.trim(), 16)
                    .map_err(|_| Report::new(BodyDecodeError::MalformedFraming))?;

                // Consume the `\r\n` after the chunk size line.
                buf.advance(2);

                if chunk_size == 0 {
                    // Terminal chunk — transition to trailer parsing.
                    *chunked_state = ChunkedState::AwaitingTrailers;
                } else {
                    *chunked_state = ChunkedState::ReadingData {
                        remaining: chunk_size,
                    };
                }
                // Re-enter decode to produce the next frame.
                Self::decode_chunked(chunked_state, buf, max_trailer_size)
            }
            ChunkedState::ReadingData { remaining } => {
                if *remaining == 0 {
                    *chunked_state = ChunkedState::AwaitingDataTrailingCrlf;
                    return Self::decode_chunked(chunked_state, buf, max_trailer_size);
                }
                if buf.is_empty() {
                    return Ok(DecodeResult::NeedData);
                }
                #[allow(clippy::cast_possible_truncation)]
                let take = (*remaining as usize).min(buf.remaining()); // capped by .min()
                let view = buf.consume(take);
                *remaining -= view.len() as u64;
                Ok(DecodeResult::Frame(Http1BodyFrame::Data(view)))
            }
            ChunkedState::AwaitingDataTrailingCrlf => {
                if buf.remaining() < 2 {
                    return Ok(DecodeResult::NeedData);
                }
                buf.advance(2);
                *chunked_state = ChunkedState::AwaitingChunkHeader;
                // Re-enter to parse the next chunk header.
                Self::decode_chunked(chunked_state, buf, max_trailer_size)
            }
            ChunkedState::AwaitingTrailers => {
                // After the terminal chunk `0\r\n`, the remaining bytes are the
                // trailer section + final CRLF. The trailer section can be:
                //   - Empty: just `\r\n` (the final terminator)
                //   - Non-empty: `Name: value\r\n...\r\n` (trailers + terminator)
                //
                // We need at least 2 bytes to check for the empty case.
                if buf.remaining() < 2 {
                    return Ok(DecodeResult::NeedData);
                }

                // Check if this is the empty trailer case (starts with `\r\n`).
                if buf.peek(2).is_some_and(|p| p == b"\r\n") {
                    buf.advance(2);
                    *chunked_state = ChunkedState::Done;
                    return Ok(DecodeResult::Frame(Http1BodyFrame::Done));
                }

                // Non-empty trailers: look for `\r\n\r\n` to find the end.
                let Some(end) = buf.find(b"\r\n\r\n") else {
                    if buf.remaining() > max_trailer_size {
                        return Err(Report::new(BodyDecodeError::TrailersTooLarge));
                    }
                    return Ok(DecodeResult::NeedData);
                };

                // Parse trailer headers (everything before the final `\r\n\r\n`).
                // The `end` position points to the first `\r` of `\r\n\r\n`.
                // Trailers include trailing CRLF on each line, so assemble up to `end + 2`
                // to include the last header's `\r\n`.
                let trailer_view = buf.assemble(end + 2);
                let trailers = parse_trailer_headers(&trailer_view);
                buf.advance(2); // consume final `\r\n`
                *chunked_state = ChunkedState::Done;

                if let Some(t) = trailers {
                    return Ok(DecodeResult::Frame(Http1BodyFrame::Trailers(t)));
                }
                Ok(DecodeResult::Frame(Http1BodyFrame::Done))
            }
            ChunkedState::Done => Ok(DecodeResult::Frame(Http1BodyFrame::Done)),
        }
    }
}

impl Decoder for Http1BodyDecoder {
    type Frame = Http1BodyFrame;
    type Error = BodyDecodeError;

    fn decode(
        &mut self,
        buf: &mut BufAccumulator,
    ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
        match &mut self.state {
            BodyDecoderState::ContentLength { remaining } => {
                let result = Self::decode_content_length(remaining, buf)?;
                if *remaining == 0 {
                    self.state = BodyDecoderState::Done;
                }
                Ok(result)
            }
            BodyDecoderState::Chunked(chunked_state) => {
                let result = Self::decode_chunked(chunked_state, buf, self.max_trailer_size)?;
                if matches!(chunked_state, ChunkedState::Done) {
                    self.state = BodyDecoderState::Done;
                }
                Ok(result)
            }
            #[cfg(feature = "client")]
            BodyDecoderState::Eof => {
                if buf.is_empty() {
                    return Ok(DecodeResult::NeedData);
                }
                let view = buf.drain_front().unwrap();
                Ok(DecodeResult::Frame(Http1BodyFrame::Data(view)))
            }
            BodyDecoderState::Done => Ok(DecodeResult::Frame(Http1BodyFrame::Done)),
        }
    }

    #[allow(unused_variables)]
    fn decode_eof(&mut self, buf: &mut BufAccumulator) -> Result<Self::Frame, Report<Self::Error>> {
        match &self.state {
            #[cfg(feature = "client")]
            BodyDecoderState::Eof => {
                // EOF is the expected termination signal.
                self.state = BodyDecoderState::Done;
                if buf.is_empty() {
                    Ok(Http1BodyFrame::Done)
                } else {
                    // Drain remaining as final data frame. The caller will get
                    // Done on the next call.
                    let view = buf.drain_front().unwrap();
                    Ok(Http1BodyFrame::Data(view))
                }
            }
            BodyDecoderState::Done => Ok(Http1BodyFrame::Done),
            _ => {
                // Unexpected EOF mid-body.
                Err(Report::new(BodyDecodeError::MalformedFraming))
            }
        }
    }
}

/// Parses trailer headers from a byte slice containing HTTP/1.1 header lines.
///
/// Each line has the format `Name: value\r\n`. Invalid lines are silently
/// skipped (matching common HTTP parser behavior for trailers).
fn parse_trailer_headers(data: &[u8]) -> Option<OwnedHeaders> {
    let mut headers = OwnedHeaders::new();
    let mut pos = 0;

    while pos < data.len() {
        let line_end = match memchr::memmem::find(&data[pos..], b"\r\n") {
            Some(offset) => pos + offset,
            None => data.len(),
        };
        let line = &data[pos..line_end];
        if let Some(colon) = memchr::memchr(b':', line) {
            let name_bytes = &line[..colon];
            let value_start = colon + 1;
            let value_bytes = &line[value_start..];
            // Trim leading OWS (spaces and tabs).
            let value_bytes = value_bytes
                .iter()
                .position(|&b| b != b' ' && b != b'\t')
                .map_or(&[][..], |start| &value_bytes[start..]);

            if let Ok(name) = str::from_utf8(name_bytes) {
                headers.append(name, value_bytes);
            }
        }
        pos = line_end + 2;
    }

    if headers.is_empty() {
        None
    } else {
        Some(headers)
    }
}

#[cfg(test)]
mod tests {
    use rivio::memory::io::IoBuffer;
    use rivio_codec::parser::{DecodeResult, Decoder};

    use super::*;

    fn acc_with(data: &[u8]) -> BufAccumulator {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(data));
        acc
    }

    #[test_log::test]
    fn test_content_length_full_body_in_one_chunk() {
        let mut decoder = Http1BodyDecoder::content_length(5, 8192);
        let mut acc = acc_with(b"hello");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"hello");

        let result = decoder.decode(&mut acc).unwrap();
        assert!(
            matches!(result, DecodeResult::Frame(Http1BodyFrame::Done)),
            "expected Done after all content consumed"
        );
        assert!(decoder.is_done(), "decoder should be in done state");
    }

    #[test_log::test]
    fn test_content_length_partial_body_needs_data() {
        let mut decoder = Http1BodyDecoder::content_length(10, 8192);
        let mut acc = acc_with(b"hello");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"hello");
        assert!(!decoder.is_done(), "decoder should not be done yet");

        let result = decoder.decode(&mut acc).unwrap();
        assert!(
            matches!(result, DecodeResult::NeedData),
            "expected NeedData when accumulator is empty"
        );
    }

    #[test_log::test]
    fn test_content_length_zero_returns_done_immediately() {
        let mut decoder = Http1BodyDecoder::content_length(0, 8192);
        let mut acc = BufAccumulator::new();

        let result = decoder.decode(&mut acc).unwrap();
        assert!(
            matches!(result, DecodeResult::Frame(Http1BodyFrame::Done)),
            "zero-length body should be immediately done"
        );
        assert!(decoder.is_done());
    }

    #[test_log::test]
    fn test_chunked_single_chunk() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        let mut acc = acc_with(b"5\r\nhello\r\n0\r\n\r\n");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"hello");

        let result = decoder.decode(&mut acc).unwrap();
        assert!(
            matches!(result, DecodeResult::Frame(Http1BodyFrame::Done)),
            "expected Done after terminal chunk"
        );
        assert!(decoder.is_done());
    }

    #[test_log::test]
    fn test_chunked_multiple_chunks() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        let mut acc = acc_with(b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"abc");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame for second chunk");
        };
        assert_eq!(&*view, b"de");

        let result = decoder.decode(&mut acc).unwrap();
        assert!(matches!(result, DecodeResult::Frame(Http1BodyFrame::Done)));
    }

    #[test_log::test]
    fn test_chunked_with_extensions_ignored() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        let mut acc = acc_with(b"5;ext=val\r\nhello\r\n0\r\n\r\n");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"hello");
    }

    #[test_log::test]
    fn test_chunked_with_trailers() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        let mut acc = acc_with(b"3\r\nabc\r\n0\r\nX-Checksum: abc123\r\n\r\n");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"abc");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Trailers(trailers)) = result else {
            panic!("expected Trailers frame");
        };
        assert_eq!(
            trailers.get("x-checksum"),
            Some(b"abc123".as_slice()),
            "trailer value should be trimmed and accessible"
        );

        let result = decoder.decode(&mut acc).unwrap();
        assert!(matches!(result, DecodeResult::Frame(Http1BodyFrame::Done)));
    }

    #[test_log::test]
    fn test_chunked_needs_data_mid_header() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        let mut acc = acc_with(b"5\r\nhel");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"hel");

        // Now the decoder wants the trailing CRLF + next chunk header.
        let result = decoder.decode(&mut acc).unwrap();
        assert!(
            matches!(result, DecodeResult::NeedData),
            "expected NeedData when partial chunk remains"
        );
    }

    #[test_log::test]
    fn test_chunked_malformed_hex_returns_error() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        let mut acc = acc_with(b"ZZ\r\n");

        let result = decoder.decode(&mut acc);
        assert!(result.is_err(), "malformed hex should return error");
    }

    #[test_log::test]
    fn test_chunked_trailers_too_large() {
        let mut decoder = Http1BodyDecoder::chunked(10); // very small limit
        let mut acc = acc_with(b"0\r\nX-Long-Header: this-value-is-way-too-long\r\n");

        let result = decoder.decode(&mut acc);
        assert!(result.is_err(), "oversized trailers should return error");
    }

    #[test_log::test]
    fn test_eof_drains_accumulator() {
        let mut decoder = Http1BodyDecoder::eof(8192);
        let mut acc = acc_with(b"some data");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"some data");
        assert!(
            !decoder.is_done(),
            "eof decoder only finishes on decode_eof"
        );
    }

    #[test_log::test]
    fn test_eof_empty_returns_need_data() {
        let mut decoder = Http1BodyDecoder::eof(8192);
        let mut acc = BufAccumulator::new();

        let result = decoder.decode(&mut acc).unwrap();
        assert!(matches!(result, DecodeResult::NeedData));
    }

    #[test_log::test]
    fn test_decode_eof_terminates_eof_decoder() {
        let mut decoder = Http1BodyDecoder::eof(8192);
        let mut acc = acc_with(b"final");

        let frame = decoder.decode_eof(&mut acc).unwrap();
        let Http1BodyFrame::Data(view) = frame else {
            panic!("expected Data frame from decode_eof");
        };
        assert_eq!(&*view, b"final");

        let frame = decoder.decode_eof(&mut acc).unwrap();
        assert!(
            matches!(frame, Http1BodyFrame::Done),
            "second decode_eof should return Done"
        );
        assert!(decoder.is_done());
    }

    #[test_log::test]
    fn test_decode_eof_empty_eof_decoder_returns_done() {
        let mut decoder = Http1BodyDecoder::eof(8192);
        let mut acc = BufAccumulator::new();

        let frame = decoder.decode_eof(&mut acc).unwrap();
        assert!(matches!(frame, Http1BodyFrame::Done));
        assert!(decoder.is_done());
    }

    #[test_log::test]
    fn test_decode_eof_on_content_length_is_error() {
        let mut decoder = Http1BodyDecoder::content_length(10, 8192);
        let mut acc = BufAccumulator::new();

        let result = decoder.decode_eof(&mut acc);
        assert!(
            result.is_err(),
            "unexpected EOF mid content-length should error"
        );
    }

    #[test_log::test]
    fn test_done_decoder_always_returns_done() {
        let mut decoder = Http1BodyDecoder::done();
        let mut acc = BufAccumulator::new();

        let result = decoder.decode(&mut acc).unwrap();
        assert!(matches!(result, DecodeResult::Frame(Http1BodyFrame::Done)));
        assert!(decoder.is_done());
    }

    #[test_log::test]
    fn test_advance_content_length_decrements() {
        let mut decoder = Http1BodyDecoder::content_length(10, 8192);
        assert_eq!(decoder.content_length_remaining(), Some(10));

        decoder.advance_content_length(4);
        assert_eq!(decoder.content_length_remaining(), Some(6));

        decoder.advance_content_length(6);
        assert_eq!(decoder.content_length_remaining(), None); // now Done
        assert!(decoder.is_done());
    }

    #[test_log::test]
    #[should_panic(expected = "exceeds remaining")]
    fn test_advance_content_length_panics_on_overflow() {
        let mut decoder = Http1BodyDecoder::content_length(5, 8192);
        decoder.advance_content_length(6);
    }

    #[test_log::test]
    #[should_panic(expected = "non-ContentLength state")]
    fn test_advance_content_length_panics_in_wrong_state() {
        let mut decoder = Http1BodyDecoder::chunked(8192);
        decoder.advance_content_length(1);
    }

    #[test_log::test]
    fn test_remaining_content_length() {
        let decoder = Http1BodyDecoder::content_length(42, 8192);
        assert_eq!(decoder.remaining(), Some(42));
    }

    #[test_log::test]
    fn test_remaining_chunked_between_chunks() {
        let decoder = Http1BodyDecoder::chunked(8192);
        assert_eq!(decoder.remaining(), Some(0));
    }

    #[test_log::test]
    fn test_remaining_eof_is_none() {
        let decoder = Http1BodyDecoder::eof(8192);
        assert_eq!(decoder.remaining(), None);
    }

    #[test_log::test]
    fn test_remaining_done_is_zero() {
        let decoder = Http1BodyDecoder::done();
        assert_eq!(decoder.remaining(), Some(0));
    }

    #[test_log::test]
    fn test_parse_trailer_headers_single() {
        let data = b"X-Foo: bar\r\n";
        let headers = parse_trailer_headers(data).unwrap();
        assert_eq!(headers.get("x-foo"), Some(b"bar".as_slice()));
    }

    #[test_log::test]
    fn test_parse_trailer_headers_trims_ows() {
        let data = b"Key:  \tspaced\r\n";
        let headers = parse_trailer_headers(data).unwrap();
        assert_eq!(headers.get("Key"), Some(b"spaced".as_slice()));
    }

    #[test_log::test]
    fn test_parse_trailer_headers_empty_returns_none() {
        assert!(
            parse_trailer_headers(b"").is_none(),
            "empty input should produce None"
        );
    }

    #[test_log::test]
    fn test_parse_trailer_headers_invalid_line_skipped() {
        let data = b"no-colon-here\r\nValid: yes\r\n";
        let headers = parse_trailer_headers(data).unwrap();
        assert_eq!(headers.get("Valid"), Some(b"yes".as_slice()));
    }

    #[test_log::test]
    fn test_content_length_caps_to_remaining() {
        let mut decoder = Http1BodyDecoder::content_length(3, 8192);
        // Push more data than content-length.
        let mut acc = acc_with(b"abcdef");

        let result = decoder.decode(&mut acc).unwrap();
        let DecodeResult::Frame(Http1BodyFrame::Data(view)) = result else {
            panic!("expected Data frame");
        };
        assert_eq!(&*view, b"abc", "should only consume up to remaining");
        assert_eq!(acc.remaining(), 3, "leftover bytes must remain in acc");
    }
}
