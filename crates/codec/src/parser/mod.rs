//! Protocol-specific frame parsing.
//!
//! This module provides the [`Decoder`] trait for implementing protocol parsers
//! and [`FramedRecv`](framed_recv::FramedRecv) for driving decoders from async
//! receive streams.
//!
//! # Implementing a Decoder
//!
//! A decoder inspects a [`BufAccumulator`] and either produces a frame or signals
//! that more data is needed:
//!
//! ```rust
//! use error_stack::Report;
//! use rivio::memory::io_view::IoBufferView;
//! use rivio_codec::BufAccumulator;
//! use rivio_codec::parser::{DecodeResult, Decoder};
//!
//! /// Decodes length-prefixed binary frames: [u16 big-endian length][payload].
//! struct LengthPrefixedDecoder;
//!
//! #[derive(Debug, thiserror::Error)]
//! #[error("frame too large: {0} bytes")]
//! struct FrameError(usize);
//!
//! impl Decoder for LengthPrefixedDecoder {
//!     type Frame = Vec<IoBufferView>;
//!     type Error = FrameError;
//!
//!     fn decode(
//!         &mut self,
//!         buf: &mut BufAccumulator,
//!     ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
//!         // Need at least 2 bytes for the length prefix.
//!         let header = match buf.peek(2) {
//!             Some(h) if h.len() == 2 => h,
//!             _ => return Ok(DecodeResult::NeedData),
//!         };
//!
//!         let frame_len = u16::from_be_bytes([header[0], header[1]]) as usize;
//!         if frame_len > 65535 {
//!             return Err(Report::new(FrameError(frame_len)));
//!         }
//!
//!         // Check if we have the full frame.
//!         if buf.remaining() < 2 + frame_len {
//!             return Ok(DecodeResult::NeedData);
//!         }
//!
//!         // Skip the length prefix and consume the payload.
//!         buf.advance(2);
//!         let payload = buf.consume_exact(frame_len);
//!         Ok(DecodeResult::Frame(payload))
//!     }
//!
//!     fn decode_eof(
//!         &mut self,
//!         buf: &mut BufAccumulator,
//!     ) -> Result<Self::Frame, Report<Self::Error>> {
//!         Err(Report::new(FrameError(buf.remaining())))
//!     }
//! }
//! ```
//!
//! # Using FramedRecv
//!
//! [`FramedRecv`](framed_recv::FramedRecv) wraps an async receive stream and a decoder
//! into a [`Stream`](futures_util::Stream) of decoded frames:
//!
//! ```rust
//! use rivio_codec::parser::framed_recv::FramedRecv;
//! # use rivio_codec::parser::{DecodeResult, Decoder};
//! # use rivio_codec::BufAccumulator;
//! # use error_stack::Report;
//! # use rivio::memory::io_view::IoBufferView;
//! # #[derive(Debug, thiserror::Error)]
//! # #[error("e")]
//! # struct E;
//! # struct MyDecoder;
//! # impl Decoder for MyDecoder {
//! #     type Frame = IoBufferView;
//! #     type Error = E;
//! #     fn decode(&mut self, buf: &mut BufAccumulator) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> { todo!() }
//! #     fn decode_eof(&mut self, buf: &mut BufAccumulator) -> Result<Self::Frame, Report<Self::Error>> { todo!() }
//! # }
//!
//! // Assuming `recv_stream` is a Stream<Item = Result<IoBuffer, Report<E>>>.
//! # fn example(recv_stream: impl futures_util::Stream<Item = Result<rivio::memory::io::IoBuffer, Report<E>>>) {
//! let framed = FramedRecv::new(recv_stream, MyDecoder);
//! // `framed` is now a Stream<Item = Result<IoBufferView, Report<E>>>.
//! // Use with StreamExt::next(), select!, or any other async stream combinator.
//! # }
//! ```

pub mod drive_once;
pub mod framed_recv;

use std::fmt;

use error_stack::Report;

use crate::BufAccumulator;

/// Result of a single [`Decoder::decode`] attempt.
#[derive(Debug)]
pub enum DecodeResult<F> {
    /// A complete frame was decoded and consumed from the accumulator.
    Frame(F),
    /// Not enough data is available. The caller should push more buffers
    /// and call [`Decoder::decode`] again.
    NeedData,
}

/// Protocol-specific frame decoder.
///
/// Implementations inspect a [`BufAccumulator`] and either produce a frame,
/// signal "need more data", or report an error.
///
/// # Contract
///
/// - Decoders MUST consume bytes from the accumulator (via [`BufAccumulator::consume`],
///   [`BufAccumulator::advance`], etc.) before returning [`DecodeResult::Frame`].
/// - Returning [`DecodeResult::NeedData`] signals the driving loop to read more data.
///   The decoder MUST NOT consume any bytes when returning `NeedData`.
/// - [`decode_eof`](Decoder::decode_eof) is called exactly once when the source stream
///   ends. It must either produce a final frame or return an error.
pub trait Decoder {
    /// The frame type produced by this decoder.
    type Frame;

    /// The error type for decode failures.
    ///
    /// Must implement `Display + Debug` to be wrapped in an
    /// [`error_stack::Report`] for rich error context.
    type Error: fmt::Display + fmt::Debug + 'static;

    /// Attempt to decode the next frame from `buf`.
    ///
    /// # Errors
    ///
    /// Returns an error if the buffered data is malformed or violates
    /// protocol constraints.
    fn decode(
        &mut self,
        buf: &mut BufAccumulator,
    ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>>;

    /// Called when the source stream is exhausted (EOF).
    ///
    /// Must either produce a final frame from remaining buffered data or return
    /// an error (e.g., unexpected EOF with partial data). There is no "need more
    /// data" option — the stream is done.
    ///
    /// # Errors
    ///
    /// Returns an error if remaining buffered data is incomplete or invalid.
    fn decode_eof(&mut self, buf: &mut BufAccumulator) -> Result<Self::Frame, Report<Self::Error>>;
}
