//! Stream adapter that drives a [`Decoder`] from an async buffer source.
//!
//! [`FramedRecv`] bridges the gap between a raw receive stream (producing
//! [`IoBuffer`]s) and a protocol decoder. It handles the push-decode loop
//! internally, yielding fully parsed frames as a [`Stream`].
//!
//! # When to use `FramedRecv` vs [`drive_once`](super::drive_once::drive_once)
//!
//! Use `FramedRecv` when frames flow continuously and you want a `Stream` interface
//! (e.g., WebSocket messages, log streams). Use `drive_once` when you need one frame
//! at a time with control between frames (e.g., HTTP request/response cycles).

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use error_stack::Report;
use futures_util::Stream;
use pin_project::pin_project;
use rivio::memory::io::IoBuffer;

use crate::BufAccumulator;

use super::{DecodeResult, Decoder};

/// A [`Stream`] that reads from an async source and yields decoded frames.
///
/// Wraps any `Stream<Item = Result<IoBuffer, E>>` (such as a socket recv stream)
/// and a [`Decoder`] implementation. Each buffer received from the source is pushed
/// into an internal [`BufAccumulator`], then the decoder is polled in a loop until
/// it returns [`DecodeResult::NeedData`].
///
/// When the source stream ends (EOF), [`Decoder::decode_eof`] is called to flush
/// any final frame from buffered data.
///
/// # Protocol Upgrades
///
/// After consuming some frames, you can call [`into_parts`](Self::into_parts) to
/// decompose the stream and recover any unconsumed buffered data. This is useful
/// for protocol upgrades (e.g., HTTP → WebSocket) where the remaining bytes belong
/// to the new protocol.
///
/// # Example
///
/// ```rust,no_run
/// use rivio_codec::parser::framed_recv::FramedRecv;
/// use rivio_codec::parser::{DecodeResult, Decoder};
/// use rivio_codec::BufAccumulator;
/// use rivio::memory::io::IoBuffer;
/// use rivio::memory::io_view::IoBufferView;
/// use error_stack::Report;
/// # #[derive(Debug, thiserror::Error)]
/// # #[error("e")]
/// # struct E;
///
/// # struct LineDecoder;
/// # impl Decoder for LineDecoder {
/// #     type Frame = IoBufferView;
/// #     type Error = E;
/// #     fn decode(&mut self, buf: &mut BufAccumulator) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> { todo!() }
/// #     fn decode_eof(&mut self, buf: &mut BufAccumulator) -> Result<Self::Frame, Report<Self::Error>> { todo!() }
/// # }
///
/// # fn example(recv_stream: impl futures_util::Stream<Item = Result<IoBuffer, Report<E>>> + Unpin) {
/// let mut framed = FramedRecv::new(recv_stream, LineDecoder);
///
/// // Use as a stream (e.g., with StreamExt::next() in an async context).
/// // Each item is Result<IoBufferView, Report<E>>.
/// # }
/// ```
#[pin_project]
#[must_use]
pub struct FramedRecv<S, D> {
    #[pin]
    source: S,
    decoder: D,
    buf: BufAccumulator,
    eof: bool,
}

impl<S, D: Decoder> FramedRecv<S, D> {
    /// Creates a new `FramedRecv` wrapping the given source stream and decoder.
    pub fn new(source: S, decoder: D) -> Self {
        Self {
            source,
            decoder,
            buf: BufAccumulator::new(),
            eof: false,
        }
    }

    /// Returns a reference to the decoder.
    pub fn decoder(&self) -> &D {
        &self.decoder
    }

    /// Returns a mutable reference to the decoder.
    pub fn decoder_mut(&mut self) -> &mut D {
        &mut self.decoder
    }

    /// Returns a reference to the internal accumulator.
    pub fn accumulator(&self) -> &BufAccumulator {
        &self.buf
    }

    /// Returns a mutable reference to the internal accumulator.
    pub fn accumulator_mut(&mut self) -> &mut BufAccumulator {
        &mut self.buf
    }

    /// Consumes the stream, returning the source, decoder, and buffered data.
    pub fn into_parts(self) -> (S, D, BufAccumulator) {
        (self.source, self.decoder, self.buf)
    }
}

impl<S, D> fmt::Debug for FramedRecv<S, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FramedRecv")
            .field("buf", &self.buf)
            .field("eof", &self.eof)
            .finish_non_exhaustive()
    }
}

impl<S, D, E> Stream for FramedRecv<S, D>
where
    S: Stream<Item = Result<IoBuffer, E>>,
    D: Decoder,
    E: Into<Report<D::Error>>,
{
    type Item = Result<D::Frame, Report<D::Error>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if *this.eof {
            return Poll::Ready(None);
        }

        loop {
            // Try decoding from buffered data first.
            match this.decoder.decode(this.buf) {
                Ok(DecodeResult::Frame(frame)) => return Poll::Ready(Some(Ok(frame))),
                Ok(DecodeResult::NeedData) => {}
                Err(e) => {
                    *this.eof = true;
                    return Poll::Ready(Some(Err(e)));
                }
            }

            // Need more data — poll the source.
            match this.source.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(buf))) => {
                    this.buf.push(buf);
                    // Loop back to try decoding again.
                }
                Poll::Ready(Some(Err(e))) => {
                    *this.eof = true;
                    return Poll::Ready(Some(Err(e.into())));
                }
                Poll::Ready(None) => {
                    // Source exhausted — try to flush a final frame.
                    *this.eof = true;
                    if this.buf.is_empty() {
                        return Poll::Ready(None);
                    }
                    return match this.decoder.decode_eof(this.buf) {
                        Ok(frame) => Poll::Ready(Some(Ok(frame))),
                        Err(e) => Poll::Ready(Some(Err(e))),
                    };
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<S, D, E> futures_util::stream::FusedStream for FramedRecv<S, D>
where
    S: Stream<Item = Result<IoBuffer, E>>,
    D: Decoder,
    E: Into<Report<D::Error>>,
{
    fn is_terminated(&self) -> bool {
        self.eof
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::task::{Context, Poll, Waker};

    use error_stack::Report;
    use futures_util::Stream;

    use super::*;

    /// Error type for the test decoder.
    #[derive(Debug, thiserror::Error)]
    #[error("{0}")]
    struct LineError(String);

    /// A decoder that splits on `\n`, yielding one IoBufferView per line.
    struct LineDecoder;

    impl Decoder for LineDecoder {
        type Frame = rivio::memory::io_view::IoBufferView;
        type Error = LineError;

        fn decode(
            &mut self,
            buf: &mut BufAccumulator,
        ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
            if let Some(pos) = buf.find(b"\n") {
                // Consume the line including the \n.
                let views = buf.consume_exact(pos + 1);
                // For simplicity, return the first view (tests use single-buffer inputs).
                // A real impl would concatenate if spanning.
                Ok(DecodeResult::Frame(views.into_iter().next().unwrap()))
            } else {
                Ok(DecodeResult::NeedData)
            }
        }

        fn decode_eof(
            &mut self,
            buf: &mut BufAccumulator,
        ) -> Result<Self::Frame, Report<Self::Error>> {
            if buf.is_empty() {
                Err(Report::new(LineError("unexpected EOF".into())))
            } else {
                // Return remaining data as final line (no trailing \n).
                Ok(buf.drain_front().unwrap())
            }
        }
    }

    /// A mock stream that yields IoBuffers from a VecDeque.
    struct MockStream {
        items: VecDeque<Result<IoBuffer, Report<LineError>>>,
    }

    impl MockStream {
        fn from_slices(slices: &[&[u8]]) -> Self {
            Self {
                items: slices
                    .iter()
                    .map(|s| Ok(IoBuffer::copy_from_slice(s)))
                    .collect(),
            }
        }

        fn with_error(mut self, err: LineError) -> Self {
            self.items.push_back(Err(Report::new(err)));
            self
        }
    }

    impl Stream for MockStream {
        type Item = Result<IoBuffer, Report<LineError>>;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.items.pop_front())
        }
    }

    fn block_on_stream<S: Stream + Unpin>(mut stream: S) -> Vec<S::Item> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut results = Vec::new();
        loop {
            match Pin::new(&mut stream).poll_next(&mut cx) {
                Poll::Ready(Some(item)) => results.push(item),
                Poll::Ready(None) => break,
                Poll::Pending => panic!("mock stream should never pend"),
            }
        }
        results
    }

    #[test_log::test]
    fn test_yields_frames_from_complete_data() {
        let stream = MockStream::from_slices(&[b"hello\nworld\n"]);
        let framed = FramedRecv::new(stream, LineDecoder);
        let results = block_on_stream(framed);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].as_ref().unwrap().as_ref(), b"hello\n");
        assert_eq!(results[1].as_ref().unwrap().as_ref(), b"world\n");
    }

    #[test_log::test]
    fn test_accumulates_across_polls() {
        let stream = MockStream::from_slices(&[b"hel", b"lo\nwo", b"rld\n"]);
        let framed = FramedRecv::new(stream, LineDecoder);
        let results = block_on_stream(framed);
        assert_eq!(results.len(), 2);
        // First line spans first two buffers — consume_exact returns multiple views.
        // We just check the first view of each frame.
        assert!(results[0].is_ok());
        assert!(results[1].is_ok());
    }

    #[test_log::test]
    fn test_terminates_on_source_eof() {
        let stream = MockStream::from_slices(&[b"hello\n"]);
        let framed = FramedRecv::new(stream, LineDecoder);
        let results = block_on_stream(framed);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].as_ref().unwrap().as_ref(), b"hello\n");
    }

    #[test_log::test]
    fn test_decode_eof_flushes_partial() {
        // Data without trailing \n — decode_eof should emit it.
        let stream = MockStream::from_slices(&[b"partial"]);
        let framed = FramedRecv::new(stream, LineDecoder);
        let results = block_on_stream(framed);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].as_ref().unwrap().as_ref(), b"partial");
    }

    #[test_log::test]
    fn test_propagates_source_error() {
        let stream =
            MockStream::from_slices(&[b"hello\n"]).with_error(LineError("source fail".into()));
        let framed = FramedRecv::new(stream, LineDecoder);
        let results = block_on_stream(framed);
        assert_eq!(results.len(), 2);
        assert!(results[0].is_ok());
        assert!(results[1].is_err());
    }

    #[test_log::test]
    fn test_propagates_decoder_error() {
        /// A decoder that always errors.
        struct FailDecoder;
        impl Decoder for FailDecoder {
            type Frame = ();
            type Error = LineError;
            fn decode(
                &mut self,
                _buf: &mut BufAccumulator,
            ) -> Result<DecodeResult<()>, Report<LineError>> {
                Err(Report::new(LineError("decode fail".into())))
            }
            fn decode_eof(&mut self, _buf: &mut BufAccumulator) -> Result<(), Report<LineError>> {
                Err(Report::new(LineError("eof fail".into())))
            }
        }

        let stream = MockStream::from_slices(&[b"data"]);
        let framed = FramedRecv::new(stream, FailDecoder);
        let results = block_on_stream(framed);
        assert_eq!(results.len(), 1);
        assert!(results[0].is_err());
    }

    #[test_log::test]
    fn test_into_parts_preserves_leftover() {
        let stream = MockStream::from_slices(&[b"hello\nleftover"]);
        let mut framed = FramedRecv::new(stream, LineDecoder);

        // Consume one frame.
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let result = Pin::new(&mut framed).poll_next(&mut cx);
        assert!(matches!(result, Poll::Ready(Some(Ok(_)))));

        // Decompose — leftover should be in accumulator.
        let (_source, _decoder, acc) = framed.into_parts();
        assert_eq!(acc.remaining(), 8); // "leftover" minus what was consumed
    }
}
