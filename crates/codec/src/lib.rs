//! General-purpose codec framework for zero-copy parsing from async recv streams.
//!
//! `rivio-codec` provides the infrastructure for implementing protocol parsers on top of
//! rivio's asynchronous receive operations. It handles buffer management, frame boundary
//! detection, and the async poll loop so that protocol implementations only need to define
//! how to detect and extract frames.
//!
//! # Architecture
//!
//! ```text
//! ┌───────────────────────┐
//! │  Protocol Decoder     │  ← You implement this (e.g., HTTP/1.1, WebSocket, custom)
//! │  (Decoder trait)      │
//! └───────────┬───────────┘
//!             │ decode(&mut BufAccumulator)
//! ┌───────────▼───────────┐
//! │  BufAccumulator       │  ← Zero-copy buffer chain with peek/consume/find
//! └───────────┬───────────┘
//!             │ push(IoBuffer)
//! ┌───────────▼───────────┐
//! │  FramedRecv<S, D>     │  ← Drives the decoder from an async recv stream
//! │  (Stream adapter)     │
//! └───────────────────────┘
//! ```
//!
//! # Quick Start
//!
//! ```
//! use bytes::BufMut;
//! use error_stack::Report;
//! use futures_util::StreamExt;
//! use rivio_codec::BufAccumulator;
//! use rivio_codec::parser::{DecodeResult, Decoder, framed_recv::FramedRecv};
//! use rivio::memory::{io::IoBuffer, io_view::IoBufferView};
//!
//! /// A simple line-based decoder that splits input on `\n`.
//! struct LineDecoder;
//!
//! #[derive(Debug, thiserror::Error)]
//! #[error("line decode error: {0}")]
//! struct LineError(&'static str);
//!
//! impl Decoder for LineDecoder {
//!     type Frame = IoBufferView;
//!     type Error = LineError;
//!
//!     fn decode(
//!         &mut self,
//!         buf: &mut BufAccumulator,
//!     ) -> Result<DecodeResult<Self::Frame>, Report<Self::Error>> {
//!         // Search for newline across the buffer chain.
//!         if let Some(pos) = buf.find(b"\n") {
//!             // Consume the line including the delimiter.
//!             let mut lines = buf.consume_exact(pos + 1);
//!             if lines.len() == 1 {
//!                 Ok(DecodeResult::Frame(lines.remove(0)))
//!             } else {
//!                 let len: usize = lines.iter().map(|line| line.len()).sum();
//!                 let mut buffer = rivio::alloc_io_buffer(len + 4);
//!                 for line in lines {
//!                     buffer.put(line);
//!                 }
//!                 Ok(DecodeResult::Frame(buffer.freeze()))
//!             }
//!         } else {
//!             Ok(DecodeResult::NeedData)
//!         }
//!     }
//!
//!     fn decode_eof(
//!         &mut self,
//!         buf: &mut BufAccumulator,
//!     ) -> Result<Self::Frame, Report<Self::Error>> {
//!         if buf.is_empty() {
//!             Err(Report::new(LineError("unexpected EOF")))
//!         } else {
//!             Ok(buf.drain_front().unwrap())
//!         }
//!     }
//! }
//!
//! # #[rivio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let stream = futures_util::stream::iter(["foo", "bar\nnext ", "line\n\n", "the-end"])
//!     .map(|str| Ok::<_, LineError>(IoBuffer::from_static_str(str)));
//! let framed = FramedRecv::new(stream, LineDecoder);
//! let lines: Vec<Result<IoBufferView, _>> = framed.collect().await;
//!
//! assert_eq!(lines.len(), 4);
//! assert_eq!(&**lines[0].as_ref().unwrap(), &b"foobar\n"[..]);
//! assert_eq!(&**lines[1].as_ref().unwrap(), &b"next line\n"[..]);
//! assert_eq!(&**lines[2].as_ref().unwrap(), &b"\n"[..]);
//! assert_eq!(&**lines[3].as_ref().unwrap(), &b"the-end"[..]);
//! # Ok(())
//! # }
//! ```
//!
//! # Module Layout
//!
//! - [`buf_accumulator`] — The [`BufAccumulator`] type for managing received buffer chains.
//! - [`parser`] — The [`Decoder`](parser::Decoder) trait, [`DecodeResult`](parser::DecodeResult),
//!   and [`FramedRecv`](parser::framed_recv::FramedRecv) stream adapter.

pub mod buf_accumulator;
pub mod parser;

pub use buf_accumulator::BufAccumulator;
