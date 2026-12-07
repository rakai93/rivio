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
//! ```rust
//! use error_stack::Report;
//! use rivio_codec::BufAccumulator;
//! use rivio_codec::parser::{DecodeResult, Decoder};
//! use rivio::memory::io_view::IoBufferView;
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
//!             let line = buf.consume(pos + 1);
//!             Ok(DecodeResult::Frame(line))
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
