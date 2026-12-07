//! Single-frame decoder driver.
//!
//! [`drive_once`] pulls exactly one frame from a decoder by repeatedly calling
//! [`Decoder::decode`] and fetching more data via a caller-supplied async closure
//! until a complete frame is produced.
//!
//! # When to use `drive_once` vs [`FramedRecv`](super::framed_recv::FramedRecv)
//!
//! | | `drive_once` | `FramedRecv` |
//! |---|---|---|
//! | **Returns** | One frame, then gives control back | Continuous `Stream<Item = Frame>` |
//! | **Cancellation** | Race the future against a timer via `select!` | Cancel the stream externally |
//! | **Between frames** | Caller can transition decoder state, send responses, etc. | Frames flow continuously |
//! | **Best for** | Request/response protocols (HTTP/1.1, handshakes) | Streaming protocols (WebSocket, log tailing) |
//!
//! # Timeout handling
//!
//! `drive_once` does not accept a timeout parameter. Instead, race the entire
//! call against a timer at the call site:
//!
//! ```rust,no_run
//! # use rivio_codec::BufAccumulator;
//! # use rivio_codec::parser::{Decoder, DecodeResult, drive_once::drive_once};
//! # use error_stack::Report;
//! # use rivio::memory::io::IoBuffer;
//! # #[derive(Debug, thiserror::Error)]
//! # #[error("e")]
//! # struct E;
//! # struct MyDecoder;
//! # impl Decoder for MyDecoder {
//! #     type Frame = ();
//! #     type Error = E;
//! #     fn decode(&mut self, buf: &mut BufAccumulator) -> Result<DecodeResult<()>, Report<E>> { todo!() }
//! #     fn decode_eof(&mut self, buf: &mut BufAccumulator) -> Result<(), Report<E>> { todo!() }
//! # }
//! # async fn example(socket: &impl rivio::net::socket::SocketMethods, decoder: &mut MyDecoder, acc: &mut BufAccumulator) {
//! use futures_util::FutureExt;
//!
//! let mut frame_fut = std::pin::pin!(drive_once(decoder, acc, || async {
//!     socket.recv(rivio::alloc_io_buffer(4096), rivio::uring::op::RecvFlags::empty()).await
//! }).fuse());
//! let mut timer = std::pin::pin!(rivio::time::Timer::new(std::time::Duration::from_secs(5)));
//!
//! rivio::select_biased! {
//!     frame = frame_fut => { /* handle frame or error */ }
//!     _ = timer => { /* timeout — accumulator retains partial data for next call */ }
//! }
//! # }
//! ```
//!
//! # Cancel safety
//!
//! `drive_once` is cancel-safe. If dropped mid-execution (e.g., by a `select!`),
//! any data already pushed into the accumulator is retained. The next call to
//! `drive_once` (or manual `decoder.decode()`) will pick up where it left off.

use std::future::Future;

use error_stack::Report;
use rivio::memory::io::IoBuffer;

use crate::BufAccumulator;

use super::{DecodeResult, Decoder};

/// Drives a decoder to produce exactly one frame.
///
/// Calls [`Decoder::decode`] in a loop. When the decoder returns
/// [`DecodeResult::NeedData`], invokes `recv_fn` to fetch more bytes and
/// pushes them into the accumulator. Returns as soon as a frame is decoded
/// or an error occurs.
///
/// If `recv_fn` returns an empty buffer (0 bytes), this is treated as EOF
/// and [`Decoder::decode_eof`] is called to flush any final frame.
///
/// # Errors
///
/// Returns `Err` if:
/// - The decoder returns an error (malformed data)
/// - `recv_fn` returns an error (I/O failure)
/// - EOF is reached and `decode_eof` fails
///
/// # See also
///
/// - [`FramedRecv`](super::framed_recv::FramedRecv) for continuous streaming
///   where frames flow as a `Stream`.
pub async fn drive_once<D, F, Fut, E>(
    decoder: &mut D,
    acc: &mut BufAccumulator,
    mut recv_fn: F,
) -> Result<D::Frame, DriveError<D::Error, E>>
where
    D: Decoder,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<IoBuffer, E>>,
{
    loop {
        match decoder.decode(acc) {
            Ok(DecodeResult::Frame(frame)) => return Ok(frame),
            Ok(DecodeResult::NeedData) => {}
            Err(e) => return Err(DriveError::Decode(e)),
        }

        let buf = recv_fn().await.map_err(DriveError::Recv)?;

        if buf.as_ref().is_empty() {
            // EOF — try to flush a final frame from buffered data.
            return decoder.decode_eof(acc).map_err(DriveError::Decode);
        }

        acc.push(buf);
    }
}

/// Error returned by [`drive_once`].
#[derive(Debug)]
pub enum DriveError<D, R> {
    /// The decoder encountered malformed or invalid data.
    Decode(Report<D>),
    /// The recv function returned an I/O or transport error.
    Recv(R),
}
