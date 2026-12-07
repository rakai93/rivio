//! Incoming response body.
//!
//! [`IncomingBody`] provides a unified interface for receiving body data
//! regardless of the underlying protocol (HTTP/1.1 or HTTP/2). Framing is
//! handled transparently: content-length enforcement, chunked decoding,
//! EOF detection, or HTTP/2 DATA frame parsing.

#[cfg(feature = "client")]
mod bound;
#[cfg(feature = "http1")]
mod http1;
#[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
mod http1_multishot;
#[cfg(feature = "http2")]
mod http2;

use std::fmt;
use std::num::NonZeroUsize;
use std::rc::Rc;

#[cfg(all(feature = "client", feature = "http1"))]
use std::rc::Weak;

use bytes::{Buf, BufMut};
use error_stack::{Report, ResultExt};
use futures_util::SinkExt;
use rivio::fs::DioFileSink;
use rivio::memory::io::IoRequirements;
use rivio::memory::io_view::IoBufferView;
use rivio::net::socket::SocketMethods;
use rivio::utils::PowerOfTwo;

#[cfg(feature = "http1")]
use rivio_codec::BufAccumulator;

use crate::body::BodyError;
use crate::headers::OwnedHeaders;

#[cfg(all(feature = "client", feature = "http1"))]
use crate::client::pool::Pool;
#[cfg(feature = "http1")]
use crate::codec::http1::decoder::{BodyDecodeError, Http1BodyDecoder};
#[cfg(feature = "http1")]
use crate::codec::http1::state::Http1ConnState;
#[cfg(feature = "http2")]
use crate::codec::http2::connection::Http2Connection;
#[cfg(feature = "http2")]
use crate::codec::http2::stream_channel::StreamChannel;
#[cfg(all(feature = "client", feature = "http1"))]
use crate::origin::Origin;

#[cfg(feature = "client")]
pub use self::bound::BoundIncomingBody;
#[cfg(feature = "http1")]
pub(crate) use self::http1::BodyFraming;
#[cfg(feature = "http1")]
use self::http1::Http1Body;
#[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
use self::http1_multishot::Http1BodyMultishot;
#[cfg(feature = "http2")]
use self::http2::Http2Body;

/// Response body received from the network.
///
/// Provides [`recv`](Self::recv) to receive body data with automatic framing.
/// The internal representation depends on the protocol used (HTTP/1.1 or HTTP/2),
/// but the public API is identical for both.
///
/// `S: SocketMethods` is required because the inner [`Http2Body<S>`] carries
/// the bound (forced by its `Drop` impl); Rust requires the same bound on
/// every type that holds a `Http2Body<S>` field.
pub struct IncomingBody<S: SocketMethods> {
    inner: IncomingBodyInner<S>,
}

#[allow(clippy::large_enum_variant)]
enum IncomingBodyInner<S: SocketMethods> {
    #[cfg(feature = "http1")]
    Http1(Http1Body<S>),
    #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
    Http1Multishot(Http1BodyMultishot<S>),
    #[cfg(feature = "http2")]
    Http2(Http2Body<S>),
    /// Empty body for testing. Never constructed in production code.
    #[cfg(test)]
    Empty(std::marker::PhantomData<S>),
}

impl<S: SocketMethods> fmt::Debug for IncomingBody<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => f
                .debug_struct("IncomingBody")
                .field("protocol", &"http1")
                .field("remaining", &body.decoder.remaining())
                .field("is_complete", &body.decoder.is_done())
                .finish_non_exhaustive(),
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => f
                .debug_struct("IncomingBody")
                .field("protocol", &"http1-multishot")
                .field("remaining", &body.decoder.remaining())
                .field("is_complete", &body.decoder.is_done())
                .finish_non_exhaustive(),
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(body) => f
                .debug_struct("IncomingBody")
                .field("protocol", &"h2")
                .field("is_complete", &body.done)
                .finish_non_exhaustive(),
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => f
                .debug_struct("IncomingBody")
                .field("protocol", &"test")
                .field("is_complete", &true)
                .finish_non_exhaustive(),
        }
    }
}

impl<S: SocketMethods> IncomingBody<S> {
    /// Creates an HTTP/1.1 incoming body with the given framing mode.
    ///
    /// For `ContentLength` mode, `remaining` is the number of bytes to read.
    /// For `Chunked` and `Eof` modes, `remaining` should be 0.
    ///
    /// When `needs_continue` is `true` (server-side, request had
    /// `Expect: 100-continue`), the body lazily sends a `100 Continue`
    /// response on the first `recv()` call.
    #[cfg(feature = "http1")]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn http1(
        state: Rc<Http1ConnState<S>>,
        framing: BodyFraming,
        remaining: u64,
        max_trailing_header_size: usize,
        needs_continue: bool,
        acc: BufAccumulator,
        #[cfg(feature = "client")] pool: Option<Weak<Pool<S>>>,
        #[cfg(feature = "client")] pool_key: Option<Origin>,
    ) -> Self {
        let decoder = match framing {
            BodyFraming::ContentLength => {
                Http1BodyDecoder::content_length(remaining, max_trailing_header_size)
            }
            BodyFraming::Chunked => Http1BodyDecoder::chunked(max_trailing_header_size),
            #[cfg(feature = "client")]
            BodyFraming::Eof => Http1BodyDecoder::eof(max_trailing_header_size),
            BodyFraming::Done => Http1BodyDecoder::done(),
        };
        Self {
            inner: IncomingBodyInner::Http1(Http1Body {
                state,
                decoder,
                acc,
                trailers: None,
                needs_continue,
                #[cfg(feature = "client")]
                pool,
                #[cfg(feature = "client")]
                pool_key,
            }),
        }
    }

    /// Creates an HTTP/1.1 incoming body backed by the multishot recvmsg stream.
    ///
    /// Same semantics as [`http1`](Self::http1), but reads body data from
    /// `state.poll_stream()` instead of `socket.recv()`.
    #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
    pub(crate) fn http1_multishot(
        state: Rc<Http1ConnState<S>>,
        framing: BodyFraming,
        remaining: u64,
        max_trailing_header_size: usize,
        needs_continue: bool,
        acc: BufAccumulator,
    ) -> Self {
        let decoder = match framing {
            BodyFraming::ContentLength => {
                Http1BodyDecoder::content_length(remaining, max_trailing_header_size)
            }
            BodyFraming::Chunked => Http1BodyDecoder::chunked(max_trailing_header_size),
            #[cfg(feature = "client")]
            BodyFraming::Eof => Http1BodyDecoder::eof(max_trailing_header_size),
            BodyFraming::Done => Http1BodyDecoder::done(),
        };
        Self {
            inner: IncomingBodyInner::Http1Multishot(Http1BodyMultishot {
                state,
                decoder,
                acc,
                trailers: None,
                needs_continue,
            }),
        }
    }

    /// Creates an HTTP/2 incoming body backed by a grant-based
    /// [`StreamChannel`].
    ///
    /// If `done` is true, the body is already complete (`END_STREAM` was on
    /// the HEADERS frame).
    #[cfg(feature = "http2")]
    pub(crate) fn http2(
        conn: Rc<Http2Connection<S>>,
        stream_id: u32,
        channel: Rc<StreamChannel>,
        done: bool,
    ) -> Self {
        Self {
            inner: IncomingBodyInner::Http2(Http2Body::new(conn, stream_id, channel, done)),
        }
    }

    /// Whether the body has been fully consumed.
    pub fn is_complete(&self) -> bool {
        match &self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => body.decoder.is_done(),
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => body.decoder.is_done(),
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(body) => body.done,
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => true,
        }
    }

    /// Known content length, or `None` for chunked/EOF/HTTP/2 bodies.
    pub fn content_length(&self) -> Option<u64> {
        match &self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => body.decoder.content_length_remaining(),
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => body.decoder.content_length_remaining(),
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(_) => None,
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => Some(0),
        }
    }

    /// Bytes remaining before the next framing boundary.
    ///
    /// - `ContentLength`: bytes remaining in the body.
    /// - `Chunked`: bytes remaining in the current chunk (0 if at boundary).
    /// - `Eof` / `Http2`: `None` (unknown).
    /// - Complete: `Some(0)`.
    pub fn remaining(&self) -> Option<u64> {
        match &self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => body.decoder.remaining(),
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => body.decoder.remaining(),
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(body) => {
                if body.done {
                    Some(0)
                } else {
                    None
                }
            }
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => Some(0),
        }
    }

    /// Receives the next chunk of body data.
    ///
    /// `capacity_hint` suggests the allocation size when a buffer must be
    /// explicitly allocated (HTTP/1.1 single-shot mode). In multishot HTTP/1.1
    /// and HTTP/2 modes, buffers come from internal sources and the hint is
    /// ignored. A value of `0` uses an internal default.
    ///
    /// Returns an empty view (`remaining() == 0`) when the body is complete.
    ///
    /// # HTTP/2 scheduling
    ///
    /// On HTTP/2, `recv()` coordinates with the connection driver to read DATA
    /// payloads directly from the socket. While actively reading, the driver is
    /// paused — other streams wait. Process data *between* `recv()` calls to
    /// minimize driver stall time.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Io`] if a socket operation fails, or
    /// [`BodyError::MalformedFraming`] if framing is invalid.
    #[allow(unused_variables)]
    pub async fn recv(&mut self, capacity_hint: usize) -> Result<IoBufferView, Report<BodyError>> {
        match &mut self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => body.recv(capacity_hint).await,
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => body.recv().await,
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(body) => body.recv().await,
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => Ok(IoBufferView::empty()),
        }
    }

    /// Returns trailers received after the body, if any.
    ///
    /// Trailers are trailing headers sent after the body payload. In HTTP/1.1
    /// they appear after the terminal chunk in chunked transfer-encoding. In
    /// HTTP/2 they arrive as a HEADERS frame carrying `END_STREAM`.
    ///
    /// Returns `None` if the body is not yet complete or if no trailers were
    /// sent by the peer.
    pub fn trailers(&self) -> Option<&OwnedHeaders> {
        match &self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => body.trailers.as_ref(),
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => body.trailers(),
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(body) => body.trailers.as_ref(),
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => None,
        }
    }

    /// Returns the HTTP/2 connection and stream ID for push support.
    ///
    /// Returns `None` if:
    /// - The body is HTTP/1.1.
    /// - The server did not enable push (`Http2Config::enable_push`).
    /// - The peer has disabled push (`SETTINGS_ENABLE_PUSH=0`).
    #[cfg(all(feature = "http2", feature = "server"))]
    pub(crate) fn h2_push_context(&self) -> Option<(Rc<Http2Connection<S>>, u32)> {
        match &self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(_) => None,
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(_) => None,
            IncomingBodyInner::Http2(body) => {
                if !body.conn.enable_push() || !body.conn.peer_push_enabled() {
                    return None;
                }
                Some((Rc::clone(&body.conn), body.stream_id))
            }
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => None,
        }
    }

    /// Reads the entire body into a single immutable buffer view.
    ///
    /// If the body fits in a single `recv()` call, the returned view is
    /// zero-copy. Otherwise the chunks are assembled into a contiguous
    /// allocation.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError`] if a socket operation fails or framing is invalid.
    pub async fn full_body(&mut self) -> Result<IoBufferView, Report<BodyError>> {
        const DEFAULT_CAPACITY: usize = 8192;
        const MAX_INITIAL_CAPACITY: usize = 64 * 1024;

        let cap = self.content_length().map_or(DEFAULT_CAPACITY, |len| {
            usize::try_from(len)
                .unwrap_or(MAX_INITIAL_CAPACITY)
                .min(MAX_INITIAL_CAPACITY)
        });

        let first = self.recv(cap).await?;
        if first.is_empty() || self.is_complete() {
            return Ok(first);
        }

        // Multiple chunks needed — collect and assemble.
        let mut total = first.len();
        let mut views = vec![first];
        loop {
            let view = self.recv(cap).await?;
            if view.is_empty() {
                break;
            }
            total += view.len();
            views.push(view);
            if self.is_complete() {
                break;
            }
        }

        if let [_] = views.as_slice() {
            return Ok(views.swap_remove(0));
        }

        // Assemble into a single contiguous buffer (+4 for freeze headroom).
        let mut buf = rivio::alloc_io_buffer(total + 4);
        for v in &views {
            buf.buf_writer().put_slice(v);
        }
        Ok(buf.freeze())
    }

    /// Receives exactly `n` body bytes into a single buffer allocated with the
    /// given [`IoRequirements`].
    ///
    /// Returns a view with exactly `n` bytes, or fewer only when the body
    /// ends before `n` bytes are available. Returns an empty view when the
    /// body is already complete.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError::Io`] if a socket operation fails, or
    /// [`BodyError::MalformedFraming`] if framing is invalid.
    #[allow(unused_variables)]
    pub async fn recv_exact(
        &mut self,
        n: usize,
        io_requirements: IoRequirements,
    ) -> Result<IoBufferView, Report<BodyError>> {
        match &mut self.inner {
            #[cfg(feature = "http1")]
            IncomingBodyInner::Http1(body) => body.recv_exact(n, io_requirements).await,
            #[cfg(all(feature = "http1", feature = "server", kernel_6_1))]
            IncomingBodyInner::Http1Multishot(body) => body.recv_exact(n, io_requirements).await,
            #[cfg(feature = "http2")]
            IncomingBodyInner::Http2(body) => body.recv_exact(n, io_requirements).await,
            #[cfg(test)]
            IncomingBodyInner::Empty(_) => Ok(IoBufferView::empty()),
        }
    }

    /// Receives the entire body and writes it to a DIO file.
    ///
    /// Returns the total number of body bytes written. The file is
    /// truncated to the exact byte count and synced before this method
    /// returns.
    ///
    /// Uses a buffered recv + [`DioFileSink`] path that handles the DIO
    /// alignment requirements automatically. For non-DIO targets (regular
    /// files, pipes, sockets), use [`recv_to_fd`](Self::recv_to_fd) instead.
    ///
    /// On recv error the file should be considered incomplete.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError`] if receiving fails, or [`BodyError::Io`] if a
    /// file write, sync, or truncate operation fails.
    pub async fn recv_to_dio_file(
        &mut self,
        file: rivio::fs::DioFile,
    ) -> Result<u64, Report<BodyError>> {
        self.recv_to_file_buffered(file).await
    }

    /// Receives the entire body and writes it to the given file descriptor.
    ///
    /// When conditions allow (HTTP/1.1 single-shot with Content-Length or
    /// EOF framing), the transfer uses zero-copy splice from the socket
    /// directly to the target via a kernel pipe. Otherwise, a buffered
    /// recv + write loop is used as fallback.
    ///
    /// The target can be a regular file, pipe, socket, or any fd that
    /// accepts writes. For DIO files, use [`recv_to_dio_file`](Self::recv_to_dio_file)
    /// instead — DIO requires block-aligned writes that this method does not provide.
    ///
    /// Returns the total number of body bytes transferred.
    ///
    /// # Errors
    ///
    /// Returns [`BodyError`] if receiving fails, or [`BodyError::Io`] if a
    /// write or splice operation fails.
    pub async fn recv_to_fd<F>(&mut self, fd: &F) -> Result<u64, Report<BodyError>>
    where
        F: rivio::uring::fd::AsFd + rivio::io::AsyncWrite,
    {
        #[cfg(feature = "http1")]
        if let IncomingBodyInner::Http1(body) = &mut self.inner
            && body.can_splice()
        {
            return body.splice_to(fd).await;
        }
        self.recv_to_write(fd).await
    }

    /// Fallback for [`recv_to_fd`](Self::recv_to_fd): receives body in chunks
    /// and writes each to the target fd sequentially.
    async fn recv_to_write<F>(&mut self, fd: &F) -> Result<u64, Report<BodyError>>
    where
        F: rivio::uring::fd::AsFd + rivio::io::AsyncWrite,
    {
        const CHUNK_SIZE: usize = 64 * 1024;
        let mut total = 0u64;
        loop {
            let buf = self.recv(CHUNK_SIZE).await?;
            if buf.is_empty() {
                break;
            }
            let len = buf.remaining() as u64;
            fd.write_all(total, buf)
                .await
                .change_context(BodyError::Io)?;
            total += len;
        }
        Ok(total)
    }

    /// Buffered fallback: receives body in chunks via [`recv_exact`](Self::recv_exact)
    /// and writes each chunk through a [`DioFileSink`].
    async fn recv_to_file_buffered(
        &mut self,
        file: rivio::fs::DioFile,
    ) -> Result<u64, Report<BodyError>> {
        /// Target chunk size for file writes (64 KiB, aligned down to block size).
        const TARGET_CHUNK_SIZE: usize = 64 * 1024;

        let io_reqs = file.io_requirements();
        let block_size = io_reqs
            .minimum_write_size
            // SAFETY: 512 is a power of two.
            .unwrap_or(unsafe { PowerOfTwo::new_unchecked(512) })
            .get();
        let chunk_size = (TARGET_CHUNK_SIZE / block_size) * block_size;

        // SAFETY: 4 is non-zero.
        let write_behinds = unsafe { NonZeroUsize::new_unchecked(4) };
        let mut sink = DioFileSink::new(file, write_behinds);
        let mut total = 0u64;

        loop {
            let buf = self.recv_exact(chunk_size, io_reqs).await?;
            if buf.is_empty() {
                break;
            }
            total += buf.remaining() as u64;
            sink.feed(buf).await.change_context(BodyError::Io)?;
            if self.is_complete() {
                break;
            }
        }

        sink.close().await.change_context(BodyError::Io)?;
        Ok(total)
    }

    /// Creates an empty incoming body for unit testing.
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self {
            inner: IncomingBodyInner::Empty(std::marker::PhantomData),
        }
    }
}

#[cfg(feature = "http1")]
fn convert_decode_error(e: Report<BodyDecodeError>) -> Report<BodyError> {
    match e.current_context() {
        BodyDecodeError::MalformedFraming | BodyDecodeError::TrailersTooLarge => {
            e.change_context(BodyError::MalformedFraming)
        }
    }
}
