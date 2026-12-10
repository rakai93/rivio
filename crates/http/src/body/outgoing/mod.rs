//! Outbound body types for HTTP requests and responses.
//!
//! Defines the [`OutgoingBody`] trait and provides built-in implementations
//! for common use cases: [`Empty`], [`Full`], and [`StreamBody`].
//!
//! The [`BodyWriter`] handles protocol-specific framing. Body types are pure
//! data sources — they call [`BodyWriter::send`] with raw payload data. The
//! writer adds chunked transfer-encoding (HTTP/1.1) or DATA frame headers
//! (HTTP/2) as appropriate.

use std::fmt;
use std::future::Future;

#[cfg(any(feature = "http2", feature = "server"))]
use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::{IntoSendKind, ResumableSendKind, SendFlags};

#[cfg(feature = "http1")]
use rivio::op_chain::ChainableOps;
#[cfg(feature = "http1")]
use rivio::uring::op::SendKind;
#[cfg(all(kernel_6_0, feature = "http1"))]
use rivio::uring::op::SendZcKind;
#[cfg(kernel_6_0)]
use rivio::uring::op::{IntoSendZcKind, ResumableSendZcKind};

use crate::headers::OwnedHeaders;

#[cfg(feature = "http2")]
use crate::codec::http2::connection::Http2Connection;

mod empty;
mod file_send;
mod full;
#[cfg(kernel_6_0)]
mod full_zc;
#[cfg(feature = "http1")]
mod http1;
#[cfg(feature = "http2")]
mod http2;
mod map_err;
mod multipart;
mod stream_body;
mod with_trailers;

mod box_body;

pub use empty::Empty;
pub use file_send::FileSend;
pub use full::Full;
#[cfg(kernel_6_0)]
pub use full_zc::FullZc;
pub use map_err::MapErr;
pub use multipart::{Multipart, MultipartBuilder, Part};
pub use stream_body::StreamBody;
pub use with_trailers::WithTrailers;

pub use box_body::{BoxBody, IntoBodyError};

/// Defines how request/response body content is written to a connection.
///
/// The HTTP engine sends headers first (with [`SendFlags::MORE`] when the body
/// has content), then calls [`write_to`](OutgoingBody::write_to). The body
/// provides raw payload data via [`BodyWriter::send`]; the writer handles
/// protocol-specific framing (chunked TE for HTTP/1.1, DATA frames for HTTP/2).
pub trait OutgoingBody<S: SocketMethods> {
    /// The error type returned by [`write_to`](OutgoingBody::write_to).
    type Error;

    /// Total body size if known in advance.
    ///
    /// Returning `Some(n)` causes the engine to emit a `Content-Length: n` header.
    /// Returning `None` causes chunked transfer encoding (HTTP/1.1) or
    /// unframed DATA frames (HTTP/2).
    fn content_length(&self) -> Option<u64>;

    /// Writes the body content to the connection via the provided writer.
    ///
    /// Body implementations should call [`BodyWriter::send`] with raw payload
    /// data. They must NOT add protocol framing (chunked TE headers, etc.) —
    /// the writer handles that. The engine calls [`BodyWriter::finish`] after
    /// this method returns to flush pending framing (chunked terminator,
    /// HTTP/2 `END_STREAM`). Body types must NOT call `finish` themselves.
    fn write_to(
        self,
        writer: &mut BodyWriter<'_, S>,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Optional HTTP trailer headers sent after a chunked body.
    ///
    /// Trailers are header fields that appear after the final chunk in
    /// chunked transfer-encoding. They carry metadata that is only available
    /// after the body has been fully generated (e.g. checksums, signatures).
    ///
    /// Returns `None` by default (no trailers).
    fn trailers(&self) -> Option<OwnedHeaders> {
        None
    }

    /// Whether the body writes via [`BodyWriter::send`] (buffer copy).
    ///
    /// Returns `true` (default) for bodies that send data through
    /// `writer.send()`. Returns `false` for bodies that use zero-copy
    /// mechanisms like `writer.sendfile()` or `writer.send_zc()`.
    ///
    /// Used by the inline body optimization to determine if the body bytes
    /// can be appended directly into the header buffer.
    #[inline]
    fn is_inline_safe(&self) -> bool {
        true
    }

    /// Maps this body's error type using the provided closure.
    fn map_err<E, F: FnOnce(Self::Error) -> E>(self, f: F) -> MapErr<Self, F>
    where
        Self: Sized,
    {
        MapErr::new(self, f)
    }

    /// Attaches trailing headers to this body.
    ///
    /// Trailers are sent after the body completes — in chunked TE for
    /// HTTP/1.1 or a HEADERS frame with `END_STREAM` for HTTP/2.
    ///
    /// If this body already provides trailers, the given `trailers` are
    /// merged on top (taking precedence on header-name conflict).
    fn with_trailers(self, trailers: OwnedHeaders) -> WithTrailers<Self>
    where
        Self: Sized,
    {
        WithTrailers::new(self, trailers)
    }
}

/// How the [`BodyWriter`] frames outgoing data.
///
/// Each variant holds a reference to the underlying transport. HTTP/1.1
/// borrows the socket directly; HTTP/2 borrows the shared multiplexer,
/// acquiring the write lock per-frame to allow interleaved sends from multiple
/// streams.
pub(crate) enum BodyWriterMode<'conn, S: SocketMethods> {
    /// HTTP/1.1: borrows the socket directly. `chunked` controls whether
    /// chunked transfer-encoding framing is applied.
    #[cfg(feature = "http1")]
    Http1(http1::Http1Mode<'conn, S>),
    /// Appends body bytes directly into the header `IoBuffer` for single-send
    /// optimization. Only used when Content-Length is known and the body fits
    /// within the buffer's remaining capacity.
    #[cfg(all(feature = "http1", feature = "server"))]
    Http1Inline(&'conn mut IoBuffer),
    /// HTTP/2: borrows the multiplexer. The write lock is acquired per-frame,
    /// allowing other streams to interleave their DATA frames.
    #[cfg(feature = "http2")]
    Http2(http2::Http2Mode<'conn, S>),
}

/// Connection writer provided to [`OutgoingBody::write_to`].
///
/// Handles protocol-specific framing of body data. Body implementations call
/// [`send`](BodyWriter::send) with raw payload — the writer adds framing as
/// needed based on its mode.
pub struct BodyWriter<'conn, S: SocketMethods> {
    mode: BodyWriterMode<'conn, S>,
    /// Whether at least one chunk has been sent (for chunked mode continuation framing).
    has_sent: bool,
    /// When true, the next H2 DATA frame will carry `END_STREAM`, and `finish()`
    /// becomes a no-op. Set by the caller before the final `send()`.
    #[cfg(feature = "http2")]
    pub(crate) end_stream: bool,
}

impl<S: SocketMethods> fmt::Debug for BodyWriter<'_, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BodyWriter").finish_non_exhaustive()
    }
}

#[allow(clippy::needless_lifetimes, clippy::elidable_lifetime_names)] // 'conn explicitly required by BodyWriter::http2
impl<'conn, S: SocketMethods> BodyWriter<'conn, S> {
    /// Creates an HTTP/1.1 body writer.
    ///
    /// When `chunked` is false, data is sent directly (Content-Length mode).
    /// When `chunked` is true, each send is wrapped in chunked TE framing.
    #[cfg(feature = "http1")]
    pub(crate) fn http1(socket: &'conn S, chunked: bool) -> Self {
        Self {
            mode: BodyWriterMode::Http1(http1::Http1Mode { socket, chunked }),
            has_sent: false,
            #[cfg(feature = "http2")]
            end_stream: false,
        }
    }

    /// Creates a body writer that appends bytes directly into the header buffer.
    ///
    /// Used when the body has a known Content-Length that fits within the
    /// buffer's remaining capacity, allowing headers and body to be sent in a
    /// single `io_uring` SEND submission.
    #[cfg(all(feature = "http1", feature = "server"))]
    pub(crate) fn http1_inline(buffer: &'conn mut IoBuffer) -> Self {
        Self {
            mode: BodyWriterMode::Http1Inline(buffer),
            has_sent: false,
            #[cfg(feature = "http2")]
            end_stream: false,
        }
    }

    /// Creates a body writer that wraps data in HTTP/2 DATA frames.
    ///
    /// Payloads exceeding `max_frame_size` are automatically split into
    /// multiple DATA frames. The write lock is acquired per-frame to ensure
    /// atomic sends while allowing interleaving between streams at frame
    /// boundaries.
    #[cfg(feature = "http2")]
    pub(crate) fn http2(
        conn: &'conn Http2Connection<S>,
        stream_id: u32,
        max_frame_size: u32,
        pending_headers: Option<IoBuffer>,
    ) -> Self {
        Self {
            mode: BodyWriterMode::Http2(http2::Http2Mode {
                conn,
                stream_id,
                max_frame_size,
                pending_headers,
            }),
            has_sent: false,
            end_stream: false,
        }
    }

    /// Sends a chunk of body data over the connection.
    ///
    /// In HTTP/1.1 Content-Length mode, data is sent directly with the
    /// provided `flags`. In HTTP/1.1 chunked mode, the writer prepends
    /// `<hex-size>\r\n` and **always adds [`SendFlags::MORE`]** to the data
    /// send — the terminal chunk sent by [`finish`](Self::finish) is what
    /// flushes the TCP segment. In HTTP/2 mode, data is wrapped in a DATA
    /// frame header before sending.
    ///
    /// The [`IntoSendKind`] implementation on `kind` determines the kernel
    /// operation: `IoBuffer` uses registered memory send, other types use
    /// plain send.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying socket send operation fails.
    #[allow(
        unreachable_code,
        unused_variables,
        clippy::unused_async,
        clippy::inline_always
    )]
    // match arms are cfg-gated by protocol features; profiled hot path: called for every HTTP response body chunk
    #[inline(always)]
    pub async fn send<K>(&mut self, kind: K, flags: SendFlags) -> rivio::Result<()>
    where
        K: IntoSendKind + 'static,
        K::Kind: ResumableSendKind,
    {
        let kind = kind.into_send_kind();
        match &mut self.mode {
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode {
                socket,
                chunked: false,
            }) => {
                socket.send_all(kind, flags).await?;
            }
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode {
                socket,
                chunked: true,
            }) => {
                let size = kind.remaining();
                if size == 0 {
                    return Ok(());
                }
                let header = if self.has_sent {
                    http1::chunk_header_continuation(size)
                } else {
                    http1::chunk_header_first(size)
                };
                self.has_sent = true;
                // Link both sends so the kernel executes them sequentially
                // without an extra submit roundtrip.
                // Always MORE: the terminal chunk from finish() flushes the segment.
                socket
                    .send(header, SendFlags::MORE)
                    .chain(socket.send(kind, flags | SendFlags::MORE))
                    .await?;
            }
            #[cfg(all(feature = "http1", feature = "server"))]
            BodyWriterMode::Http1Inline(buf) => {
                let mut kind = kind;
                kind.try_copy_buf(*buf);
            }
            #[cfg(feature = "http2")]
            BodyWriterMode::Http2(h2) => {
                h2.send_data(kind, flags, self.end_stream).await?;
                self.has_sent = true;
            }
        }
        Ok(())
    }

    /// Signals that body writing is complete, optionally sending trailers.
    ///
    /// In chunked mode, sends the terminal chunk (`0\r\n`) followed by
    /// optional trailer headers and the final `\r\n`. In HTTP/2 mode, sends
    /// an empty DATA frame with `END_STREAM`. In Content-Length mode, this
    /// is a no-op.
    ///
    /// # Errors
    ///
    /// Returns an error if the socket send fails.
    #[allow(
        unreachable_code,
        unused_variables,
        clippy::unused_async,
        clippy::inline_always
    )]
    // match arms are cfg-gated by protocol features; profiled hot path: called for every HTTP response completion
    #[inline(always)]
    pub async fn finish(&mut self, trailers: Option<&OwnedHeaders>) -> rivio::Result<()> {
        match &mut self.mode {
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode { chunked: false, .. }) => Ok(()),
            #[cfg(all(feature = "http1", feature = "server"))]
            BodyWriterMode::Http1Inline(_) => Ok(()),
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode {
                socket,
                chunked: true,
            }) => {
                // Box the finish_chunked future to keep it off the state machine —
                // it's the largest variant but only used for chunked HTTP/1 responses.
                Box::pin(http1::finish_chunked(*socket, self.has_sent, trailers)).await
            }
            #[cfg(feature = "http2")]
            BodyWriterMode::Http2(h2) => {
                if !self.end_stream {
                    // Box the send_end_stream future to keep it off the per-stream
                    // task state machine. For Full bodies END_STREAM is already set
                    // on the DATA frame, so this branch is cold — the Box allocation
                    // only happens for streaming/trailer bodies.
                    Box::pin(h2.send_end_stream(trailers)).await?;
                }
                Ok(())
            }
        }
    }

    /// Zero-copy file transfer via splice.
    ///
    /// Transfers data directly from page cache to socket via
    /// `splice(file → pipe → socket)`. When kTLS is active on the
    /// connection, the kernel encrypts transparently during splice.
    ///
    /// This bypasses chunked framing — only use for bodies with a known
    /// content length.
    ///
    /// # Errors
    ///
    /// Returns an error if pipe creation fails or if any splice operation
    /// fails (e.g. broken pipe, connection reset).
    #[allow(clippy::unused_async, unreachable_code, unused_variables)] // match arms are cfg-gated by protocol features
    pub async fn sendfile(
        &mut self,
        src: &impl rivio::fs::IoDescriptor,
        offset: u64,
        len: u64,
    ) -> rivio::Result<u64> {
        match &mut self.mode {
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode { socket, .. }) => {
                http1::sendfile(*socket, src, offset, len).await
            }
            #[cfg(all(feature = "http1", feature = "server"))]
            BodyWriterMode::Http1Inline(_) => unreachable!("sendfile not supported in inline mode"),
            #[cfg(feature = "http2")]
            BodyWriterMode::Http2(h2) => h2.sendfile(src, offset, len).await,
        }
    }

    /// Sends body data using zero-copy (kernel page pinning).
    ///
    /// Like [`send`](Self::send), this handles protocol framing automatically
    /// (chunked transfer encoding for HTTP/1.1, DATA frame splitting for HTTP/2),
    /// but uses `IORING_OP_SEND_ZC` to avoid copying buffer contents into kernel
    /// space.
    ///
    /// Requires kernel 6.0+.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying socket send operation fails.
    #[cfg(kernel_6_0)]
    #[allow(unreachable_code, unused_variables, clippy::unused_async)] // match arms are cfg-gated by protocol features
    pub async fn send_zc<K>(&mut self, kind: K, flags: SendFlags) -> rivio::Result<()>
    where
        K: IntoSendZcKind + 'static,
        K::Kind: ResumableSendZcKind,
    {
        let kind = kind.into_send_zc_kind();
        match &mut self.mode {
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode {
                socket,
                chunked: false,
            }) => {
                socket.send_zc_all(kind, flags).await?;
                self.has_sent = true;
            }
            #[cfg(feature = "http1")]
            BodyWriterMode::Http1(http1::Http1Mode {
                socket,
                chunked: true,
            }) => {
                let size = SendZcKind::remaining(&kind);
                if size == 0 {
                    return Ok(());
                }
                let header = if self.has_sent {
                    http1::chunk_header_continuation(size)
                } else {
                    http1::chunk_header_first(size)
                };
                self.has_sent = true;
                socket.send(header, SendFlags::MORE).await?;
                socket.send_zc_all(kind, flags | SendFlags::MORE).await?;
            }
            #[cfg(all(feature = "http1", feature = "server"))]
            BodyWriterMode::Http1Inline(_) => {
                unreachable!("send_zc not supported in inline mode")
            }
            #[cfg(feature = "http2")]
            BodyWriterMode::Http2(h2) => {
                h2.send_data_zc(kind, flags).await?;
                self.has_sent = true;
            }
        }
        Ok(())
    }
}
