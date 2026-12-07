use std::rc::Rc;

use bytes::{Buf, BufMut};
use error_stack::{Report, ResultExt};
use rivio::io::AsyncWrite;
use rivio::memory::io::IoRequirements;
use rivio::memory::io_view::IoBufferView;
use rivio::net::socket::SocketMethods;
use rivio::pipe::pipe;
use rivio::uring::op::{RecvFlags, SendFlags, SpliceFlags};
use rivio::zerocopy::{splice, splice_all};
use rivio_codec::BufAccumulator;
use rivio_codec::parser::{DecodeResult, Decoder};

use crate::body::BodyError;
use crate::codec::http1::decoder::{Http1BodyDecoder, Http1BodyFrame, RecvReadiness};
use crate::codec::http1::state::Http1ConnState;
use crate::headers::OwnedHeaders;

/// The `100 Continue` interim response sent by servers before reading the
/// request body when the client advertised `Expect: 100-continue`.
const CONTINUE_RESPONSE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

/// HTTP/1.1 body framing mode.
#[derive(Clone, Copy)]
pub(crate) enum BodyFraming {
    ContentLength,
    Chunked,
    #[cfg(feature = "client")]
    Eof,
    Done,
}

/// HTTP/1.1 body: holds a shared [`Http1ConnState`] via `Rc`. The state's
/// health flag is updated from this body's `Drop` and recv paths so that the
/// owning `Connection` can refuse to reuse the socket.
pub(super) struct Http1Body<S: SocketMethods> {
    pub(super) state: Rc<Http1ConnState<S>>,
    pub(super) decoder: Http1BodyDecoder,
    pub(super) acc: BufAccumulator,
    pub(super) trailers: Option<OwnedHeaders>,
    /// When `true`, the server must send a `100 Continue` response before
    /// reading the body. Set when the request contained `Expect: 100-continue`.
    /// Cleared on first `recv()` call after sending the interim response.
    pub(super) needs_continue: bool,
    #[cfg(feature = "client")]
    pub(super) pool: Option<std::rc::Weak<crate::client::pool::Pool<S>>>,
    #[cfg(feature = "client")]
    pub(super) pool_key: Option<crate::origin::Origin>,
}

impl<S: SocketMethods> Drop for Http1Body<S> {
    fn drop(&mut self) {
        // Body dropped before framing completed → poison so the next request on
        // this connection (if any handle is still around) refuses to reuse the
        // socket. Without this, leftover response bytes would corrupt the next
        // request's response parse.
        if !self.decoder.is_done() {
            self.state.poison();
            #[allow(clippy::needless_return)] // needed when `client` feature adds code below
            return;
        }

        // Body fully consumed: defer to the shared checkin helper. The body
        // only carries `pool` / `pool_key` when the connection was `Healthy`
        // at construction time (see `client::http1::send_request`), and the
        // success path that reaches `is_done()` cannot poison —
        // together with the helper's internal health check this guarantees
        // we never leak a non-`Healthy` state into the pool.
        #[cfg(feature = "client")]
        crate::client::pool::try_checkin_h1(&self.state, self.pool.take(), self.pool_key.take());
    }
}

impl<S: SocketMethods> Http1Body<S> {
    pub(super) async fn recv(
        &mut self,
        capacity_hint: usize,
    ) -> Result<IoBufferView, Report<BodyError>> {
        if self.needs_continue {
            self.needs_continue = false;
            self.state
                .socket()
                .send(CONTINUE_RESPONSE, SendFlags::empty())
                .await
                .change_context(BodyError::Io)?;
        }

        if self.decoder.is_done() {
            return Ok(IoBufferView::empty());
        }

        // Fast path for content-length with empty accumulator: recv directly
        // into a fresh buffer, freeze, and return the view.
        if let Some(remaining) = self.decoder.content_length_remaining()
            && self.acc.is_empty()
            && remaining > 0
        {
            #[allow(clippy::cast_possible_truncation)]
            let cap = (remaining as usize).min(capacity_hint.max(4096)); // content-length ≤ usize in practice
            // +4 for in-band refcount headroom used by freeze().
            let mut buf = rivio::alloc_io_buffer(cap + 4);
            buf.set_capacity(cap);
            let buf = self
                .state
                .socket()
                .recv(buf, RecvFlags::empty())
                .await
                .change_context(BodyError::Io)?;
            if buf.remaining() == 0 {
                self.state.poison();
                return Err(Report::new(BodyError::UnexpectedEof));
            }
            // Advance the decoder's remaining counter.
            let received = buf.remaining() as u64;
            self.decoder.advance_content_length(received);
            return Ok(buf.freeze());
        }

        loop {
            match self.decoder.decode(&mut self.acc) {
                Ok(DecodeResult::Frame(Http1BodyFrame::Data(view))) => {
                    return Ok(view);
                }
                Ok(DecodeResult::Frame(Http1BodyFrame::Trailers(t))) => {
                    self.trailers = Some(t);
                    // Continue decoding — Done frame follows.
                }
                Ok(DecodeResult::Frame(Http1BodyFrame::Done)) => {
                    return Ok(IoBufferView::empty());
                }
                Ok(DecodeResult::NeedData) => {
                    // Cap the recv buffer for content-length bodies to avoid
                    // reading bytes that belong to the next request on the
                    // keep-alive connection.
                    let alloc_size = capacity_hint.max(4096);
                    let mut recv_buf = rivio::alloc_io_buffer(alloc_size);
                    if let Some(remaining) = self.decoder.content_length_remaining() {
                        #[allow(clippy::cast_possible_truncation)]
                        let limit = remaining as usize; // capped by recv_buf capacity below
                        if limit < recv_buf.capacity() {
                            recv_buf.set_capacity(limit);
                        }
                    }
                    let recv_buf = self
                        .state
                        .socket()
                        .recv(recv_buf, RecvFlags::empty())
                        .await
                        .change_context(BodyError::Io)?;
                    if recv_buf.remaining() == 0 {
                        // EOF from socket. For EOF-framed bodies this is the
                        // expected termination signal; for others it's an error.
                        match self.decoder.decode_eof(&mut self.acc) {
                            Ok(Http1BodyFrame::Data(view)) => {
                                return Ok(view);
                            }
                            Ok(Http1BodyFrame::Done) => {
                                return Ok(IoBufferView::empty());
                            }
                            Ok(Http1BodyFrame::Trailers(_)) => {
                                // Trailers cannot come from decode_eof.
                                self.state.poison();
                                return Err(Report::new(BodyError::UnexpectedEof));
                            }
                            Err(e) => {
                                self.state.poison();
                                return Err(e.change_context(BodyError::UnexpectedEof));
                            }
                        }
                    }
                    self.acc.push(recv_buf);
                }
                Err(e) => {
                    self.state.poison();
                    return Err(super::convert_decode_error(e));
                }
            }
        }
    }

    pub(super) async fn recv_exact(
        &mut self,
        n: usize,
        io_requirements: IoRequirements,
    ) -> Result<IoBufferView, Report<BodyError>> {
        if self.needs_continue {
            self.needs_continue = false;
            self.state
                .socket()
                .send(CONTINUE_RESPONSE, SendFlags::empty())
                .await
                .change_context(BodyError::Io)?;
        }

        if self.decoder.is_done() {
            return Ok(IoBufferView::empty());
        }

        // Cap to remaining content-length (for CL mode).
        #[allow(clippy::cast_possible_truncation)]
        let fillable = match self.decoder.content_length_remaining() {
            Some(remaining) => n.min(remaining as usize), // capped by .min(n) to usize range
            None => n,
        };
        if fillable == 0 {
            return Ok(IoBufferView::empty());
        }

        // Allocate aligned buffer (+4 for in-band refcount used by freeze).
        let mut buf = rivio::alloc_io_buffer_with_requirements(fillable + 4, io_requirements);
        buf.set_capacity(fillable);

        // Phase 1: drain accumulator through decoder into our buffer.
        self.drain_acc(&mut buf)?;

        if buf.remaining_mut() == 0 || self.decoder.is_done() {
            return Ok(buf.freeze());
        }

        // Phase 2: recv directly into the buffer from the socket.
        // All single-shot modes can recv directly once the accumulator is empty.
        let buf = self.recv_direct(buf).await?;

        Ok(buf.freeze())
    }

    /// Drains the accumulator through the decoder, copying data into `buf`.
    /// Returns when `buf` is full, direct recv becomes possible, or body ends.
    fn drain_acc(
        &mut self,
        buf: &mut rivio::memory::io::IoBuffer,
    ) -> Result<(), Report<BodyError>> {
        while buf.remaining_mut() > 0 {
            match self.decoder.recv_readiness(self.acc.is_empty()) {
                RecvReadiness::Done | RecvReadiness::Direct { .. } => break,
                RecvReadiness::DrainAccumulator { bytes } => {
                    #[allow(clippy::cast_possible_truncation)]
                    let take = (bytes as usize) // clamped by .min() to usize range
                        .min(self.acc.remaining())
                        .min(buf.remaining_mut());
                    for slice in self.acc.peek_exact(take) {
                        buf.put_slice(slice);
                    }
                    self.acc.advance(take);
                    self.decoder.advance_data(take as u64);
                }
                RecvReadiness::NeedDecode => match self.decoder.decode(&mut self.acc) {
                    Ok(DecodeResult::Frame(Http1BodyFrame::Data(view))) => {
                        let take = view.remaining().min(buf.remaining_mut());
                        buf.put_slice(&view.chunk()[..take]);
                        if take < view.remaining() {
                            self.acc.prepend_view(view.slice(take..));
                        }
                    }
                    Ok(DecodeResult::Frame(Http1BodyFrame::Trailers(t))) => {
                        self.trailers = Some(t);
                    }
                    Ok(DecodeResult::Frame(Http1BodyFrame::Done) | DecodeResult::NeedData) => {
                        break;
                    }
                    Err(e) => {
                        self.state.poison();
                        return Err(super::convert_decode_error(e));
                    }
                },
            }
        }
        Ok(())
    }

    /// Receives bytes directly from the socket into `buf` until full or body ends.
    async fn recv_direct(
        &mut self,
        mut buf: rivio::memory::io::IoBuffer,
    ) -> Result<rivio::memory::io::IoBuffer, Report<BodyError>> {
        while buf.remaining_mut() > 0 {
            match self.decoder.recv_readiness(self.acc.is_empty()) {
                RecvReadiness::Done => break,

                RecvReadiness::Direct { bytes } => {
                    #[allow(clippy::cast_possible_truncation)]
                    let direct_bytes = (bytes as usize).min(buf.remaining_mut()); // clamped to usize

                    let filled_before = buf.remaining();
                    let original_capacity = buf.capacity();
                    buf.set_capacity(filled_before + direct_bytes);

                    buf = self
                        .state
                        .socket()
                        .recv(buf, RecvFlags::WAIT_ALL)
                        .await
                        .change_context(BodyError::Io)?;

                    let received = buf.remaining() - filled_before;
                    buf.set_capacity(original_capacity);

                    if received == 0 {
                        #[cfg(feature = "client")]
                        if self.decoder.is_eof_framed() {
                            self.decoder.mark_eof();
                            break;
                        }
                        self.state.poison();
                        return Err(Report::new(BodyError::UnexpectedEof));
                    }

                    self.decoder.advance_data(received as u64);
                }

                RecvReadiness::DrainAccumulator { .. } | RecvReadiness::NeedDecode => {
                    let small_buf = rivio::alloc_io_buffer(256);
                    let small_buf = self
                        .state
                        .socket()
                        .recv(small_buf, RecvFlags::empty())
                        .await
                        .change_context(BodyError::Io)?;
                    if small_buf.remaining() == 0 {
                        self.state.poison();
                        return Err(Report::new(BodyError::UnexpectedEof));
                    }
                    self.acc.push(small_buf);
                    self.drain_acc(&mut buf)?;
                }
            }
        }
        Ok(buf)
    }

    /// Whether the body can be received via zero-copy splice.
    ///
    /// True for Content-Length and EOF framing (not Chunked, not Done).
    pub(super) fn can_splice(&self) -> bool {
        if self.decoder.is_done() {
            return false;
        }
        if self.decoder.content_length_remaining().is_some() {
            return true;
        }
        #[cfg(feature = "client")]
        if self.decoder.is_eof_framed() {
            return true;
        }
        false
    }

    /// Splices the body directly to a target fd via a kernel pipe.
    ///
    /// Performs zero-copy transfer: socket → pipe → fd. The caller is
    /// responsible for any post-transfer operations (fsync, close, etc.)
    /// on the target fd.
    ///
    /// Returns the total number of body bytes transferred.
    pub(super) async fn splice_to(
        &mut self,
        fd: &impl rivio::uring::fd::AsFd,
    ) -> Result<u64, Report<BodyError>> {
        const PIPE_CAPACITY: u32 = 64 * 1024;

        if self.needs_continue {
            self.needs_continue = false;
            self.state
                .socket()
                .send(CONTINUE_RESPONSE, SendFlags::empty())
                .await
                .change_context(BodyError::Io)?;
        }

        let (pipe_read, pipe_write) = pipe().change_context(BodyError::Io)?;
        let mut total = 0u64;

        // Drain any accumulator leftovers into the pipe, then splice pipe→fd.
        while let Some(view) = self.acc.drain_front() {
            let view_len = view.remaining();
            if view_len == 0 {
                continue;
            }
            pipe_write
                .write(0, view)
                .await
                .change_context(BodyError::Io)?;
            #[allow(clippy::cast_possible_truncation)]
            let view_u32 = view_len as u32; // individual acc views ≤ recv buffer size (≤ 64 KiB)
            #[allow(clippy::cast_possible_wrap)]
            // total < i64::MAX for any realistic file transfer
            splice_all(
                &pipe_read,
                -1,
                fd,
                total as i64,
                view_u32,
                SpliceFlags::default(),
            )
            .await
            .change_context(BodyError::Io)?;
            self.decoder.advance_data(view_len as u64);
            total += view_len as u64;
        }

        // Main splice loop: socket → pipe → fd
        loop {
            if self.decoder.is_done() {
                break;
            }
            let remaining = self.decoder.content_length_remaining().unwrap_or(u64::MAX);
            #[allow(clippy::cast_possible_truncation)]
            let to_splice = (u64::from(PIPE_CAPACITY).min(remaining)) as u32; // min ≤ PIPE_CAPACITY (64 KiB)

            if to_splice == 0 {
                break;
            }

            // Use individual splice() calls for socket→pipe instead of splice_all.
            // io_uring splice from a socket can transiently return 0 when the
            // receive buffer is momentarily empty (data still in-flight on the
            // wire). splice_all would interpret that as EOF. Instead, we retry
            // when we know more data must arrive (Content-Length not yet satisfied).
            let mut chunk_transferred = 0u32;
            while chunk_transferred < to_splice {
                let n = splice(
                    self.state.socket(),
                    -1,
                    &pipe_write,
                    -1,
                    to_splice - chunk_transferred,
                    SpliceFlags::default(),
                )
                .await
                .change_context(BodyError::Io)?;

                if n == 0 {
                    if self.decoder.content_length_remaining().is_some() {
                        // Content-Length body: more data is guaranteed by the
                        // protocol. Resubmit the splice to re-arm the socket
                        // poll inside io_uring.
                        continue;
                    }
                    // EOF-framed or unknown-length body: 0 means true EOF.
                    break;
                }
                chunk_transferred += n;
            }

            if chunk_transferred == 0 {
                // True socket EOF with no bytes transferred this iteration.
                #[cfg(feature = "client")]
                if self.decoder.is_eof_framed() {
                    self.decoder.mark_eof();
                    return Ok(total);
                }
                self.state.poison();
                return Err(Report::new(BodyError::UnexpectedEof));
            }

            self.decoder.advance_data(u64::from(chunk_transferred));

            // Drain pipe → target fd.
            #[allow(clippy::cast_possible_wrap)]
            // total < i64::MAX for any realistic file transfer
            splice_all(
                &pipe_read,
                -1,
                fd,
                total as i64,
                chunk_transferred,
                SpliceFlags::default(),
            )
            .await
            .change_context(BodyError::Io)?;

            total += u64::from(chunk_transferred);
        }

        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;
    use crate::body::incoming::IncomingBody;
    use crate::codec::http1::state::Http1Health;
    use crate::tests::utils::TestSocket;

    fn state(socket: TestSocket) -> Rc<Http1ConnState<TestSocket>> {
        Rc::new(Http1ConnState::new(socket))
    }

    #[rivio::test(test = test_log::test)]
    async fn test_content_length_recv_returns_data() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hello");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"hello");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_content_length_caps_at_remaining() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"helloworld");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.remaining(), 5);
        assert_eq!(buf.as_ref(), b"hello");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_content_length_multiple_recvs() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hel");
        socket.socket().enqueue_recv(b"lo");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"hel");
        assert!(!body.is_complete());

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"lo");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunked_single_chunk() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"5\r\nhello\r\n0\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"hello");
        assert!(!body.is_complete());

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.remaining(), 0);
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunked_multiple_chunks() {
        let socket = state(TestSocket::new());
        socket
            .socket()
            .enqueue_recv(b"3\r\nfoo\r\n4\r\nbar!\r\n0\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"foo");
        assert!(!body.is_complete());

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"bar!");
        assert!(!body.is_complete());

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.remaining(), 0);
        assert!(body.is_complete());
    }

    #[cfg(feature = "client")]
    #[rivio::test(test = test_log::test)]
    async fn test_eof_returns_data_until_close() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"some data");
        socket.socket().enqueue_recv(b"");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Eof,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"some data");
        assert!(!body.is_complete());

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.remaining(), 0);
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunked_with_trailers() {
        let socket = state(TestSocket::new());
        socket
            .socket()
            .enqueue_recv(b"5\r\nhello\r\n0\r\nTrailer: value\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"hello");
        assert!(!body.is_complete());

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.remaining(), 0);
        assert!(body.is_complete());

        // Verify trailers are accessible after body is complete.
        let trailers = body.trailers().expect("trailers should be present");
        assert_eq!(trailers.get("trailer"), Some(b"value".as_slice()));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunked_with_multiple_trailers() {
        let socket = state(TestSocket::new());
        socket
            .socket()
            .enqueue_recv(b"3\r\nfoo\r\n0\r\nX-Checksum: abc123\r\nX-Signature: def456\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"foo");

        let _buf = body.recv(64).await.unwrap();
        assert!(
            body.is_complete(),
            "body should be complete after terminal chunk"
        );

        let trailers = body.trailers().expect("trailers should be present");
        assert_eq!(trailers.get("x-checksum"), Some(b"abc123".as_slice()));
        assert_eq!(trailers.get("x-signature"), Some(b"def456".as_slice()));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_chunked_without_trailers_returns_none() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"5\r\nhello\r\n0\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let _buf = body.recv(64).await.unwrap();
        let _buf = body.recv(64).await.unwrap();
        assert!(
            body.is_complete(),
            "body should be complete after terminal chunk"
        );
        assert!(
            body.trailers().is_none(),
            "no trailers expected in this response"
        );
    }

    #[rivio::test(test = test_log::test)]
    async fn test_rc_state_shared_ownership() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hello");
        let body = IncomingBody::http1(
            socket.clone(),
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );
        // Body and our local state both hold references.
        assert_eq!(Rc::strong_count(&socket), 2);
        drop(body);
        assert_eq!(Rc::strong_count(&socket), 1);
    }

    /// A body dropped before completion poisons the shared state so the
    /// `Connection` handle that still holds an `Rc<Http1ConnState>` refuses to
    /// reuse the socket on the next request.
    #[rivio::test(test = test_log::test)]
    async fn test_drop_before_completion_poisons_state() {
        let shared = state(TestSocket::new());
        shared.socket().enqueue_recv(b"he"); // only 2 bytes of an expected 5-byte body
        let mut body = IncomingBody::http1(
            shared.clone(),
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"he");
        assert!(!body.is_complete());

        drop(body);
        assert_eq!(shared.health(), Http1Health::Poisoned);
    }

    /// A `Content-Length` body whose recv returns 0 bytes (peer FIN before
    /// `remaining` reaches zero) reports `UnexpectedEof` instead of looping
    /// forever, and poisons the connection.
    #[rivio::test(test = test_log::test)]
    async fn test_content_length_unexpected_eof() {
        let shared = state(TestSocket::new());
        shared.socket().enqueue_recv(b""); // immediate FIN
        let mut body = IncomingBody::http1(
            shared.clone(),
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let err = body.recv(64).await.unwrap_err();
        assert!(matches!(err.current_context(), BodyError::UnexpectedEof));
        assert_eq!(shared.health(), Http1Health::Poisoned);
    }

    /// Same for chunked bodies during the chunk-header peek.
    #[rivio::test(test = test_log::test)]
    async fn test_chunked_unexpected_eof_at_chunk_header() {
        let shared = state(TestSocket::new());
        shared.socket().enqueue_recv(b""); // FIN before any chunk header
        let mut body = IncomingBody::http1(
            shared.clone(),
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let err = body.recv(64).await.unwrap_err();
        assert!(matches!(err.current_context(), BodyError::UnexpectedEof));
        assert_eq!(shared.health(), Http1Health::Poisoned);
    }

    /// FIN inside the chunk payload while reading capped data.
    #[rivio::test(test = test_log::test)]
    async fn test_chunked_unexpected_eof_inside_chunk_payload() {
        let shared = state(TestSocket::new());
        // Chunk header announces 5 bytes, then peer FINs with no payload.
        shared.socket().enqueue_recv(b"5\r\n");
        shared.socket().enqueue_recv(b"");
        let mut body = IncomingBody::http1(
            shared.clone(),
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let err = body.recv(64).await.unwrap_err();
        assert!(matches!(err.current_context(), BodyError::UnexpectedEof));
        assert_eq!(shared.health(), Http1Health::Poisoned);
    }

    /// Server body with `needs_continue = true` sends `100 Continue` on the
    /// first `recv()` call.
    #[rivio::test(test = test_log::test)]
    async fn test_needs_continue_sends_100_on_first_recv() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hello");
        let mut body = IncomingBody::http1(
            socket.clone(),
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            true,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body.recv(64).await.unwrap();
        assert_eq!(buf.as_ref(), b"hello");

        // Verify 100 Continue was sent before reading the body.
        let sent = socket.socket().sent_bytes();
        assert_eq!(
            sent.as_slice(),
            b"HTTP/1.1 100 Continue\r\n\r\n",
            "expected 100 Continue to be sent"
        );
    }

    /// Server body with `needs_continue = true` only sends 100 once, not on
    /// subsequent `recv()` calls.
    #[rivio::test(test = test_log::test)]
    async fn test_needs_continue_only_sent_once() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hel");
        socket.socket().enqueue_recv(b"lo");
        let mut body = IncomingBody::http1(
            socket.clone(),
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            true,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let _ = body.recv(64).await.unwrap();
        let _ = body.recv(64).await.unwrap();

        // Sent bytes should contain exactly one 100 Continue.
        let sent = socket.socket().sent_bytes();
        assert_eq!(sent.as_slice(), b"HTTP/1.1 100 Continue\r\n\r\n");
    }

    /// Server body with `needs_continue = false` does not send anything.
    #[rivio::test(test = test_log::test)]
    async fn test_no_needs_continue_sends_nothing() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hello");
        let mut body = IncomingBody::http1(
            socket.clone(),
            BodyFraming::ContentLength,
            5,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let _ = body.recv(64).await.unwrap();

        let sent = socket.socket().sent_bytes();
        assert!(
            sent.is_empty(),
            "nothing should be sent without needs_continue"
        );
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_content_length_no_leftover() {
        let socket = state(TestSocket::new());
        // Enqueue full data — mock fills the buffer in one recv.
        socket.socket().enqueue_recv(b"helloworld");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            10,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body
            .recv_exact(10, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"helloworld");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_content_length_with_leftover() {
        let socket = state(TestSocket::new());
        // Only the remaining 7 bytes come from the socket after the 3-byte leftover.
        socket.socket().enqueue_recv(b"loworld");

        // Simulate 3 bytes of leftover in the accumulator (from header parsing).
        let mut acc = BufAccumulator::new();
        acc.push(rivio::memory::io::IoBuffer::copy_from_slice(b"hel"));

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            10,
            64 * 1024,
            false,
            acc,
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body
            .recv_exact(10, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"helloworld");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_empty_body() {
        let socket = state(TestSocket::new());
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            0,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body
            .recv_exact(64, IoRequirements::default())
            .await
            .unwrap();
        assert!(buf.is_empty());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_body_shorter_than_n() {
        let socket = state(TestSocket::new());
        socket.socket().enqueue_recv(b"hi");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            2,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // Requesting 64 bytes but body only has 2.
        let buf = body
            .recv_exact(64, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"hi");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_leftover_exceeds_n() {
        let socket = state(TestSocket::new());
        // No socket data needed — accumulator alone fills the buffer.
        let mut acc = BufAccumulator::new();
        acc.push(rivio::memory::io::IoBuffer::copy_from_slice(
            b"hello world this is a long leftover",
        ));

        let mut body = IncomingBody::http1(
            Rc::clone(&socket),
            BodyFraming::ContentLength,
            35,
            64 * 1024,
            false,
            acc,
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // Requesting only 5 bytes.
        let buf = body.recv_exact(5, IoRequirements::default()).await.unwrap();
        assert_eq!(buf.as_ref(), b"hello");
        assert!(!body.is_complete());

        // Second call gets the next 5.
        socket.socket().enqueue_recv(b""); // no socket data needed
        let buf = body.recv_exact(5, IoRequirements::default()).await.unwrap();
        assert_eq!(buf.as_ref(), b" worl");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_chunked_single_chunk() {
        let socket = state(TestSocket::new());
        // Chunk header + data + trailer all in accumulator from header parse.
        let mut acc = BufAccumulator::new();
        acc.push(rivio::memory::io::IoBuffer::copy_from_slice(
            b"5\r\nhello\r\n0\r\n\r\n",
        ));

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            acc,
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body
            .recv_exact(64, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"hello");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_chunked_direct_recv() {
        let socket = state(TestSocket::new());
        // Chunk header in accumulator, data comes from socket.
        let mut acc = BufAccumulator::new();
        acc.push(rivio::memory::io::IoBuffer::copy_from_slice(b"a\r\n"));
        // 10 bytes of chunk data from socket.
        socket.socket().enqueue_recv(b"0123456789");
        // Trailing CRLF + terminal chunk from socket.
        socket.socket().enqueue_recv(b"\r\n0\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            acc,
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body
            .recv_exact(64, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"0123456789");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_short_read_continues() {
        let socket = state(TestSocket::new());
        // Body is 10 bytes delivered in two TCP segments.
        socket.socket().enqueue_recv(b"hel");
        socket.socket().enqueue_recv(b"loworld");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            10,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // Should succeed with all 10 bytes despite multi-segment delivery.
        let buf = body
            .recv_exact(10, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"helloworld");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_large_body_multiple_segments() {
        let socket = state(TestSocket::new());
        // 128 bytes body delivered in 3 segments.
        let data = [0xABu8; 128];
        socket.socket().enqueue_recv(&data[..50]);
        socket.socket().enqueue_recv(&data[50..100]);
        socket.socket().enqueue_recv(&data[100..]);
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            128,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // Request all 128 bytes in one recv_exact call.
        let buf = body
            .recv_exact(128, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.remaining(), 128);
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_many_single_byte_segments() {
        let socket = state(TestSocket::new());
        for i in 0u8..10 {
            socket.socket().enqueue_recv(&[b'A' + i]);
        }
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            10,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        let buf = body
            .recv_exact(10, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.as_ref(), b"ABCDEFGHIJ");
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_repeated_calls_for_large_body() {
        let socket = state(TestSocket::new());
        // 20 byte body, reading in chunks of 8. TCP delivers in 5-byte segments.
        socket.socket().enqueue_recv(b"AAAAA");
        socket.socket().enqueue_recv(b"BBBBB");
        socket.socket().enqueue_recv(b"CCCCC");
        socket.socket().enqueue_recv(b"DDDDD");
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            20,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // Mimics recv_to_file_buffered's loop: recv_exact(chunk_size) repeatedly.
        let chunk_size = 8;
        let mut total = 0usize;
        loop {
            let buf = body
                .recv_exact(chunk_size, IoRequirements::default())
                .await
                .unwrap();
            if buf.is_empty() {
                break;
            }
            total += buf.remaining();
            if body.is_complete() {
                break;
            }
        }
        assert_eq!(total, 20, "all body bytes must be received");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_recv_exact_chunked_body_fragmented_delivery() {
        let socket = state(TestSocket::new());
        // Chunked body: two chunks of 8 bytes each = 16 bytes total.
        // Chunk framing and data arrive in small TCP segments.
        let mut acc = BufAccumulator::new();
        acc.push(rivio::memory::io::IoBuffer::copy_from_slice(b"8\r\n"));
        // First chunk's 8 data bytes arrive in two segments.
        socket.socket().enqueue_recv(b"AAAA");
        socket.socket().enqueue_recv(b"BBBB");
        // Chunk boundary + second chunk header + data.
        socket.socket().enqueue_recv(b"\r\n8\r\n");
        socket.socket().enqueue_recv(b"CCCCDDDD");
        // Terminal chunk.
        socket.socket().enqueue_recv(b"\r\n0\r\n\r\n");

        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::Chunked,
            0,
            64 * 1024,
            false,
            acc,
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // Request 16 bytes (spans both chunks). Must not error on short reads.
        let buf = body
            .recv_exact(16, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.remaining(), 16);
        // Body is not yet "complete" — the terminal chunk hasn't been decoded.
        // A subsequent recv_exact drains the terminal chunk framing.
        let buf = body.recv_exact(1, IoRequirements::default()).await.unwrap();
        assert!(buf.is_empty());
        assert!(body.is_complete());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_large_cl_body_with_sub_pipe_capacity_segments() {
        let socket = state(TestSocket::new());
        // 192 bytes delivered in three 64-byte segments (each < PIPE_CAPACITY).
        // In the splice path, each fill/splice returning <64KiB would incorrectly
        // trigger the early-exit condition.
        let segment = vec![0xAAu8; 64];
        socket.socket().enqueue_recv(&segment);
        socket.socket().enqueue_recv(&segment);
        socket.socket().enqueue_recv(&segment);
        let mut body = IncomingBody::http1(
            socket,
            BodyFraming::ContentLength,
            192,
            64 * 1024,
            false,
            BufAccumulator::new(),
            #[cfg(feature = "client")]
            None,
            #[cfg(feature = "client")]
            None,
        );

        // The non-splice recv path should succeed for all 192 bytes.
        // (This demonstrates the socket delivers data correctly; the bug is
        // specifically in splice_loop's early-exit conditions.)
        let buf = body
            .recv_exact(192, IoRequirements::default())
            .await
            .unwrap();
        assert_eq!(buf.remaining(), 192);
        assert!(body.is_complete());
    }
}
