//! HTTP/1.1 body implementation reading from a multishot recvmsg stream.
//!
//! [`Http1BodyMultishot`] is the multishot counterpart of [`super::http1::Http1Body`].
//! Instead of calling `socket.recv()` for each body chunk, it reads from the
//! connection's multishot stream via [`Http1ConnState::poll_stream`].

use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;

use bytes::{Buf, BufMut};
use error_stack::{Report, ResultExt};
use rivio::memory::io::IoBuffer;
use rivio::memory::io::IoRequirements;
use rivio::memory::io_view::IoBufferView;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::SendFlags;
use rivio_codec::BufAccumulator;
use rivio_codec::parser::{DecodeResult, Decoder};

use crate::body::BodyError;
use crate::codec::http1::decoder::{Http1BodyDecoder, Http1BodyFrame, RecvReadiness};
use crate::codec::http1::state::Http1ConnState;
use crate::headers::OwnedHeaders;

/// The `100 Continue` interim response.
const CONTINUE_RESPONSE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

/// HTTP/1.1 body that reads from the connection's multishot recvmsg stream.
///
/// Uses the same [`Http1BodyDecoder`] as single-shot, but drives it from
/// the multishot stream instead of `socket.recv()`.
pub(crate) struct Http1BodyMultishot<S: SocketMethods> {
    pub(super) state: Rc<Http1ConnState<S>>,
    pub(super) decoder: Http1BodyDecoder,
    pub(super) acc: BufAccumulator,
    pub(super) trailers: Option<OwnedHeaders>,
    pub(super) needs_continue: bool,
}

impl<S: SocketMethods> Drop for Http1BodyMultishot<S> {
    fn drop(&mut self) {
        if !self.decoder.is_done() {
            self.state.poison();
        }
    }
}

impl<S: SocketMethods> Http1BodyMultishot<S> {
    pub(super) async fn recv(&mut self) -> Result<IoBufferView, Report<BodyError>> {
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
                    let recv_buf = next_buf_from_stream(&self.state).await?;
                    if recv_buf.remaining() == 0 {
                        self.state.poison();
                        return Err(Report::new(BodyError::UnexpectedEof));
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

    pub(super) fn trailers(&self) -> Option<&OwnedHeaders> {
        self.trailers.as_ref()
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

        // Phase 2: recv from multishot stream until buffer is full or body ends.
        while buf.remaining_mut() > 0 {
            let recv_buf = next_buf_from_stream(&self.state).await?;
            if recv_buf.remaining() == 0 {
                self.state.poison();
                return Err(Report::new(BodyError::UnexpectedEof));
            }
            self.acc.push(recv_buf);
            self.drain_acc(&mut buf)?;
            if self.decoder.is_done() {
                break;
            }
        }

        Ok(buf.freeze())
    }

    /// Drains the accumulator through the decoder, copying data into `buf`.
    /// Returns when `buf` is full, direct recv becomes possible, or body ends.
    fn drain_acc(&mut self, buf: &mut IoBuffer) -> Result<(), Report<BodyError>> {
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
}

/// Polls the multishot stream for the next buffer via the shared state.
async fn next_buf_from_stream<S: SocketMethods>(
    state: &Http1ConnState<S>,
) -> Result<IoBuffer, Report<BodyError>> {
    let result = poll_fn(|cx| match state.poll_stream(cx) {
        Poll::Ready(Some(Ok(msg))) => Poll::Ready(Some(Ok(msg.into_buffer()))),
        Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
        Poll::Ready(None) => Poll::Ready(None),
        Poll::Pending => Poll::Pending,
    })
    .await;

    match result {
        Some(Ok(buf)) => Ok(buf),
        Some(Err(e)) => Err(e.change_context(BodyError::Io)),
        None => Err(Report::new(BodyError::UnexpectedEof)),
    }
}
