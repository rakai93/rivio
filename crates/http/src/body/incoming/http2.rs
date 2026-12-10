//! HTTP/2 incoming body: grant-based socket lending.
//!
//! [`Http2Body`] receives DATA frame payloads via [`StreamChannel`] grants
//! from the connection driver task (see [`crate::codec::http2::driver`]).
//! When the grant indicates remaining bytes on the socket, the handler reads
//! them directly — the driver is paused until the read completes.

use std::rc::Rc;

#[cfg(kernel_6_1)]
use std::task::Poll;

use bytes::{Buf, BufMut};
use error_stack::{Report, ResultExt};
use rivio::memory::io::{IoBuffer, IoRequirements};
use rivio::memory::io_view::IoBufferView;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::RecvFlags;

use crate::body::BodyError;
use crate::codec::http2::Http2ErrorCode;
use crate::codec::http2::connection::{Http2Connection, MuxState};
use crate::codec::http2::driver::HeadDelivery;
use crate::codec::http2::stream_channel::{ConnectionMode, StreamChannel, StreamEvent};
use crate::codec::http2::write_queue::ControlMessage;
use crate::headers::OwnedHeaders;

/// HTTP/2 body: receives DATA via grant-based socket lending from the
/// connection driver.
///
/// `S: SocketMethods` is required because `Drop` (which may spawn a background
/// `RST_STREAM` task carrying an `Rc<Http2Connection<S>>`) requires it; Rust
/// forces `Drop` impls to share trait bounds with the struct definition. The
/// extra `'static` lifetime bound lives only on the `Drop` impl.
pub(super) struct Http2Body<S: SocketMethods> {
    pub(super) conn: Rc<Http2Connection<S>>,
    pub(super) stream_id: u32,
    /// Grant-based channel for DATA frame delivery.
    pub(super) channel: Rc<StreamChannel>,
    pub(super) done: bool,
    pub(super) trailers: Option<OwnedHeaders>,
    /// Leftover bytes from a previous `recv_exact` call that didn't fit.
    leftover: Option<IoBufferView>,
}

impl<S: SocketMethods> Http2Body<S> {
    pub(super) fn new(
        conn: Rc<Http2Connection<S>>,
        stream_id: u32,
        channel: Rc<StreamChannel>,
        done: bool,
    ) -> Self {
        // The body holds its own `Rc<Http2Connection>` and depends on the
        // driver task running until it finishes reading. Count it as a
        // user-facing handle so the driver does not shut down (and drop
        // the slot's channel) while the body is still reading.
        conn.add_user_handle();
        Self {
            conn,
            stream_id,
            channel,
            done,
            trailers: None,
            leftover: None,
        }
    }

    /// Receives the next chunk of body data.
    ///
    /// Waits for the driver to deliver a [`FrameGrant`](super::super::codec::http2::stream_channel::FrameGrant)
    /// via the [`StreamChannel`]. If the grant requires direct socket recv
    /// (payload not fully buffered), performs the recv and signals the driver
    /// to resume.
    ///
    /// # HTTP/2 scheduling
    ///
    /// While this method is actively reading payload bytes from the socket,
    /// the connection driver is paused — other streams wait. Process received
    /// data *between* `recv()` calls to minimize driver stall time.
    pub(super) async fn recv(&mut self) -> Result<IoBufferView, Report<BodyError>> {
        if let Some(leftover) = self.leftover.take() {
            return Ok(leftover);
        }
        if self.done {
            return Ok(IoBufferView::empty());
        }

        // Wait for the driver to store a grant or event.
        self.channel.data_ready.notified().await;

        // Check for events (RST_STREAM, trailing HEADERS) first.
        if let Some(event) = self.channel.take_event() {
            match event {
                StreamEvent::Reset(code) => {
                    self.done = true;
                    return Err(Report::new(BodyError::StreamReset(code)));
                }
                StreamEvent::Headers { head, end_stream } => {
                    // Trailing HEADERS delivered after DATA.
                    if end_stream {
                        let (buffer, raw_headers) = match head {
                            HeadDelivery::Response(d) => (d.buffer, d.headers),
                            HeadDelivery::Request(d) => (d.buffer, d.headers),
                        };
                        self.trailers = Some(OwnedHeaders::from_parts(buffer, raw_headers));
                        self.done = true;
                    }
                    return Ok(IoBufferView::empty());
                }
            }
        }

        // Take the DATA frame grant.
        let Some(grant) = self.channel.take_grant() else {
            // No grant and no event — channel closed (driver exited).
            self.done = true;
            return Ok(IoBufferView::empty());
        };

        // Trailing HEADERS delivered as a terminal grant.
        if let Some(headers) = grant.trailers {
            self.trailers = Some(headers);
            self.done = true;
            return Ok(IoBufferView::empty());
        }

        if grant.end_stream {
            self.done = true;
        }

        let remaining = grant.remaining();

        if remaining == 0 {
            // Fully buffered — return directly.
            let data = grant.buffered.unwrap_or_else(IoBufferView::empty);
            return Ok(data);
        }

        // Read remaining bytes. Method depends on connection mode.
        let recv_buf = match grant.mode {
            #[cfg(kernel_6_1)]
            ConnectionMode::Multishot => self.recv_remaining_multishot(remaining).await?,
            ConnectionMode::SingleShot => self.recv_remaining_socket(remaining).await?,
        };

        // Signal driver: socket/stream is free, it can resume reading.
        self.channel.read_complete.notify_one();

        // Combine buffered prefix + recv'd data.
        let full_payload = if let Some(prefix) = grant.buffered {
            // +4: headroom for the in-band refcount used by freeze().
            let mut combined = rivio::alloc_io_buffer(grant.payload_len + 4);
            combined.put_slice(&prefix);
            combined.put_slice(recv_buf.as_ref());
            combined.freeze()
        } else {
            recv_buf.freeze()
        };

        Ok(full_payload)
    }

    /// Reads `remaining` bytes directly from the socket (single-shot mode).
    async fn recv_remaining_socket(&self, remaining: usize) -> Result<IoBuffer, Report<BodyError>> {
        let mut buf = rivio::alloc_io_buffer(remaining);
        while buf.remaining_mut() > 0 {
            let before = buf.remaining_mut();
            buf = self
                .conn
                .socket()
                .recv(buf, RecvFlags::empty())
                .await
                .change_context(BodyError::Io)?;
            if buf.remaining_mut() == before {
                return Err(
                    Report::new(BodyError::Io).attach("unexpected EOF during DATA frame recv")
                );
            }
        }
        Ok(buf)
    }

    /// Reads `remaining` bytes from the multishot stream.
    #[cfg(kernel_6_1)]
    async fn recv_remaining_multishot(
        &self,
        remaining: usize,
    ) -> Result<IoBuffer, Report<BodyError>> {
        let mut buf = rivio::alloc_io_buffer(remaining);
        while buf.remaining_mut() > 0 {
            let recv_data: IoBuffer =
                futures_util::future::poll_fn(|cx| match self.conn.poll_stream(cx) {
                    Poll::Ready(Some(Ok(msg))) => Poll::Ready(Some(msg.into_buffer())),
                    Poll::Ready(Some(Err(_)) | None) => Poll::Ready(None),
                    Poll::Pending => Poll::Pending,
                })
                .await
                .ok_or_else(|| Report::new(BodyError::Io))?;

            let take = recv_data.as_ref().len().min(buf.remaining_mut());
            buf.put_slice(&recv_data.as_ref()[..take]);

            // Over-read: store excess for the driver to prepend.
            if take < recv_data.as_ref().len() {
                let leftover = recv_data.freeze().slice(take..);
                self.channel.store_leftover(leftover);
            }
        }
        Ok(buf)
    }

    pub(super) async fn recv_exact(
        &mut self,
        n: usize,
        io_requirements: IoRequirements,
    ) -> Result<IoBufferView, Report<BodyError>> {
        if self.done {
            return Ok(IoBufferView::empty());
        }

        // Allocate aligned buffer (+4 for in-band refcount used by freeze).
        let mut buf = rivio::alloc_io_buffer_with_requirements(n + 4, io_requirements);
        buf.set_capacity(n);

        // Drain any leftover from a previous call first.
        if let Some(leftover) = self.leftover.take() {
            let take = leftover.remaining().min(buf.remaining_mut());
            buf.put_slice(&leftover.chunk()[..take]);
            if take < leftover.remaining() {
                self.leftover = Some(leftover.slice(take..));
            }
        }

        // Fill loop: recv from channel grants and copy into our buffer.
        while buf.remaining_mut() > 0 {
            let chunk = self.recv().await?;
            if chunk.is_empty() {
                break;
            }
            let take = chunk.remaining().min(buf.remaining_mut());
            buf.put_slice(&chunk.chunk()[..take]);
            if take < chunk.remaining() {
                self.leftover = Some(chunk.slice(take..));
            }
        }

        Ok(buf.freeze())
    }
}

impl<S: SocketMethods + 'static> Drop for Http2Body<S> {
    fn drop(&mut self) {
        let stream_id = self.stream_id;
        let needs_rst = !self.done && self.conn.state() == MuxState::Active;

        // Unblock the driver if it's waiting for us to finish a socket read.
        // This can happen if the body is dropped (task cancelled) while
        // recv_remaining_socket/recv_remaining_multishot was in progress.
        self.channel.read_complete.notify_one();

        if needs_rst {
            // Early drop: tell peer to stop. RST_STREAM(CANCEL) via
            // background task through the writer.
            let conn = Rc::clone(&self.conn);
            rivio::spawn_background(async move {
                let _ = conn
                    .write_tx()
                    .send(ControlMessage::rst_stream(
                        stream_id,
                        Http2ErrorCode::Cancel,
                    ))
                    .await;
            })
            .detach();
        }

        self.conn.streams().borrow_mut().remove(stream_id);
        self.conn.decrement_active_streams();
        // Match the `add_user_handle` from `Http2Body::new`. When this body
        // is the last user-facing holder, signal the driver to shut down.
        if self.conn.remove_user_handle() == 0 {
            self.conn.signal_shutdown();
        }
        // `self.conn` drops naturally at end of scope.
    }
}

#[cfg(test)]
mod tests {}
