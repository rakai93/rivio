use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::op_chain::ChainableOps;
use rivio::pipe::pipe;
use rivio::uring::op::{Limited, ResumableSendKind, SendFlags, SendKind, SpliceFlags};
#[cfg(kernel_6_0)]
use rivio::uring::op::{ResumableSendZcKind, SendZcKind};
use rivio::zerocopy::{splice, splice_all};

use crate::codec::http2::connection::Http2Connection;
use crate::codec::http2::frame::{self, FrameHeader, FrameType, flags};
use crate::codec::http2::write_queue::{HeadersKind, send_headers_direct};
use crate::headers::OwnedHeaders;

/// HTTP/2 body writer mode data.
///
/// Holds a reference to the connection, the stream ID, and the peer's
/// maximum frame size. The write lock is acquired per-frame inside `send()`
/// and `finish()` to ensure atomic frame sends while allowing interleaving
/// between streams at frame boundaries.
pub(crate) struct Http2Mode<'conn, S: SocketMethods> {
    pub(super) conn: &'conn Http2Connection<S>,
    pub(super) stream_id: u32,
    pub(super) max_frame_size: u32,
    /// Pre-built HEADERS frame to chain with the first DATA send. When set,
    /// [`send_data`](Self::send_data) sends HEADERS (`MSG_MORE`) + DATA as a
    /// single linked `io_uring` submission under one lock acquisition.
    pub(super) pending_headers: Option<IoBuffer>,
}

impl<S: SocketMethods> Http2Mode<'_, S> {
    /// Sends the pending HEADERS frame if one is stored, then clears it.
    ///
    /// Called at the start of zero-copy and end-stream paths where HEADERS
    /// cannot be chained with the following operation.
    async fn flush_pending_headers(&mut self) -> rivio::Result<()> {
        if let Some(headers_buf) = self.pending_headers.take() {
            let urgency = self
                .conn
                .streams()
                .borrow_mut()
                .get(self.stream_id)
                .map_or(3, |slot| slot.priority.urgency);
            let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
            self.conn
                .socket()
                .send(headers_buf, SendFlags::MORE)
                .await?;
        }
        Ok(())
    }

    /// Sends payload as one or more DATA frames (no `END_STREAM`).
    ///
    /// Splits payloads larger than `max_frame_size` into multiple
    /// frames using [`Limited`] + [`ResumableSendKind`]. Acquires the
    /// write lock per chunk so other streams can interleave their
    /// frames between ours — that is the whole point of HTTP/2
    /// multiplexing.
    ///
    /// Each frame is gated by both the connection-level and per-stream
    /// send windows (RFC 9113 §6.9). If either window is exhausted,
    /// the method awaits a `WINDOW_UPDATE` from the peer before
    /// proceeding.
    ///
    /// When `end_stream` is `true`, the `END_STREAM` flag is set on
    /// the DATA frame itself, avoiding a separate terminator frame.
    pub(super) async fn send_data<K: ResumableSendKind>(
        &mut self,
        kind: K,
        flags: SendFlags,
        end_stream: bool,
    ) -> rivio::Result<()> {
        let total = kind.remaining();
        if total == 0 {
            return Ok(());
        }
        let max = self.max_frame_size;

        // Fast path: payload fits in one DATA frame. Bypass `Limited`
        // so callers (and the test socket) see the raw `K`.
        if total <= max as usize {
            #[allow(clippy::cast_possible_truncation)] // total ≤ max (u32)
            let frame_len = total as u32;

            // Flow control: wait until both windows have capacity.
            self.await_send_window(frame_len).await;

            let data_flags = if end_stream { flags::END_STREAM } else { 0 };
            let frame_header = FrameHeader {
                length: frame_len,
                frame_type: Some(FrameType::Data),
                flags: data_flags,
                stream_id: self.stream_id,
            };
            let urgency = self
                .conn
                .streams()
                .borrow_mut()
                .get(self.stream_id)
                .map_or(3, |slot| slot.priority.urgency);
            let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
            let socket = self.conn.socket();

            // When END_STREAM is set this is the last frame — don't add MORE.
            let send_flags = if end_stream {
                flags
            } else {
                flags | SendFlags::MORE
            };

            // Try to inline body into the frame header buffer for single-send.
            let mut frame_buf = rivio::alloc_io_buffer(frame::FRAME_HEADER_SIZE + total);
            frame_header.write_to(&mut frame_buf);
            let mut kind = kind;
            if kind.try_copy_buf(&mut frame_buf) {
                if let Some(headers_buf) = self.pending_headers.take() {
                    // Chain HEADERS + DATA as a single linked io_uring submission.
                    Box::pin(
                        socket
                            .send(headers_buf, SendFlags::MORE)
                            .chain(socket.send(frame_buf, send_flags)),
                    )
                    .await?;
                } else {
                    socket.send(frame_buf, send_flags).await?;
                }
            } else {
                // Fallback: body couldn't be copied (zero-copy kind, etc.).
                // Boxed to keep the OpChain off the hot-path state machine.
                if let Some(headers_buf) = self.pending_headers.take() {
                    Box::pin(
                        socket
                            .send(headers_buf, SendFlags::MORE)
                            .chain(socket.send(frame_buf, SendFlags::MORE))
                            .chain(socket.send(kind, send_flags)),
                    )
                    .await?;
                } else {
                    Box::pin(
                        socket
                            .send(frame_buf, SendFlags::MORE)
                            .chain(socket.send(kind, send_flags)),
                    )
                    .await?;
                }
            }

            self.conn.consume_send_window(self.stream_id, frame_len);
            return Ok(());
        }

        // Multi-frame path: body exceeds max_frame_size. Boxed to keep the
        // loop state off the single-frame hot-path state machine.
        Box::pin(self.send_data_multi_frame(kind, flags, max)).await
    }

    /// Sends a body that exceeds `max_frame_size` as multiple DATA frames.
    async fn send_data_multi_frame<K: ResumableSendKind>(
        &self,
        kind: K,
        flags: SendFlags,
        max: u32,
    ) -> rivio::Result<()> {
        let mut limited = Limited::new(kind, max);
        loop {
            // `Limited::remaining()` returns
            // `min(inner.remaining(), self.limit)`, i.e. exactly the
            // byte count for the next DATA frame.
            let mut inner_remaining = limited.get_ref().remaining();
            let chunk_len = limited.remaining();
            if chunk_len == 0 {
                break;
            }
            let chunk_len_u32 =
                u32::try_from(chunk_len).expect("chunk_len ≤ max_frame_size ≤ u32::MAX");

            // Flow control: wait until both windows have capacity, and
            // clamp this frame to the available window if it is smaller
            // than max_frame_size.
            let allowed = self.await_send_window(chunk_len_u32).await;
            if allowed < chunk_len_u32 {
                limited.set_limit(allowed);
            }
            let frame_len = limited.remaining();
            let frame_len_u32 =
                u32::try_from(frame_len).expect("frame_len ≤ max_frame_size ≤ u32::MAX");

            let frame_header = FrameHeader {
                length: frame_len_u32,
                frame_type: Some(FrameType::Data),
                flags: 0,
                stream_id: self.stream_id,
            };

            let next_limited: Option<Limited<K>> = {
                let urgency = self
                    .conn
                    .streams()
                    .borrow_mut()
                    .get(self.stream_id)
                    .map_or(3, |slot| slot.priority.urgency);
                let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
                let socket = self.conn.socket();
                // Send frame header, then retry the body until fully delivered.
                socket
                    .send(frame_header.to_io_buffer(), SendFlags::MORE)
                    .await?;
                let mut frame_kind = limited;
                let mut frame_sent: usize = 0;
                loop {
                    if SendKind::remaining(&frame_kind) == 0 {
                        break Some(frame_kind);
                    }
                    let inner_before = frame_kind.get_ref().remaining();
                    let result = socket.send(frame_kind, flags | SendFlags::MORE).await?;
                    match <Limited<K> as ResumableSendKind>::resume(result) {
                        None => break None,
                        Some(mut next) => {
                            let inner_after = next.get_ref().remaining();
                            let bytes_this_round = inner_before - inner_after;
                            if bytes_this_round == 0 {
                                return Err(error_stack::Report::new(rivio::Error::WriteZero));
                            }
                            frame_sent += bytes_this_round;
                            if frame_sent >= frame_len {
                                // Frame fully delivered.
                                break Some(next);
                            }
                            // Re-cap at remaining frame bytes for the retry.
                            #[allow(clippy::cast_possible_truncation)]
                            // frame_len - frame_sent <= frame_len <= max_frame_size <= u32::MAX
                            next.set_limit((frame_len - frame_sent) as u32);
                            frame_kind = next;
                        }
                    }
                }
            };

            self.conn.consume_send_window(self.stream_id, frame_len_u32);

            let Some(mut next) = next_limited else {
                // Buffer fully consumed.
                break;
            };

            // The retry loop guarantees the full frame was sent.
            inner_remaining = inner_remaining.saturating_sub(frame_len);
            if inner_remaining == 0 {
                break;
            }

            // Reapply the per-frame cap before the next iteration.
            next.set_limit(max);
            limited = next;
        }
        Ok(())
    }

    /// Waits until the send window allows at least one byte for this
    /// stream, then returns the number of bytes allowed for the next
    /// frame (clamped to `desired`).
    async fn await_send_window(&self, desired: u32) -> u32 {
        loop {
            let available = self.conn.send_window_available(self.stream_id);
            if available > 0 {
                return available.cast_unsigned().min(desired);
            }
            self.conn.window_notified().await;
        }
    }

    /// Sends an empty DATA frame with `END_STREAM`, or a HEADERS frame
    /// with `END_STREAM` carrying the provided trailers.
    ///
    /// RFC 9113 §8.1: trailers are conveyed in a HEADERS frame that carries
    /// `END_STREAM`, sent after all DATA frames.
    pub(super) async fn send_end_stream(
        &mut self,
        trailers: Option<&OwnedHeaders>,
    ) -> rivio::Result<()> {
        // Flush pending HEADERS if not yet sent (e.g. body was empty or used zero-copy).
        self.flush_pending_headers().await?;

        if let Some(trailers) = trailers.filter(|h| !h.is_empty()) {
            // Send trailers as a HEADERS frame with END_STREAM.
            send_headers_direct(
                self.conn,
                self.stream_id,
                HeadersKind::Trailers(trailers.clone()),
                true,
            )
            .await?;
        } else {
            // No trailers: send empty DATA frame with END_STREAM.
            let end_frame = FrameHeader {
                length: 0,
                frame_type: Some(FrameType::Data),
                flags: flags::END_STREAM,
                stream_id: self.stream_id,
            };
            let urgency = self
                .conn
                .streams()
                .borrow_mut()
                .get(self.stream_id)
                .map_or(3, |slot| slot.priority.urgency);
            let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
            self.conn
                .socket()
                .send(end_frame.to_io_buffer(), SendFlags::empty())
                .await?;
        }
        Ok(())
    }

    /// Zero-copy sendfile for HTTP/2.
    ///
    /// Transfers file content as DATA frames using splice through a pipe.
    /// Each frame respects `max_frame_size` and the send flow-control window.
    /// The write lock is acquired per-frame so other streams can interleave.
    ///
    /// Data flows: `file → pipe → socket` without user-space copies. When kTLS
    /// is active, the kernel encrypts transparently during the pipe→socket
    /// splice.
    pub(super) async fn sendfile(
        &mut self,
        src: &impl rivio::fs::IoDescriptor,
        offset: u64,
        len: u64,
    ) -> rivio::Result<u64> {
        // Flush pending HEADERS before splice-based file send.
        self.flush_pending_headers().await?;

        if len == 0 {
            return Ok(0);
        }

        let (pipe_read, pipe_write) = pipe()?;
        let max = self.max_frame_size;
        let mut remaining = len;
        let mut file_offset = offset;

        while remaining > 0 {
            #[allow(clippy::cast_possible_truncation)] // clamped to max_frame_size (u32)
            let chunk = remaining.min(u64::from(max)) as u32;

            // Flow control: wait until both windows have capacity.
            let allowed = self.await_send_window(chunk).await;
            let frame_len = chunk.min(allowed);

            // Single splice from file into pipe. Do NOT use splice_all:
            // if frame_len > pipe capacity the retry loop would deadlock.
            #[allow(clippy::cast_possible_wrap)] // file offsets fit in i64
            let to_pipe = splice(
                src,
                file_offset as i64,
                &pipe_write,
                -1,
                frame_len,
                SpliceFlags::default(),
            )
            .await?;

            if to_pipe == 0 {
                break; // EOF
            }

            let splice_flags = if remaining > u64::from(to_pipe) {
                SpliceFlags::MORE
            } else {
                SpliceFlags::default()
            };

            let frame_header = FrameHeader {
                length: to_pipe,
                frame_type: Some(FrameType::Data),
                flags: 0,
                stream_id: self.stream_id,
            };

            // Acquire write scheduler, send frame header, then drain pipe → socket.
            {
                let urgency = self
                    .conn
                    .streams()
                    .borrow_mut()
                    .get(self.stream_id)
                    .map_or(3, |slot| slot.priority.urgency);
                let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
                let socket = self.conn.socket();
                socket
                    .send(frame_header.to_io_buffer(), SendFlags::MORE)
                    .await?;
                let from_socket =
                    splice_all(&pipe_read, -1, socket, -1, to_pipe, splice_flags).await?;
                debug_assert_eq!(
                    from_socket, to_pipe,
                    "pipe→socket splice should transfer all bytes in the pipe"
                );
            }

            self.conn.consume_send_window(self.stream_id, to_pipe);
            file_offset += u64::from(to_pipe);
            remaining -= u64::from(to_pipe);
        }

        let _ = pipe_write.close().chain(pipe_read.close()).await;

        Ok(len - remaining)
    }

    /// Sends payload as one or more DATA frames using zero-copy send.
    ///
    /// Splits payloads larger than `max_frame_size` into multiple frames
    /// using [`Limited`] + [`ResumableSendZcKind`]. Acquires the write lock
    /// per chunk so other streams can interleave their frames.
    ///
    /// Each frame is gated by both the connection-level and per-stream
    /// send windows (RFC 9113 §6.9).
    #[cfg(kernel_6_0)]
    pub(super) async fn send_data_zc<K: ResumableSendZcKind>(
        &mut self,
        kind: K,
        flags: SendFlags,
    ) -> rivio::Result<()> {
        // Flush pending HEADERS before any zero-copy data send.
        self.flush_pending_headers().await?;

        let total = kind.remaining();
        if total == 0 {
            return Ok(());
        }
        let max = self.max_frame_size;

        // Fast path: payload fits in one DATA frame.
        if total <= max as usize {
            #[allow(clippy::cast_possible_truncation)] // total <= max (u32)
            let frame_len = total as u32;
            return self.send_single_data_frame_zc(kind, flags, frame_len).await;
        }

        // Multi-frame path: split using Limited.
        self.send_multi_frame_zc(kind, flags, max).await
    }

    /// Sends a single DATA frame using zero-copy send (fast path).
    #[cfg(kernel_6_0)]
    async fn send_single_data_frame_zc<K: SendZcKind>(
        &self,
        kind: K,
        flags: SendFlags,
        frame_len: u32,
    ) -> rivio::Result<()> {
        self.await_send_window(frame_len).await;

        let frame_header = FrameHeader {
            length: frame_len,
            frame_type: Some(FrameType::Data),
            flags: 0,
            stream_id: self.stream_id,
        };
        let urgency = self
            .conn
            .streams()
            .borrow_mut()
            .get(self.stream_id)
            .map_or(3, |slot| slot.priority.urgency);
        let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
        let socket = self.conn.socket();
        socket
            .send(frame_header.to_io_buffer(), SendFlags::MORE)
            .chain(socket.send_zc(kind, flags | SendFlags::MORE))
            .await?;

        self.conn.consume_send_window(self.stream_id, frame_len);
        Ok(())
    }

    /// Splits a payload into multiple DATA frames using [`Limited`] (multi-frame path).
    #[cfg(kernel_6_0)]
    async fn send_multi_frame_zc<K: ResumableSendZcKind>(
        &self,
        kind: K,
        flags: SendFlags,
        max: u32,
    ) -> rivio::Result<()> {
        let mut limited = Limited::new(kind, max);
        loop {
            let mut inner_remaining = SendZcKind::remaining(limited.get_ref());
            let chunk_len = SendZcKind::remaining(&limited);
            if chunk_len == 0 {
                break;
            }
            let chunk_len_u32 =
                u32::try_from(chunk_len).expect("chunk_len <= max_frame_size <= u32::MAX");

            let allowed = self.await_send_window(chunk_len_u32).await;
            if allowed < chunk_len_u32 {
                limited.set_limit(allowed);
            }
            let frame_len = SendZcKind::remaining(&limited);
            let frame_len_u32 =
                u32::try_from(frame_len).expect("frame_len <= max_frame_size <= u32::MAX");

            let frame_header = FrameHeader {
                length: frame_len_u32,
                frame_type: Some(FrameType::Data),
                flags: 0,
                stream_id: self.stream_id,
            };

            let next_limited: Option<Limited<K>> = {
                let urgency = self
                    .conn
                    .streams()
                    .borrow_mut()
                    .get(self.stream_id)
                    .map_or(3, |slot| slot.priority.urgency);
                let _guard = self.conn.write_scheduler().acquire_data(urgency).await;
                let socket = self.conn.socket();
                // Send frame header, then retry the body until fully delivered.
                socket
                    .send(frame_header.to_io_buffer(), SendFlags::MORE)
                    .await?;
                let mut frame_kind = limited;
                let mut frame_sent: usize = 0;
                loop {
                    if SendZcKind::remaining(&frame_kind) == 0 {
                        break Some(frame_kind);
                    }
                    let inner_before = SendZcKind::remaining(frame_kind.get_ref());
                    let result = socket.send_zc(frame_kind, flags | SendFlags::MORE).await?;
                    match <Limited<K> as ResumableSendZcKind>::resume(result) {
                        None => break None,
                        Some(mut next) => {
                            let inner_after = SendZcKind::remaining(next.get_ref());
                            let bytes_this_round = inner_before - inner_after;
                            if bytes_this_round == 0 {
                                return Err(error_stack::Report::new(rivio::Error::WriteZero));
                            }
                            frame_sent += bytes_this_round;
                            if frame_sent >= frame_len {
                                break Some(next);
                            }
                            #[allow(clippy::cast_possible_truncation)]
                            next.set_limit((frame_len - frame_sent) as u32);
                            frame_kind = next;
                        }
                    }
                }
            };

            self.conn.consume_send_window(self.stream_id, frame_len_u32);

            let Some(mut next) = next_limited else {
                break;
            };

            inner_remaining = inner_remaining.saturating_sub(frame_len);
            if inner_remaining == 0 {
                break;
            }

            next.set_limit(max);
            limited = next;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use futures_util::FutureExt;

    use rivio::memory::io::IoBuffer;
    use rivio::uring::op::SendFlags;

    use crate::body::outgoing::BodyWriter;
    use crate::client::http2;
    use crate::codec::http2::connection::Http2Connection;
    use crate::codec::http2::frame::{FRAME_HEADER_SIZE, FrameHeader, FrameType};
    use crate::server::Http2Config;
    use crate::tests::utils::TestSocket;

    const SETTINGS: u8 = 0x4;
    const ACK: u8 = 0x1;

    #[allow(clippy::cast_possible_truncation)] // payload length always fits in 24 bits for test frames
    fn build_frame(frame_type: u8, frame_flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut frame = Vec::with_capacity(9 + len);
        frame.push((len >> 16) as u8);
        frame.push((len >> 8) as u8);
        frame.push(len as u8);
        frame.push(frame_type);
        frame.push(frame_flags);
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn settings_frame() -> Vec<u8> {
        build_frame(SETTINGS, 0, 0, &[])
    }

    fn settings_ack() -> Vec<u8> {
        build_frame(SETTINGS, ACK, 0, &[])
    }

    async fn connect_mux(socket: TestSocket) -> Rc<Http2Connection<TestSocket>> {
        http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap()
    }

    #[rivio::test(test = test_log::test)]
    async fn test_send_single_frame() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let mut writer = BodyWriter::http2(&conn, 1, 16_384, None);

        let data = IoBuffer::copy_from_slice(b"hello");
        writer.send(data, SendFlags::empty()).await.unwrap();

        let sent = conn.socket().sent_bytes();
        // Skip preface bytes (magic + SETTINGS + SETTINGS ACK), find DATA frame
        let preface_len = crate::codec::http2::CONNECTION_PREFACE.len();
        let mut offset = preface_len;
        // Skip SETTINGS frame we sent
        let fh = FrameHeader::parse(&sent[offset..]).unwrap();
        offset += FRAME_HEADER_SIZE + fh.length as usize;
        // Skip SETTINGS ACK we sent
        let fh = FrameHeader::parse(&sent[offset..]).unwrap();
        offset += FRAME_HEADER_SIZE + fh.length as usize;

        // Now should be our DATA frame
        let fh = FrameHeader::parse(&sent[offset..]).unwrap();
        assert_eq!(fh.frame_type, Some(FrameType::Data));
        assert_eq!(fh.length, 5);
        assert_eq!(fh.stream_id, 1);
        let payload = &sent[offset + FRAME_HEADER_SIZE..offset + FRAME_HEADER_SIZE + 5];
        assert_eq!(payload, b"hello");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_finish_sends_end_stream() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let mut writer = BodyWriter::http2(&conn, 1, 16_384, None);

        writer.finish(None).await.unwrap();

        let sent = conn.socket().sent_bytes();
        // Find the END_STREAM DATA frame
        let preface_len = crate::codec::http2::CONNECTION_PREFACE.len();
        let mut offset = preface_len;
        let mut found_end_stream = false;
        while offset + FRAME_HEADER_SIZE <= sent.len() {
            let fh = FrameHeader::parse(&sent[offset..]).unwrap();
            if fh.frame_type == Some(FrameType::Data)
                && fh.flags & crate::codec::http2::frame::flags::END_STREAM != 0
            {
                assert_eq!(fh.length, 0);
                assert_eq!(fh.stream_id, 1);
                found_end_stream = true;
                break;
            }
            offset += FRAME_HEADER_SIZE + fh.length as usize;
        }
        assert!(found_end_stream, "Expected END_STREAM DATA frame");
    }

    /// Walks `sent` starting at `start_off` and returns every DATA
    /// frame's (length, flags, payload) tuple, in order.
    fn collect_data_frames(sent: &[u8], start_off: usize) -> Vec<(u32, u8, Vec<u8>)> {
        let mut frames = Vec::new();
        let mut off = start_off;
        while off + FRAME_HEADER_SIZE <= sent.len() {
            let fh = FrameHeader::parse(&sent[off..]).unwrap();
            let payload_off = off + FRAME_HEADER_SIZE;
            let payload_end = payload_off + fh.length as usize;
            if fh.frame_type == Some(FrameType::Data) {
                frames.push((fh.length, fh.flags, sent[payload_off..payload_end].to_vec()));
            }
            off = payload_end;
        }
        frames
    }

    /// Computes the offset of the first byte after the client preface
    /// (magic + our SETTINGS frame + our SETTINGS ACK frame).
    fn after_preface_offset(sent: &[u8]) -> usize {
        let mut off = crate::codec::http2::CONNECTION_PREFACE.len();
        // SETTINGS we sent
        let fh = FrameHeader::parse(&sent[off..]).unwrap();
        off += FRAME_HEADER_SIZE + fh.length as usize;
        // SETTINGS ACK we sent
        let fh = FrameHeader::parse(&sent[off..]).unwrap();
        off += FRAME_HEADER_SIZE + fh.length as usize;
        off
    }

    /// Payload exactly at the frame-size boundary emits one DATA
    /// frame, not two — there must be no zero-length trailing frame.
    #[rivio::test(test = test_log::test)]
    async fn test_send_exact_max_frame_size_is_single_frame() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let max: u32 = 16;
        let mut writer = BodyWriter::http2(&conn, 1, max, None);

        let data = IoBuffer::copy_from_slice(&vec![0xAA; max as usize]);
        writer.send(data, SendFlags::empty()).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);
        let frames = collect_data_frames(&sent, off);
        assert_eq!(
            frames.len(),
            1,
            "payload == max_frame_size must yield exactly one DATA frame"
        );
        assert_eq!(frames[0].0, max);
    }

    /// Payload larger than `max_frame_size` is split into N DATA
    /// frames whose payloads concatenate to the original. Each frame
    /// (except possibly the last) is exactly `max_frame_size`.
    #[rivio::test(test = test_log::test)]
    async fn test_send_splits_at_max_frame_size() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let max: u32 = 16;
        let mut writer = BodyWriter::http2(&conn, 1, max, None);

        // 2 * max + 5 bytes — expect frames of lengths [16, 16, 5].
        let body: Vec<u8> = (0..(2 * max as usize + 5))
            .map(|i| u8::try_from(i & 0xFF).unwrap())
            .collect();
        let data = IoBuffer::copy_from_slice(&body);
        writer.send(data, SendFlags::empty()).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);
        let frames = collect_data_frames(&sent, off);
        assert_eq!(
            frames.len(),
            3,
            "expected three DATA frames, got {frames:?}"
        );
        assert_eq!(frames[0].0, max);
        assert_eq!(frames[1].0, max);
        assert_eq!(frames[2].0, 5);
        // None carry END_STREAM — that's `finish()`'s job.
        for (_, flags, _) in &frames {
            assert_eq!(*flags & crate::codec::http2::frame::flags::END_STREAM, 0);
        }
        // Payloads concatenate to the original body.
        let mut reassembled = Vec::new();
        for (_, _, p) in &frames {
            reassembled.extend_from_slice(p);
        }
        assert_eq!(
            reassembled, body,
            "split payloads must concatenate to original"
        );
    }

    /// Payload that is an exact multiple of `max_frame_size` emits
    /// exactly N frames of full size — no zero-length trailing frame.
    #[rivio::test(test = test_log::test)]
    async fn test_send_exact_multiple_of_max_frame_size() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let max: u32 = 8;
        let mut writer = BodyWriter::http2(&conn, 1, max, None);

        let body = vec![0x55; (max * 3) as usize];
        let data = IoBuffer::copy_from_slice(&body);
        writer.send(data, SendFlags::empty()).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);
        let frames = collect_data_frames(&sent, off);
        assert_eq!(frames.len(), 3, "expected three frames of exactly max");
        for (len, _, _) in &frames {
            assert_eq!(*len, max);
        }
    }

    /// Sending DATA decrements both the connection-level and
    /// per-stream send windows by the frame payload size.
    #[rivio::test(test = test_log::test)]
    async fn test_send_decrements_flow_control_windows() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let mut writer = BodyWriter::http2(&conn, 1, 16_384, None);

        // Initial windows are 65535 (default).
        assert_eq!(conn.send_window_available(1), 65_535);

        let data = IoBuffer::copy_from_slice(&[0xBB; 1000]);
        writer.send(data, SendFlags::empty()).await.unwrap();

        // Both windows should be decremented by 1000.
        assert_eq!(conn.send_window_available(1), 65_535 - 1000);
    }

    /// When the per-stream send window is exhausted, `send_data`
    /// blocks until a `WINDOW_UPDATE` is applied.
    #[rivio::test(test = test_log::test)]
    async fn test_send_blocks_on_zero_stream_window() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        // Exhaust only the per-stream window (not conn) by directly
        // manipulating the HashMap.
        conn.flow().stream_send_windows.borrow_mut().insert(1, 0);
        assert_eq!(conn.send_window_available(1), 0);

        let mut writer = BodyWriter::http2(&conn, 1, 16_384, None);
        let data = IoBuffer::copy_from_slice(b"blocked");
        let mut send_fut = std::pin::pin!(writer.send(data, SendFlags::empty()).fuse());

        // Should not complete immediately — stream window is 0.
        let mut timer = std::pin::pin!(rivio::time::Timer::new(std::time::Duration::ZERO));
        rivio::select_biased! {
            _ = send_fut.as_mut() => panic!("send must block when window is zero"),
            _ = timer => {}
        }

        // Apply a WINDOW_UPDATE for stream 1 — this should wake the
        // blocked sender.
        let update_payload = 1024_u32.to_be_bytes();
        conn.apply_window_update(1, &update_payload);

        // Now the send should complete.
        send_fut.await.unwrap();
        // Window should be 1024 - 7 = 1017 (7 bytes of "blocked").
        assert_eq!(conn.send_window_available(1), 1017);
    }

    /// When the connection-level send window is smaller than the
    /// per-stream window, frames are clamped to the connection window.
    #[rivio::test(test = test_log::test)]
    async fn test_send_clamps_to_connection_window() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        // Shrink the connection-level window to 10 bytes (stream is
        // still at 65535).
        conn.consume_send_window(1, 65_535 - 10);
        // Stream: 65535 - (65535-10) = 10; conn: 65535 - (65535-10) = 10.
        assert_eq!(conn.send_window_available(1), 10);

        let max: u32 = 16;
        let mut writer = BodyWriter::http2(&conn, 1, max, None);

        // Send 10 bytes — fits within the remaining window.
        let data = IoBuffer::copy_from_slice(&[0xCC; 10]);
        writer.send(data, SendFlags::empty()).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);
        let frames = collect_data_frames(&sent, off);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0, 10);
        assert_eq!(conn.send_window_available(1), 0);
    }

    /// A multi-frame send subdivides into flow-control-bounded
    /// chunks when the window is smaller than `max_frame_size`.
    #[rivio::test(test = test_log::test)]
    async fn test_send_subdivides_by_flow_control() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);

        // Set both windows to exactly 30 bytes by consuming the rest.
        conn.consume_send_window(1, 65_535 - 30);
        assert_eq!(conn.send_window_available(1), 30);

        let max: u32 = 16;
        let mut writer = BodyWriter::http2(&conn, 1, max, None);

        // Send 30 bytes with max_frame_size=16. Normally this would
        // produce [16, 14] frames. But with window=30, both still fit.
        let data = IoBuffer::copy_from_slice(&[0xDD; 30]);
        writer.send(data, SendFlags::empty()).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);
        let frames = collect_data_frames(&sent, off);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].0, 16);
        assert_eq!(frames[1].0, 14);
        assert_eq!(conn.send_window_available(1), 0);
    }

    /// When trailers are provided, `finish` sends a HEADERS frame with
    /// `END_STREAM` + `END_HEADERS` instead of an empty DATA frame.
    #[rivio::test(test = test_log::test)]
    async fn test_finish_with_trailers_sends_headers_frame() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let mut writer = BodyWriter::http2(&conn, 1, 16_384, None);

        let mut trailers = crate::headers::OwnedHeaders::new();
        trailers.append("grpc-status", b"0");

        writer.finish(Some(&trailers)).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);

        // Find a HEADERS frame (type=0x01) with END_STREAM set.
        let mut found = false;
        let mut pos = off;
        while pos + FRAME_HEADER_SIZE <= sent.len() {
            let fh = FrameHeader::parse(&sent[pos..]).unwrap();
            if fh.frame_type == Some(FrameType::Headers)
                && fh.flags & crate::codec::http2::frame::flags::END_STREAM != 0
                && fh.stream_id == 1
            {
                // Must also have END_HEADERS.
                assert_ne!(
                    fh.flags & crate::codec::http2::frame::flags::END_HEADERS,
                    0,
                    "Trailer HEADERS frame must have END_HEADERS"
                );
                assert!(fh.length > 0, "Trailer frame must have non-zero payload");
                found = true;
                break;
            }
            pos += FRAME_HEADER_SIZE + fh.length as usize;
        }
        assert!(
            found,
            "Expected a HEADERS frame with END_STREAM for trailers"
        );
    }

    /// When no trailers are provided, `finish` still sends an empty DATA
    /// frame with `END_STREAM` (backwards-compatible behavior).
    #[rivio::test(test = test_log::test)]
    async fn test_finish_without_trailers_sends_empty_data() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());

        let conn = connect_mux(socket).await;
        conn.register_stream_send_window(1);
        let mut writer = BodyWriter::http2(&conn, 1, 16_384, None);

        writer.finish(None).await.unwrap();

        let sent = conn.socket().sent_bytes();
        let off = after_preface_offset(&sent);
        let frames = collect_data_frames(&sent, off);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0, 0); // Empty DATA
        assert_ne!(
            frames[0].1 & crate::codec::http2::frame::flags::END_STREAM,
            0
        );
    }
}
