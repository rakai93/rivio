//! HTTP/2 write-side driver task and supporting types.
//!
//! The writer task (`run_driver_writer`) is the priority-aware write scheduler
//! for an HTTP/2 connection. It receives control frames from the reader driver
//! via an unbounded channel and sends them using [`WriteScheduler::acquire_control`],
//! jumping ahead of stream handler tasks that use [`WriteScheduler::acquire_data`]
//! for DATA frame sends.

use std::rc::Rc;

use bytes::Buf;
use loona_hpack::Encoder;
use rivio::channel::{mpsc, oneshot};
use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::SendFlags;

use crate::headers::OwnedHeaders;
use crate::request::RequestHead;
use crate::response::ResponseHead;
use crate::status::StatusCode;

use super::Http2ErrorCode;
use super::connection::{Http2Connection, send_header_continuation, send_push_promise};
use super::frame::{self, FrameHeader, FrameType, flags};
use super::hpack::is_connection_specific;

/// Header encoding request — tells the writer what to HPACK-encode.
#[derive(Debug)]
pub(crate) enum HeadersKind {
    /// Encode as a request (`:method`, `:scheme`, `:authority`, `:path` + headers).
    Request {
        head: RequestHead<IoBuffer>,
        scheme: Option<Vec<u8>>,
    },
    /// Encode as a response (`:status` + headers).
    Response {
        status: StatusCode,
        head: ResponseHead<IoBuffer>,
    },
    /// Encode as trailers (no pseudo-headers).
    Trailers(OwnedHeaders),
}

/// Control message from the reader driver to the writer task.
pub(crate) enum ControlMessage {
    /// Pre-serialized control frame (`PONG`, `GOAWAY`, `RST_STREAM`,
    /// `WINDOW_UPDATE`, `SETTINGS`, `SETTINGS` ACK, `PING`).
    Frame(IoBuffer),
    /// Encode and send HEADERS + CONTINUATION for a stream.
    /// The completion oneshot is signaled after the frame is on the wire,
    /// so the caller can safely proceed with DATA frames.
    Headers {
        stream_id: u32,
        kind: HeadersKind,
        end_stream: bool,
        done: oneshot::Sender<()>,
    },
    /// Encode and send `PUSH_PROMISE` + CONTINUATION on the associated stream.
    /// The header block contains the promised request's pseudo-headers and
    /// headers, HPACK-encoded. The completion oneshot fires after the frame
    /// is on the wire so the caller can proceed with the response on the
    /// promised stream.
    PushPromise {
        associated_stream_id: u32,
        promised_stream_id: u32,
        head: RequestHead<IoBuffer>,
        scheme: Option<Vec<u8>>,
        done: oneshot::Sender<()>,
    },
}

impl std::fmt::Debug for ControlMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Frame(buf) => f.debug_tuple("Frame").field(&buf.remaining()).finish(),
            Self::Headers { stream_id, .. } => f
                .debug_struct("Headers")
                .field("stream_id", stream_id)
                .finish(),
            Self::PushPromise {
                associated_stream_id,
                promised_stream_id,
                ..
            } => f
                .debug_struct("PushPromise")
                .field("associated_stream_id", associated_stream_id)
                .field("promised_stream_id", promised_stream_id)
                .finish(),
        }
    }
}

impl ControlMessage {
    /// Creates a `RST_STREAM` control message for the given stream.
    pub(crate) fn rst_stream(stream_id: u32, error_code: Http2ErrorCode) -> Self {
        let payload = error_code.as_u32().to_be_bytes();
        let header = FrameHeader {
            length: 4,
            frame_type: Some(FrameType::RstStream),
            flags: 0,
            stream_id,
        };
        Self::Frame(frame::serialize_frame(&header, &payload))
    }

    /// Creates a `GOAWAY` control message with the given last stream ID and
    /// error code.
    pub(crate) fn goaway(last_stream_id: u32, error_code: Http2ErrorCode) -> Self {
        let mut payload = [0u8; 8];
        payload[0..4].copy_from_slice(&(last_stream_id & 0x7FFF_FFFF).to_be_bytes());
        payload[4..8].copy_from_slice(&error_code.as_u32().to_be_bytes());
        let header = FrameHeader {
            length: 8,
            frame_type: Some(FrameType::GoAway),
            flags: 0,
            stream_id: 0,
        };
        Self::Frame(frame::serialize_frame(&header, &payload))
    }
}

/// Submits a HEADERS command to the writer and awaits completion.
///
/// The caller must await this before sending DATA frames on the same
/// stream to guarantee correct frame ordering on the wire.
pub(crate) async fn send_headers_via_writer(
    write_tx: &mpsc::Sender<ControlMessage>,
    stream_id: u32,
    kind: HeadersKind,
    end_stream: bool,
) -> Result<(), rivio::Error> {
    let (done_tx, done_rx) = oneshot::channel();
    write_tx
        .send(ControlMessage::Headers {
            stream_id,
            kind,
            end_stream,
            done: done_tx,
        })
        .await
        .map_err(|_| rivio::Error::IO)?;
    done_rx.await.map_err(|_| rivio::Error::IO)?;
    Ok(())
}

/// Encodes and sends a HEADERS frame directly, bypassing the writer task.
///
/// The HPACK encoder is borrowed synchronously from the connection (never held
/// across an `.await`). After encoding, the write scheduler's control lock is
/// acquired and the frame is sent. This eliminates the mpsc + oneshot round-trip
/// that [`send_headers_via_writer`] requires.
pub(crate) async fn send_headers_direct<S: SocketMethods>(
    conn: &Http2Connection<S>,
    stream_id: u32,
    kind: HeadersKind,
    end_stream: bool,
) -> Result<(), rivio::Error> {
    let block = {
        let mut encoder = conn.encoder.borrow_mut();
        encode_kind(&mut encoder, &kind)
    };
    let block_ref = block.as_ref();

    let max_frame_size = conn.peer_max_frame_size() as usize;
    let urgency = conn
        .streams()
        .borrow_mut()
        .get(stream_id)
        .map_or(3, |slot| slot.priority.urgency);
    let _guard = conn.write_scheduler().acquire_data(urgency).await;

    if block_ref.len() <= max_frame_size {
        let headers_flags = if end_stream {
            flags::END_HEADERS | flags::END_STREAM
        } else {
            flags::END_HEADERS
        };
        #[allow(clippy::cast_possible_truncation)]
        // bounded by max_frame_size (≤ 2^24-1 per RFC 9113 §4.2)
        let fh = FrameHeader {
            length: block_ref.len() as u32,
            frame_type: Some(FrameType::Headers),
            flags: headers_flags,
            stream_id,
        };
        let send_flags = if end_stream {
            SendFlags::empty()
        } else {
            SendFlags::MORE
        };
        let framed = frame::serialize_frame(&fh, block_ref);
        conn.socket()
            .send(framed, send_flags)
            .await
            .map_err(|_| rivio::Error::IO)?;
    } else {
        send_header_continuation(
            conn.socket(),
            stream_id,
            block_ref,
            max_frame_size,
            !end_stream,
        )
        .await
        .map_err(|_| rivio::Error::IO)?;
    }
    Ok(())
}

/// Submits a `PUSH_PROMISE` command to the writer and awaits completion.
///
/// The caller must await this before sending the response HEADERS + DATA
/// on the promised stream to guarantee correct frame ordering on the wire.
pub(crate) async fn send_push_promise_via_writer(
    write_tx: &mpsc::Sender<ControlMessage>,
    associated_stream_id: u32,
    promised_stream_id: u32,
    head: RequestHead<IoBuffer>,
    scheme: Option<Vec<u8>>,
) -> Result<(), rivio::Error> {
    let (done_tx, done_rx) = oneshot::channel();
    write_tx
        .send(ControlMessage::PushPromise {
            associated_stream_id,
            promised_stream_id,
            head,
            scheme,
            done: done_tx,
        })
        .await
        .map_err(|_| rivio::Error::IO)?;
    done_rx.await.map_err(|_| rivio::Error::IO)?;
    Ok(())
}

/// The priority-aware write scheduler for an HTTP/2 connection.
///
/// Owns the HPACK encoder on its stack. Receives [`ControlMessage`]s from
/// the reader driver and HEADERS requests from stream handlers, acquiring
/// [`WriteScheduler::acquire_control`] before each send so it jumps ahead of
/// stream handlers that use [`WriteScheduler::acquire_data`] for DATA frames.
///
/// Exits when `ctrl_rx` closes (reader driver exited).
pub(crate) async fn run_driver_writer<S: SocketMethods + 'static>(
    conn: Rc<Http2Connection<S>>,
    ctrl_rx: mpsc::Receiver<ControlMessage>,
) {
    while let Ok(msg) = ctrl_rx.recv().await {
        match msg {
            ControlMessage::Frame(buf) => {
                let _guard = conn.write_scheduler().acquire_control().await;
                if conn.socket().send(buf, SendFlags::empty()).await.is_err() {
                    break;
                }
            }
            ControlMessage::Headers {
                stream_id,
                kind,
                end_stream,
                done,
            } => {
                let _guard = conn.write_scheduler().acquire_control().await;
                let max_frame_size = conn.peer_max_frame_size() as usize;
                let block = {
                    let mut encoder = conn.encoder.borrow_mut();
                    encode_kind(&mut encoder, &kind)
                };
                let block_ref = block.as_ref();

                if block_ref.len() <= max_frame_size {
                    // Common path: HEADERS fits in one frame. The HPACK block
                    // was already encoded into an IoBuffer — prepend the 9-byte
                    // frame header and send as a single buffer.
                    let headers_flags = if end_stream {
                        flags::END_HEADERS | flags::END_STREAM
                    } else {
                        flags::END_HEADERS
                    };
                    #[allow(clippy::cast_possible_truncation)]
                    // block_ref.len() <= max_frame_size which is u32
                    let fh = FrameHeader {
                        length: block_ref.len() as u32,
                        frame_type: Some(FrameType::Headers),
                        flags: headers_flags,
                        stream_id,
                    };
                    let send_flags = if end_stream {
                        SendFlags::empty()
                    } else {
                        SendFlags::MORE
                    };
                    let framed = frame::serialize_frame(&fh, block_ref);
                    if conn.socket().send(framed, send_flags).await.is_err() {
                        break;
                    }
                } else if let Err(e) = send_header_continuation(
                    conn.socket(),
                    stream_id,
                    block_ref,
                    max_frame_size,
                    !end_stream,
                )
                .await
                {
                    tracing::debug!("Writer send_header_continuation failed: {e}");
                    break;
                }
                let _ = done.send(());
            }
            ControlMessage::PushPromise {
                associated_stream_id,
                promised_stream_id,
                head,
                scheme,
                done,
            } => {
                let _guard = conn.write_scheduler().acquire_control().await;
                let max_frame_size = conn.peer_max_frame_size() as usize;
                let block = {
                    let mut encoder = conn.encoder.borrow_mut();
                    encode_request_head(&mut encoder, &head, scheme.as_deref())
                };
                if let Err(e) = send_push_promise(
                    conn.socket(),
                    associated_stream_id,
                    promised_stream_id,
                    block.as_ref(),
                    max_frame_size,
                )
                .await
                {
                    tracing::debug!("Writer send_push_promise failed: {e}");
                    break;
                }
                let _ = done.send(());
            }
        }
    }
}

/// Encodes a `HeadersKind` into an HPACK block, returning the raw bytes.
pub(crate) fn encode_kind(encoder: &mut Encoder<'static>, kind: &HeadersKind) -> IoBuffer {
    match kind {
        HeadersKind::Response { status, head } => encode_response_head(encoder, *status, head),
        HeadersKind::Request { head, scheme } => {
            encode_request_head(encoder, head, scheme.as_deref())
        }
        HeadersKind::Trailers(trailers) => encode_trailers(encoder, trailers),
    }
}

/// Encodes response pseudo-headers (`:status`) and regular headers from a
/// [`ResponseHead`] directly into an [`IoBuffer`] via HPACK.
fn encode_response_head(
    encoder: &mut Encoder<'static>,
    status: StatusCode,
    head: &ResponseHead<IoBuffer>,
) -> IoBuffer {
    let mut out = rivio::alloc_io_buffer(256);

    encoder
        .encode_header_into(
            (b":status", status.as_str().as_bytes()),
            &mut out.buf_writer(),
        )
        .expect("IoBufferWriter write cannot fail");

    for (name, value) in head.headers().iter() {
        let name_bytes = name.as_bytes();
        if is_connection_specific(name_bytes, value) {
            continue;
        }
        encoder
            .encode_header_into((name_bytes, value), &mut out.buf_writer())
            .expect("IoBufferWriter write cannot fail");
    }

    out
}

/// Encodes request pseudo-headers and regular headers from a [`RequestHead`]
/// directly into an [`IoBuffer`] via HPACK.
fn encode_request_head(
    encoder: &mut Encoder<'static>,
    head: &RequestHead<IoBuffer>,
    scheme: Option<&[u8]>,
) -> IoBuffer {
    let mut out = rivio::alloc_io_buffer(256);
    let buf = head.buffer.as_ref();

    encoder
        .encode_header_into(
            (b":method", head.method.as_str().as_bytes()),
            &mut out.buf_writer(),
        )
        .expect("IoBufferWriter write cannot fail");

    if let Some(s) = scheme {
        encoder
            .encode_header_into((b":scheme", s), &mut out.buf_writer())
            .expect("IoBufferWriter write cannot fail");
    }

    if let Some(ref authority) = head.authority {
        encoder
            .encode_header_into(
                (b":authority", &buf[authority.clone()]),
                &mut out.buf_writer(),
            )
            .expect("IoBufferWriter write cannot fail");
    }

    encoder
        .encode_header_into((b":path", &buf[head.uri.clone()]), &mut out.buf_writer())
        .expect("IoBufferWriter write cannot fail");

    for (name, value) in head.headers().iter() {
        let name_bytes = name.as_bytes();
        if is_connection_specific(name_bytes, value) {
            continue;
        }
        encoder
            .encode_header_into((name_bytes, value), &mut out.buf_writer())
            .expect("IoBufferWriter write cannot fail");
    }

    out
}

/// Encodes trailer headers from an [`OwnedHeaders`] directly into an [`IoBuffer`].
fn encode_trailers(encoder: &mut Encoder<'static>, trailers: &OwnedHeaders) -> IoBuffer {
    let mut out = rivio::alloc_io_buffer(128);

    for (name, value) in trailers.iter() {
        let name_bytes = name.as_bytes();
        if is_connection_specific(name_bytes, value) {
            continue;
        }
        encoder
            .encode_header_into((name_bytes, value), &mut out.buf_writer())
            .expect("IoBufferWriter write cannot fail");
    }

    out
}
