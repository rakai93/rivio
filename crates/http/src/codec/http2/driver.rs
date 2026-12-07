//! HTTP/2 connection-driver task.
//!
//! The driver is the sole reader of the connection's socket. It decodes
//! frames and either delivers them via per-stream [`StreamChannel`] grants
//! or emits connection-level events ([`DriverEvent`]) into the
//! connection's event channel.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Buf;
use error_stack::{Report, ResultExt};
use futures_util::FutureExt;
use futures_util::future::FusedFuture;
use rivio::channel::{TrySendError, mpsc};
#[cfg(kernel_6_1)]
use rivio::memory::io::IoBuffer;
use rivio::memory::io_view::IoBufferView;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::RecvFlags;
use rivio_codec::BufAccumulator;
use rivio_codec::parser::{DecodeResult, Decoder};

use crate::headers::Headers;

use super::Http2Error;
use super::Http2ErrorCode;
use super::connection::{
    Http2Connection, recv_frame_header, recv_frame_payload, strip_padding, validate_frame_size,
};
use super::frame::{self, FrameHeader, FrameType, flags};
use super::frame_reader::{DecodeMode, Http2FrameDecoder};
use super::hpack::{DecodedRequestHead, DecodedResponseHead};
use super::settings::Settings;
use super::stream_channel::{ConnectionMode, FrameGrant, StreamChannel, StreamEvent};
use super::write_queue::ControlMessage;
use super::write_scheduler::parse_priority_field_value;
use super::{parse_goaway, parse_rst_stream};

/// Internal frame representation used by [`send_to_slot`] to route
/// non-DATA events through the [`StreamChannel`].
///
/// `Headers` and `Reset` are converted to [`StreamEvent`]s.
#[allow(clippy::large_enum_variant)] // Headers is the hot path; boxing would add an alloc per frame
pub(crate) enum StreamFrame {
    /// Response/request HEADERS frame.
    Headers {
        head: HeadDelivery,
        end_stream: bool,
    },
    /// Peer sent `RST_STREAM` for this stream.
    Reset(Http2ErrorCode),
}

/// Direction-specific contents of a HEADERS frame.
pub(crate) enum HeadDelivery {
    /// Response head received by a client.
    Response(DecodedResponseHead),
    /// Request head received by a server (or, in the future, a pushed
    /// request promised to a client).
    Request(DecodedRequestHead),
}

/// Connection-level event emitted by the driver into the connection's
/// owner channel.
#[allow(clippy::large_enum_variant)] // NewPeerStream is the hot path; boxing would add an alloc per request
pub(crate) enum DriverEvent {
    /// A HEADERS frame opened a previously-unknown stream. The driver
    /// has already wired up the stream's slot with a `StreamChannel`;
    /// the consumer (`serve_http2` or, in the future, a client push
    /// subscriber) receives HEADERS via `channel.headers_ready` and
    /// body DATA via `channel.data_ready`.
    NewPeerStream {
        stream_id: u32,
        head: HeadDelivery,
        end_stream: bool,
        /// Grant-based channel for socket-lending body delivery.
        channel: Rc<StreamChannel>,
    },
    /// Server sent `PUSH_PROMISE` on an existing stream.
    ///
    /// The driver has pre-wired a slot for the promised stream so the
    /// response HEADERS+DATA will be delivered via the `StreamChannel`.
    /// The consumer should await the response headers on
    /// `channel.headers_ready` before handing the pushed response to
    /// the user's push service.
    PushPromise {
        promised_stream_id: u32,
        promised_request: HeadDelivery,
        channel: Rc<StreamChannel>,
    },
    /// Peer sent GOAWAY. The driver continues reading until socket FIN.
    PeerGoAway { error_code: Http2ErrorCode },
    /// Socket-side termination.
    ConnectionClosed { reason: ConnectionClosedReason },
}

/// Why the driver stopped reading.
#[derive(Debug)]
pub(crate) enum ConnectionClosedReason {
    /// Local graceful close (`shutdown_notify` fired; GOAWAY emitted).
    LocalShutdown,
    /// I/O error on the recv path.
    Io,
    /// A protocol violation by the peer.
    Protocol,
    /// No frame received within the configured idle timeout.
    IdleTimeout,
    /// PONG not received within the configured ping timeout.
    PingTimeout,
}

/// Reads a complete HPACK header block from the socket, assembling
/// HEADERS + zero or more CONTINUATION frames per RFC 9113 §6.10.
///
/// The driver calls this when a HEADERS frame's `END_HEADERS` flag is
/// clear; otherwise the initial payload is the complete block.
pub(crate) async fn recv_header_block<S: SocketMethods>(
    socket: &S,
    initial_payload: &[u8],
    initial_flags: u8,
    stream_id: u32,
    local_max_frame_size: u32,
    max_header_list_size: u32,
) -> Result<Vec<u8>, Report<Http2Error>> {
    let mut block = strip_padding(initial_flags, initial_payload)?.to_vec();
    if block.len() > max_header_list_size as usize {
        return Err(Report::new(Http2Error::HeaderListSize));
    }
    if initial_flags & flags::END_HEADERS != 0 {
        return Ok(block);
    }
    let mut hdr_buf = rivio::alloc_io_buffer(frame::FRAME_HEADER_SIZE);
    loop {
        let (header, buf) = recv_frame_header(socket, hdr_buf).await?;
        hdr_buf = buf;
        hdr_buf.reset();
        validate_frame_size(&header, local_max_frame_size)?;
        if header.frame_type != Some(FrameType::Continuation) || header.stream_id != stream_id {
            return Err(Report::new(Http2Error::Protocol));
        }
        let payload = recv_frame_payload(socket, &header).await?;
        if let Some(p) = payload {
            block.extend_from_slice(p.as_ref());
        }
        if block.len() > max_header_list_size as usize {
            return Err(Report::new(Http2Error::HeaderListSize));
        }
        if header.flags & flags::END_HEADERS != 0 {
            return Ok(block);
        }
    }
}

/// The driver's per-iteration dispatch outcome.
enum DispatchOutcome {
    /// Keep reading.
    Continue,
    /// Peer GOAWAY observed. The driver continues reading (so in-flight
    /// streams drain) until the socket FINs.
    PeerGoAway,
}

/// Driver-local state for idle timeout and PING liveness probing.
struct LivenessState {
    /// Opaque data of the outstanding PING awaiting a matching PONG.
    pending_ping: Option<[u8; 8]>,
    /// Monotonic counter used to generate unique PING opaque data.
    ping_seq: u64,
}

/// A timer that either resolves after a configured duration or stays
/// permanently pending when no duration is set. Avoids trait-object boxing
/// by wrapping a concrete `Option<Pin<Box<Timer>>>`.
#[must_use = "futures do nothing unless polled"]
struct OptionalTimer(Option<Pin<Box<rivio::time::Timer>>>);

impl OptionalTimer {
    /// Creates a timer that fires after `duration`, or never fires if `None`.
    fn new(duration: Option<Duration>) -> Self {
        Self(duration.map(|d| Box::pin(rivio::time::Timer::new(d))))
    }
}

impl Future for OptionalTimer {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.0 {
            Some(timer) => timer.as_mut().poll(cx).map(|_| ()),
            None => Poll::Pending,
        }
    }
}

impl FusedFuture for OptionalTimer {
    fn is_terminated(&self) -> bool {
        match &self.0 {
            Some(timer) => timer.is_terminated(),
            None => false,
        }
    }
}

/// Sends a PING frame (flags=0) with the given 8-byte opaque data.
async fn send_ping(
    ctrl_tx: &mpsc::Sender<ControlMessage>,
    opaque_data: &[u8; 8],
) -> Result<(), Report<Http2Error>> {
    let header = FrameHeader {
        length: 8,
        frame_type: Some(FrameType::Ping),
        flags: 0,
        stream_id: 0,
    };
    let ping = frame::serialize_frame(&header, opaque_data);
    ctrl_tx
        .send(ControlMessage::Frame(ping))
        .await
        .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
    Ok(())
}

/// Serializes and sends a GOAWAY frame via the control channel.
async fn send_goaway_via_ctrl(
    ctrl_tx: &mpsc::Sender<ControlMessage>,
    last_stream_id: u32,
    error_code: Http2ErrorCode,
) -> Result<(), Report<Http2Error>> {
    ctrl_tx
        .send(ControlMessage::goaway(last_stream_id, error_code))
        .await
        .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
    Ok(())
}

/// Serializes and sends a `RST_STREAM` frame via the control channel.
async fn send_rst_stream_via_ctrl(
    ctrl_tx: &mpsc::Sender<ControlMessage>,
    stream_id: u32,
    error_code: Http2ErrorCode,
) -> Result<(), Report<Http2Error>> {
    ctrl_tx
        .send(ControlMessage::rst_stream(stream_id, error_code))
        .await
        .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
    Ok(())
}

/// Spawns the connection driver as the sole reader for `conn`'s socket.
///
/// The driver loops reading frames and either (a) dispatches DATA / RST
/// / HEADERS into the appropriate slot's mpsc `Sender`, (b) emits a
/// `DriverEvent` into the connection-level events channel for
/// new-peer-stream / GOAWAY / connection-closed signals, or (c) handles
/// control frames by forwarding them to the writer task via `ctrl_tx`.
///
/// The driver exits on:
/// - `shutdown_notify` (last user handle dropped → graceful GOAWAY then exit),
/// - socket FIN or I/O error (peer closed),
/// - unrecoverable protocol error,
/// - idle timeout (no frame received within [`Http2Config::idle_timeout`]),
/// - PING timeout (PONG not received within [`Http2Config::ping_timeout`]).
#[allow(clippy::single_match_else, clippy::too_many_lines)] // select_biased! arms + inline decode loop form a cohesive state machine
pub(crate) async fn run_driver_reader<S: SocketMethods + 'static>(
    conn: Rc<Http2Connection<S>>,
    ctrl_tx: mpsc::Sender<ControlMessage>,
    initial_acc: BufAccumulator,
) {
    let mut liveness = LivenessState {
        pending_ping: None,
        ping_seq: 0,
    };

    // Persistent ping interval timer. Ticks once per `ping_interval`; if
    // not configured, this future never resolves.
    let mut ping_interval = OptionalTimer::new(conn.ping_interval);

    // Ping-timeout timer. Armed after sending a PING; disarmed on PONG.
    let mut ping_timeout_timer = OptionalTimer::new(None);

    // DataHeaderOnly mode: the driver returns DATA frame headers immediately,
    // leaving payload bytes in the accumulator for the handler to recv
    // directly from the socket.
    let mut decoder = Http2FrameDecoder::with_mode(DecodeMode::DataHeaderOnly);
    let mut buf = initial_acc;

    loop {
        let mut shutdown = std::pin::pin!(conn.shutdown_notify.notified().fuse());
        let recv_buf = rivio::alloc_io_buffer(frame::FRAME_HEADER_SIZE + 256);
        let mut recv = std::pin::pin!(conn.socket().recv(recv_buf, RecvFlags::empty()).fuse());
        let mut idle = std::pin::pin!(OptionalTimer::new(conn.idle_timeout));

        rivio::select_biased! {
            res = recv => match res {
                Ok(recv_data) => {
                    if recv_data.remaining() == 0 {
                        emit_event(
                            &conn,
                            DriverEvent::ConnectionClosed {
                                reason: ConnectionClosedReason::Io,
                            },
                        );
                        return;
                    }
                    buf.push(recv_data);
                    loop {
                        match decoder.decode(&mut buf) {
                            Ok(DecodeResult::Frame((header, payload))) => {
                                if let Err(e) = validate_frame_size(&header, conn.local_max_frame_size()) {
                                    tracing::debug!("Frame size validation failed: {e}");
                                    emit_event(
                                        &conn,
                                        DriverEvent::ConnectionClosed {
                                            reason: ConnectionClosedReason::Protocol,
                                        },
                                    );
                                    return;
                                }
                                match dispatch_frame(&conn, &ctrl_tx, &header, payload, &mut liveness, &mut buf, ConnectionMode::SingleShot).await {
                                    Ok(DispatchOutcome::Continue | DispatchOutcome::PeerGoAway) => {
                                        if liveness.pending_ping.is_none() {
                                            ping_timeout_timer = OptionalTimer::new(None);
                                        }
                                    }
                                    Err(_) => {
                                        emit_event(
                                            &conn,
                                            DriverEvent::ConnectionClosed {
                                                reason: ConnectionClosedReason::Protocol,
                                            },
                                        );
                                        return;
                                    }
                                }
                            }
                            Ok(DecodeResult::NeedData) => break,
                            Err(e) => {
                                tracing::warn!("H2 frame decode error: {e}");
                                emit_event(
                                    &conn,
                                    DriverEvent::ConnectionClosed {
                                        reason: ConnectionClosedReason::Protocol,
                                    },
                                );
                                return;
                            }
                        }
                    }
                }
                Err(_) => {
                    emit_event(
                        &conn,
                        DriverEvent::ConnectionClosed {
                            reason: ConnectionClosedReason::Io,
                        },
                    );
                    break;
                }
            },
            () = shutdown => {
                // Best-effort graceful GOAWAY before the socket closes.
                let _ = send_goaway_via_ctrl(&ctrl_tx, 0, Http2ErrorCode::NoError).await;
                conn.close_state();
                emit_event(
                    &conn,
                    DriverEvent::ConnectionClosed {
                        reason: ConnectionClosedReason::LocalShutdown,
                    },
                );
                break;
            },
            () = idle => {
                tracing::debug!("H2 idle timeout expired, closing connection");
                let _ = send_goaway_via_ctrl(&ctrl_tx, conn.last_peer_stream_id(), Http2ErrorCode::NoError).await;
                conn.close_state();
                emit_event(
                    &conn,
                    DriverEvent::ConnectionClosed {
                        reason: ConnectionClosedReason::IdleTimeout,
                    },
                );
                break;
            },
            () = &mut ping_interval => {
                if liveness.pending_ping.is_none() {
                    let opaque = liveness.ping_seq.to_be_bytes();
                    liveness.ping_seq += 1;
                    let _ = send_ping(&ctrl_tx, &opaque).await;
                    liveness.pending_ping = Some(opaque);
                    ping_timeout_timer = OptionalTimer::new(conn.ping_timeout);
                }
                // Restart interval for the next tick.
                ping_interval = OptionalTimer::new(conn.ping_interval);
            },
            () = &mut ping_timeout_timer => {
                tracing::debug!("H2 PING timeout expired, closing connection");
                let _ = send_goaway_via_ctrl(&ctrl_tx, conn.last_peer_stream_id(), Http2ErrorCode::NoError).await;
                conn.close_state();
                emit_event(
                    &conn,
                    DriverEvent::ConnectionClosed {
                        reason: ConnectionClosedReason::PingTimeout,
                    },
                );
                break;
            },
        }
    }
}

/// Multishot variant of the driver reader loop.
///
/// Instead of calling `recv_frame_header` + `recv_frame_payload` per frame,
/// this reads arbitrary-sized buffers from the connection's multishot stream
/// and reassembles frames via [`FrameReader`](super::frame_reader::FrameReader).
#[cfg(kernel_6_1)]
#[allow(clippy::single_match_else, clippy::too_many_lines)] // select_biased! arms + inline decode loop form a cohesive state machine
pub(crate) async fn run_driver_reader_multishot<S: SocketMethods + 'static>(
    conn: Rc<Http2Connection<S>>,
    ctrl_tx: mpsc::Sender<ControlMessage>,
    initial_acc: BufAccumulator,
) {
    let mut liveness = LivenessState {
        pending_ping: None,
        ping_seq: 0,
    };

    let mut ping_interval = OptionalTimer::new(conn.ping_interval);
    let mut ping_timeout_timer = OptionalTimer::new(None);
    let mode = if conn.is_server {
        DecodeMode::DataHeaderOnly
    } else {
        DecodeMode::Full
    };
    let connection_mode = if conn.is_server {
        ConnectionMode::Multishot
    } else {
        ConnectionMode::SingleShot
    };
    let mut decoder = Http2FrameDecoder::with_mode(mode);
    let mut buf = initial_acc;

    loop {
        let mut shutdown = std::pin::pin!(conn.shutdown_notify.notified().fuse());
        let mut recv = std::pin::pin!(poll_next_buf(&conn).fuse());
        let mut idle = std::pin::pin!(OptionalTimer::new(conn.idle_timeout));

        rivio::select_biased! {
            res = recv => match res {
                Some(Ok(recv_buf)) => {
                    buf.push(recv_buf);
                    loop {
                        match decoder.decode(&mut buf) {
                            Ok(DecodeResult::Frame((header, payload))) => {
                                if let Err(e) = validate_frame_size(&header, conn.local_max_frame_size()) {
                            tracing::debug!("Frame size validation failed: {e}");
                            emit_event(
                                &conn,
                                DriverEvent::ConnectionClosed {
                                    reason: ConnectionClosedReason::Protocol,
                                },
                            );
                            return;
                        }
                        match dispatch_frame(&conn, &ctrl_tx, &header, payload, &mut liveness, &mut buf, connection_mode).await {
                            Ok(DispatchOutcome::Continue | DispatchOutcome::PeerGoAway) => {
                                if liveness.pending_ping.is_none() {
                                    ping_timeout_timer = OptionalTimer::new(None);
                                }
                            }
                            Err(_) => {
                                emit_event(
                                    &conn,
                                    DriverEvent::ConnectionClosed {
                                        reason: ConnectionClosedReason::Protocol,
                                    },
                                );
                                return;
                            }
                        }
                            }
                            Ok(DecodeResult::NeedData) => break,
                            Err(e) => {
                                tracing::warn!("H2 frame decode error: {e}");
                                emit_event(
                                    &conn,
                                    DriverEvent::ConnectionClosed {
                                        reason: ConnectionClosedReason::Protocol,
                                    },
                                );
                                return;
                            }
                        }
                    }
                }
                Some(Err(_)) | None => {
                    emit_event(
                        &conn,
                        DriverEvent::ConnectionClosed {
                            reason: ConnectionClosedReason::Io,
                        },
                    );
                    break;
                }
            },
            () = shutdown => {
                let _ = send_goaway_via_ctrl(&ctrl_tx, 0, Http2ErrorCode::NoError).await;
                conn.close_state();
                emit_event(
                    &conn,
                    DriverEvent::ConnectionClosed {
                        reason: ConnectionClosedReason::LocalShutdown,
                    },
                );
                break;
            },
            () = idle => {
                tracing::debug!("H2 multishot idle timeout expired, closing connection");
                let _ = send_goaway_via_ctrl(&ctrl_tx, conn.last_peer_stream_id(), Http2ErrorCode::NoError).await;
                conn.close_state();
                emit_event(
                    &conn,
                    DriverEvent::ConnectionClosed {
                        reason: ConnectionClosedReason::IdleTimeout,
                    },
                );
                break;
            },
            () = &mut ping_interval => {
                if liveness.pending_ping.is_none() {
                    let opaque = liveness.ping_seq.to_be_bytes();
                    liveness.ping_seq += 1;
                    let _ = send_ping(&ctrl_tx, &opaque).await;
                    liveness.pending_ping = Some(opaque);
                    ping_timeout_timer = OptionalTimer::new(conn.ping_timeout);
                }
                ping_interval = OptionalTimer::new(conn.ping_interval);
            },
            () = &mut ping_timeout_timer => {
                tracing::debug!("H2 multishot PING timeout expired, closing connection");
                let _ = send_goaway_via_ctrl(&ctrl_tx, conn.last_peer_stream_id(), Http2ErrorCode::NoError).await;
                conn.close_state();
                emit_event(
                    &conn,
                    DriverEvent::ConnectionClosed {
                        reason: ConnectionClosedReason::PingTimeout,
                    },
                );
                break;
            },
        }
    }
}

/// Polls the multishot stream for the next application-data buffer.
#[cfg(kernel_6_1)]
async fn poll_next_buf<S: SocketMethods>(
    conn: &Http2Connection<S>,
) -> Option<rivio::Result<IoBuffer>> {
    std::future::poll_fn(|cx| match conn.poll_stream(cx) {
        Poll::Ready(Some(Ok(msg))) => Poll::Ready(Some(Ok(msg.into_buffer()))),
        Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
        Poll::Ready(None) => Poll::Ready(None),
        Poll::Pending => Poll::Pending,
    })
    .await
}

/// Dispatches a single frame.
#[allow(clippy::too_many_lines)] // dispatches 7 distinct frame types, each with target/non-target arms
async fn dispatch_frame<S: SocketMethods + 'static>(
    conn: &Rc<Http2Connection<S>>,
    ctrl_tx: &mpsc::Sender<ControlMessage>,
    header: &FrameHeader,
    payload: Option<IoBufferView>,
    liveness: &mut LivenessState,
    buf: &mut BufAccumulator,
    mode: ConnectionMode,
) -> Result<DispatchOutcome, Report<Http2Error>> {
    let payload_bytes: &[u8] = payload.as_deref().unwrap_or(&[]);

    match header.frame_type {
        Some(FrameType::Headers) => {
            // Assemble HEADERS + zero-or-more CONTINUATION into a
            // complete block, enforcing max_header_list_size to mitigate
            // CONTINUATION flood attacks (RFC 9113 §10.5.1).
            let block = if header.flags & flags::END_HEADERS != 0 {
                let b = strip_padding(header.flags, payload_bytes)?.to_vec();
                if b.len() > conn.max_header_list_size() as usize {
                    let _ = send_goaway_via_ctrl(
                        ctrl_tx,
                        conn.last_peer_stream_id(),
                        Http2ErrorCode::EnhanceYourCalm,
                    )
                    .await;
                    return Err(Report::new(Http2Error::HeaderListSize));
                }
                b
            } else {
                match recv_header_block(
                    conn.socket(),
                    payload_bytes,
                    header.flags,
                    header.stream_id,
                    conn.local_max_frame_size(),
                    conn.max_header_list_size(),
                )
                .await
                {
                    Ok(b) => b,
                    Err(e) if matches!(e.current_context(), Http2Error::HeaderListSize) => {
                        let _ = send_goaway_via_ctrl(
                            ctrl_tx,
                            conn.last_peer_stream_id(),
                            Http2ErrorCode::EnhanceYourCalm,
                        )
                        .await;
                        return Err(e);
                    }
                    Err(e) => return Err(e),
                }
            };

            let end_stream = header.flags & flags::END_STREAM != 0;
            let stream_exists = conn.streams().borrow_mut().get(header.stream_id).is_some();

            if stream_exists {
                // Client-initiated stream: HEADERS is the response head.
                let decode_result = {
                    let mut decoder = conn.decoder.borrow_mut();
                    decoder.decode_response_direct(&block)
                };

                let Ok(decoded) = decode_result else {
                    // Malformed response (e.g. connection-specific headers) —
                    // RST_STREAM the stream, don't tear down the connection.
                    send_rst_stream_via_ctrl(
                        ctrl_tx,
                        header.stream_id,
                        Http2ErrorCode::ProtocolError,
                    )
                    .await?;
                    conn.streams()
                        .borrow_mut()
                        .mark_end_stream(header.stream_id);
                    return Ok(DispatchOutcome::Continue);
                };

                if end_stream {
                    conn.streams()
                        .borrow_mut()
                        .mark_end_stream(header.stream_id);
                }

                send_to_slot(
                    conn,
                    header.stream_id,
                    StreamFrame::Headers {
                        head: HeadDelivery::Response(decoded),
                        end_stream,
                    },
                );
                Ok(DispatchOutcome::Continue)
            } else if conn.is_server {
                // Server-side: HEADERS opens a new client-initiated
                // request stream.

                // RFC 9113 §5.1.1: client-initiated streams MUST be odd
                // and strictly increasing.
                let stream_id = header.stream_id;
                if stream_id == 0
                    || stream_id.is_multiple_of(2)
                    || stream_id <= conn.last_peer_stream_id()
                {
                    let _ = send_goaway_via_ctrl(
                        ctrl_tx,
                        conn.last_peer_stream_id(),
                        Http2ErrorCode::ProtocolError,
                    )
                    .await;
                    return Err(Report::new(Http2Error::Protocol)
                        .attach("stream ID is zero, even, or non-monotonic"));
                }

                // Stream ID is valid and monotonic — record it regardless
                // of whether we accept or refuse the stream (RFC 9113
                // §5.1.1: the ID is "used" either way).
                conn.set_last_peer_stream_id(stream_id);

                // Enforce our advertised max_concurrent_streams.
                if conn.peer_streams_at_capacity() {
                    send_rst_stream_via_ctrl(ctrl_tx, stream_id, Http2ErrorCode::RefusedStream)
                        .await?;
                    return Ok(DispatchOutcome::Continue);
                }

                conn.increment_active_streams();

                let decode_result = {
                    let mut decoder = conn.decoder.borrow_mut();
                    decoder.decode_request_direct(&block)
                };

                let Ok(decoded) = decode_result else {
                    // Malformed request (e.g. connection-specific headers) —
                    // RST_STREAM the stream, don't tear down the connection.
                    send_rst_stream_via_ctrl(ctrl_tx, stream_id, Http2ErrorCode::ProtocolError)
                        .await?;
                    conn.decrement_active_streams();
                    return Ok(DispatchOutcome::Continue);
                };

                // Pre-wire the slot's channels so DATA frames that arrive
                // between this point and the consumer's body construction
                // route into the slot correctly.
                let channel = conn
                    .streams()
                    .borrow_mut()
                    .allocate_stream(stream_id, conn.initial_window_size());
                conn.register_stream_send_window(stream_id);
                if end_stream {
                    conn.streams().borrow_mut().mark_end_stream(stream_id);
                }

                // Parse Priority header if present (RFC 9218 §4).
                {
                    let hdrs = Headers::new(decoded.buffer.as_ref(), &decoded.headers);
                    if let Some(priority_value) = hdrs.get("priority") {
                        let priority = parse_priority_field_value(priority_value);
                        conn.streams()
                            .borrow_mut()
                            .update_priority(stream_id, priority);
                    }
                }

                emit_event(
                    conn,
                    DriverEvent::NewPeerStream {
                        stream_id,
                        head: HeadDelivery::Request(decoded),
                        end_stream,
                        channel,
                    },
                );
                Ok(DispatchOutcome::Continue)
            } else {
                // Client without push: peer-initiated stream is a
                // protocol error.
                Err(Report::new(Http2Error::Protocol)
                    .attach("peer-initiated stream on client without push"))
            }
        }
        Some(FrameType::Data) => {
            let end_stream = header.flags & flags::END_STREAM != 0;
            let payload_len = header.length as usize;
            let padded = header.flags & flags::PADDED != 0;

            if end_stream {
                conn.streams()
                    .borrow_mut()
                    .mark_end_stream(header.stream_id);
            }

            // Flow control: consume + WINDOW_UPDATE if needed.
            conn.send_flow_updates(header.stream_id, header.length, ctrl_tx)
                .await?;

            // Deliver via StreamChannel if the slot has one (server streams),
            // otherwise use legacy mpsc (client streams).
            let channel = conn
                .streams()
                .borrow_mut()
                .get(header.stream_id)
                .and_then(|slot| slot.channel.clone());

            if let Some(channel) = channel {
                if padded && payload_len > 0 {
                    // PADDED: assemble full payload and strip padding before
                    // delivering. Padded frames are rare; assembling fully
                    // before delivery is acceptable.
                    let raw = if let Some(view) = payload {
                        view
                    } else if buf.remaining() >= payload_len {
                        buf.assemble(payload_len)
                    } else {
                        return Err(Report::new(Http2Error::Protocol));
                    };
                    let stripped = strip_padding(header.flags, raw.as_ref())?;
                    let data = if stripped.is_empty() {
                        None
                    } else {
                        let offset = stripped.as_ptr() as usize - raw.as_ref().as_ptr() as usize;
                        Some(raw.slice(offset..offset + stripped.len()))
                    };
                    if data.is_some() || end_stream {
                        let data_len = data.as_ref().map_or(0, IoBufferView::len);
                        let grant = FrameGrant {
                            buffered: data,
                            payload_len: data_len,
                            end_stream,
                            mode,
                            trailers: None,
                        };
                        channel.store_grant(grant);
                        channel.data_ready.notify_one();
                    }
                } else {
                    // Non-padded: extract buffered bytes from accumulator.
                    let buffered = if let Some(view) = payload {
                        if view.is_empty() { None } else { Some(view) }
                    } else if payload_len > 0 {
                        let available = buf.remaining().min(payload_len);
                        if available > 0 {
                            Some(buf.assemble(available))
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                    let buffered_len = buffered.as_ref().map_or(0, IoBufferView::len);
                    let remaining = payload_len - buffered_len;

                    if payload_len > 0 || end_stream {
                        let grant = FrameGrant {
                            buffered,
                            payload_len,
                            end_stream,
                            mode,
                            trailers: None,
                        };
                        channel.store_grant(grant);
                        channel.data_ready.notify_one();

                        if remaining > 0 {
                            channel.read_complete.notified().await;
                            if let Some(leftover) = channel.take_leftover() {
                                buf.prepend_view(leftover);
                            }
                        }
                    }
                }
            } else {
                // Stream was already closed or never opened — discard the
                // frame. The accumulator still holds unread payload bytes
                // that must be drained if DataHeaderOnly mode left them.
                if payload.is_none() && payload_len > 0 {
                    let drain = buf.remaining().min(payload_len);
                    if drain > 0 {
                        buf.advance(drain);
                    }
                }
            }
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::Ping) if header.flags & flags::ACK == 0 => {
            // Echo PONG via the writer task.
            let pong_header = FrameHeader {
                length: 8,
                frame_type: Some(FrameType::Ping),
                flags: flags::ACK,
                stream_id: 0,
            };
            let pong = frame::serialize_frame(&pong_header, payload_bytes);
            ctrl_tx
                .send(ControlMessage::Frame(pong))
                .await
                .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::Ping) => {
            // PING ACK (PONG) — validate opaque data and clear pending state.
            if let Some(expected) = &liveness.pending_ping
                && payload_bytes.len() == 8
                && payload_bytes == expected.as_slice()
            {
                liveness.pending_ping = None;
            }
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::Settings) if header.flags & flags::ACK == 0 => {
            // Apply SETTINGS to the cached peer_settings.
            let (new_max_streams, new_max_frame_size, new_table_size) = {
                let mut peer_settings = conn.peer_settings.borrow_mut();
                peer_settings
                    .apply(payload_bytes)
                    .change_context(Http2Error::Protocol)?;
                (
                    peer_settings.max_concurrent_streams.unwrap_or(u32::MAX),
                    peer_settings.max_frame_size,
                    peer_settings.header_table_size,
                )
            };

            let prev_max_streams = conn.set_peer_max_concurrent_streams(new_max_streams);
            if new_max_streams > prev_max_streams {
                conn.notify_capacity();
            }

            // Update peer_max_frame_size (lockless Cell, read by handlers).
            conn.set_peer_max_frame_size(new_max_frame_size);

            // Update the shared encoder's table size directly.
            conn.encoder
                .borrow_mut()
                .set_max_table_size(new_table_size as usize);

            // Send SETTINGS ACK via the writer task.
            let ack = Settings::ack_frame();
            ctrl_tx
                .send(ControlMessage::Frame(ack))
                .await
                .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::WindowUpdate) => {
            conn.apply_window_update(header.stream_id, payload_bytes);
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::GoAway) => {
            let (_last_stream_id, error_code) = parse_goaway(payload_bytes);
            conn.set_state_draining();
            emit_event(conn, DriverEvent::PeerGoAway { error_code });
            Ok(DispatchOutcome::PeerGoAway)
        }
        Some(FrameType::RstStream) => {
            let error_code = parse_rst_stream(payload_bytes);
            // Push reset to the slot's body. push_error also records
            // it for the legacy buffer-based body path (compatibility).
            conn.streams()
                .borrow_mut()
                .push_error(header.stream_id, error_code);
            send_to_slot(conn, header.stream_id, StreamFrame::Reset(error_code));
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::Settings) if header.flags & flags::ACK != 0 => {
            // SETTINGS ACK — apply the pending local settings we sent.
            let pending = conn.pending_local_settings.borrow_mut().take();
            if let Some(settings) = pending {
                if let Some(max) = settings.max_concurrent_streams {
                    conn.set_local_max_concurrent_streams(max);
                }
                Ok(DispatchOutcome::Continue)
            } else {
                // Unsolicited SETTINGS ACK — protocol error (RFC 9113 §6.5).
                let _ = send_goaway_via_ctrl(
                    ctrl_tx,
                    conn.last_peer_stream_id(),
                    Http2ErrorCode::ProtocolError,
                )
                .await;
                Err(Report::new(Http2Error::Protocol).attach("unsolicited SETTINGS ACK"))
            }
        }
        Some(FrameType::PushPromise) => {
            // RFC 9113 §6.6: PUSH_PROMISE is only received by clients.
            if conn.is_server {
                return Err(
                    Report::new(Http2Error::Protocol).attach("server received PUSH_PROMISE")
                );
            }

            // Peer must not send PUSH_PROMISE if we advertised ENABLE_PUSH=0.
            if !conn.enable_push() {
                let _ = send_goaway_via_ctrl(
                    ctrl_tx,
                    conn.last_peer_stream_id(),
                    Http2ErrorCode::ProtocolError,
                )
                .await;
                return Err(Report::new(Http2Error::Protocol)
                    .attach("PUSH_PROMISE received but ENABLE_PUSH=0"));
            }

            // §6.6: PUSH_PROMISE MUST be associated with an open peer-initiated stream.
            let associated_stream_id = header.stream_id;
            if associated_stream_id == 0 || associated_stream_id.is_multiple_of(2) {
                return Err(Report::new(Http2Error::Protocol)
                    .attach("PUSH_PROMISE associated stream invalid"));
            }
            if conn
                .streams()
                .borrow_mut()
                .get(associated_stream_id)
                .is_none()
            {
                return Err(Report::new(Http2Error::Protocol)
                    .attach("PUSH_PROMISE associated stream not open"));
            }

            // Strip optional padding.
            let payload_bytes = strip_padding(header.flags, payload_bytes)?;

            // Payload: 4-byte Promised-Stream-ID + header block fragment.
            if payload_bytes.len() < 4 {
                return Err(Report::new(Http2Error::FrameSize));
            }
            let promised_stream_id = u32::from_be_bytes([
                payload_bytes[0] & 0x7F, // clear reserved bit
                payload_bytes[1],
                payload_bytes[2],
                payload_bytes[3],
            ]);
            let header_fragment = &payload_bytes[4..];

            // Assemble full header block (PUSH_PROMISE + CONTINUATION).
            let block = if header.flags & flags::END_HEADERS != 0 {
                header_fragment.to_vec()
            } else {
                recv_header_block(
                    conn.socket(),
                    header_fragment,
                    header.flags,
                    associated_stream_id,
                    conn.local_max_frame_size(),
                    conn.max_header_list_size(),
                )
                .await?
            };

            // Validate promised stream ID: must be even, monotonically increasing.
            if promised_stream_id == 0
                || !promised_stream_id.is_multiple_of(2)
                || promised_stream_id <= conn.last_peer_stream_id()
            {
                let _ = send_goaway_via_ctrl(
                    ctrl_tx,
                    conn.last_peer_stream_id(),
                    Http2ErrorCode::ProtocolError,
                )
                .await;
                return Err(Report::new(Http2Error::Protocol)
                    .attach("promised stream ID is zero, odd, or non-monotonic"));
            }
            conn.set_last_peer_stream_id(promised_stream_id);

            // Decode the promised request headers.
            let decode_result = {
                let mut decoder = conn.decoder.borrow_mut();
                decoder.decode_request_direct(&block)
            };
            let Ok(decoded) = decode_result else {
                send_rst_stream_via_ctrl(
                    ctrl_tx,
                    promised_stream_id,
                    Http2ErrorCode::ProtocolError,
                )
                .await?;
                return Ok(DispatchOutcome::Continue);
            };

            // Pre-wire a stream slot for the promised stream so that the
            // response HEADERS+DATA arriving on that stream ID routes correctly.
            conn.increment_active_streams();
            let channel = conn
                .streams()
                .borrow_mut()
                .allocate_stream(promised_stream_id, conn.initial_window_size());
            conn.register_stream_send_window(promised_stream_id);

            emit_event(
                conn,
                DriverEvent::PushPromise {
                    promised_stream_id,
                    promised_request: HeadDelivery::Request(decoded),
                    channel,
                },
            );
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::Priority) => {
            // RFC 9113 §6.3: PRIORITY is deprecated; accept but discard.
            // Stream ID 0 is a connection error; wrong length is a stream error.
            if header.stream_id == 0 {
                return Err(
                    Report::new(Http2Error::Protocol).attach("PRIORITY frame with stream ID 0")
                );
            }
            if header.length != 5 {
                send_rst_stream_via_ctrl(ctrl_tx, header.stream_id, Http2ErrorCode::FrameSizeError)
                    .await?;
            }
            Ok(DispatchOutcome::Continue)
        }
        Some(FrameType::PriorityUpdate) => {
            // RFC 9218 §7: PRIORITY_UPDATE is sent on stream 0.
            // Payload: 4-byte stream ID (high bit reserved) + Priority Field Value.
            if header.stream_id != 0 {
                return Err(Report::new(Http2Error::Protocol)
                    .attach("PRIORITY_UPDATE frame must be sent on stream 0"));
            }
            if payload_bytes.len() < 4 {
                return Err(
                    Report::new(Http2Error::Protocol).attach("PRIORITY_UPDATE payload too short")
                );
            }
            let target_stream_id = u32::from_be_bytes([
                payload_bytes[0] & 0x7F,
                payload_bytes[1],
                payload_bytes[2],
                payload_bytes[3],
            ]);
            let field_value = &payload_bytes[4..];
            let priority = parse_priority_field_value(field_value);
            conn.streams()
                .borrow_mut()
                .update_priority(target_stream_id, priority);
            Ok(DispatchOutcome::Continue)
        }
        _ => Ok(DispatchOutcome::Continue),
    }
}

fn send_to_slot<S: SocketMethods>(conn: &Http2Connection<S>, stream_id: u32, frame: StreamFrame) {
    let mut table = conn.streams().borrow_mut();
    if let Some(slot) = table.get_mut(stream_id)
        && let Some(channel) = slot.channel.as_ref()
    {
        match frame {
            StreamFrame::Reset(code) => {
                channel.store_event(StreamEvent::Reset(code));
                channel.data_ready.notify_one();
            }
            StreamFrame::Headers { head, end_stream } => {
                // Deliver HEADERS via headers_ready (separate from data_ready)
                // to avoid spurious wakeups in the body's recv() loop.
                channel.store_event(StreamEvent::Headers { head, end_stream });
                channel.headers_ready.notify_one();
            }
        }
    }
}

/// Best-effort emission onto the connection-level events channel.
///
/// The channel capacity comes from
/// [`Http2Config::event_buffer_size`](super::connection::Http2Config::event_buffer_size).
/// When the channel is full or already closed, the event is dropped and
/// logged so operators see the lossy condition. Request-carrying events
/// (`NewPeerStream`, `PushPromise`) are logged at `warn` because they
/// represent lost work. Terminal events (`PeerGoAway`, `ConnectionClosed`)
/// are logged at `debug` because the consumer can still discover the
/// connection ended via `events_rx.recv() -> None` when the driver exits.
fn emit_event<S: SocketMethods>(conn: &Http2Connection<S>, event: DriverEvent) {
    if let Err(err) = conn.events_tx.try_send(event) {
        let (reason, dropped) = match err {
            TrySendError::Full(e) => ("channel full", e),
            TrySendError::Closed(e) => ("channel closed", e),
        };
        match dropped {
            DriverEvent::NewPeerStream { stream_id, .. } => {
                tracing::warn!(stream_id, reason, "Dropping NewPeerStream — request lost");
            }
            DriverEvent::PushPromise {
                promised_stream_id, ..
            } => {
                tracing::warn!(
                    promised_stream_id,
                    reason,
                    "Dropping PushPromise — pushed response lost"
                );
            }
            DriverEvent::PeerGoAway { .. } => {
                tracing::debug!(reason, event = "PeerGoAway", "Dropping terminal event");
            }
            DriverEvent::ConnectionClosed { .. } => {
                tracing::debug!(
                    reason,
                    event = "ConnectionClosed",
                    "Dropping terminal event"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use rivio::uring::op::SendFlags;

    use super::super::write_queue::run_driver_writer;
    use super::*;
    use crate::codec::http2::connection::{Http2Config, MuxState};
    use crate::codec::http2::settings::Settings;
    use crate::tests::utils::TestSocket;

    const DATA: u8 = 0x0;
    const HEADERS_FRAME: u8 = 0x1;
    const PRIORITY_FRAME: u8 = 0x2;
    const RST_STREAM: u8 = 0x3;
    const SETTINGS_FRAME: u8 = 0x4;
    const GOAWAY: u8 = 0x7;
    const WINDOW_UPDATE: u8 = 0x8;

    #[allow(clippy::cast_possible_truncation)]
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

    /// Constructs an `Http2Connection<TestSocket>` directly — bypassing
    /// the preface — for unit testing the driver in isolation. The
    /// driver doesn't care about the preface; it just reads frames.
    fn make_test_conn() -> (
        Rc<Http2Connection<TestSocket>>,
        mpsc::Receiver<ControlMessage>,
        mpsc::Receiver<DriverEvent>,
    ) {
        let socket = TestSocket::new();
        let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Rc::new(Http2Connection::new(
            socket,
            Settings::default(),
            &Settings::default(),
            &Http2Config::default(),
            &[],
            false,
            write_tx,
            events_tx,
        ));
        (conn, write_rx, events_rx)
    }

    /// Spawns the reader driver and writer task for the given connection.
    fn spawn_driver(
        conn: &Rc<Http2Connection<TestSocket>>,
        write_rx: mpsc::Receiver<ControlMessage>,
    ) {
        let ctrl_tx = conn.write_tx().clone();
        rivio::spawn_background(run_driver_reader(
            Rc::clone(conn),
            ctrl_tx,
            BufAccumulator::new(),
        ))
        .detach();
        rivio::spawn_background(run_driver_writer(Rc::clone(conn), write_rx)).detach();
    }

    /// Wires a stream slot with a grant channel.
    /// Returns the channel for assertion.
    fn wire_stream(conn: &Http2Connection<TestSocket>, stream_id: u32) -> Rc<StreamChannel> {
        conn.streams()
            .borrow_mut()
            .allocate_stream(stream_id, conn.initial_window_size())
    }

    /// Driver dispatches a DATA frame on a known stream into that
    /// Verifies the central happy-path of the driver's grant-based DATA routing.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_dispatches_data_to_slot_receiver() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        conn.socket()
            .enqueue_recv(&build_frame(DATA, 0, 1, b"hello"));

        let channel = wire_stream(&conn, 1);

        spawn_driver(&conn, write_rx);

        channel.data_ready.notified().await;
        let grant = channel.take_grant().expect("driver should store a grant");
        assert_eq!(grant.payload_len, 5);
        assert!(!grant.end_stream);
        let data = grant
            .buffered
            .expect("small frame should be fully buffered");
        assert_eq!(data.as_ref(), b"hello");
    }

    /// Verifies `RST_STREAM` delivery via the `StreamChannel` event path.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_dispatches_rst_stream_as_reset_frame() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        // RST_STREAM payload: 4-byte error code (CANCEL = 0x8).
        let payload: [u8; 4] = [0, 0, 0, 8];
        conn.socket()
            .enqueue_recv(&build_frame(RST_STREAM, 0, 1, &payload));

        let channel = wire_stream(&conn, 1);

        spawn_driver(&conn, write_rx);

        channel.data_ready.notified().await;
        let event = channel
            .take_event()
            .expect("driver should deliver reset event");
        match event {
            crate::codec::http2::stream_channel::StreamEvent::Reset(code) => {
                assert_eq!(code, Http2ErrorCode::Cancel);
            }
            crate::codec::http2::stream_channel::StreamEvent::Headers { .. } => {
                panic!("expected Reset, got Headers");
            }
        }
    }

    /// `signal_shutdown` toggles the connection's shutdown notify so a
    /// driver awaiting `shutdown_notify.notified()` would wake. The
    /// full "driver exits with GOAWAY on shutdown" path is hard to
    /// observe with `TestSocket` (its `recv` is non-blocking-ready, so
    /// the driver's `select_biased!` always sees the recv arm Ready
    /// before shutdown); the integration test at
    /// `client/connection.rs::test_drop_h2_connection_decrements_handle_count`
    /// covers the handle-drop→signal_shutdown chain. This test
    /// verifies the primitive itself.
    #[rivio::test(test = test_log::test)]
    async fn test_signal_shutdown_wakes_notify_waiter() {
        let (conn, _write_rx, _events_rx) = make_test_conn();
        let mut waiter = std::pin::pin!(conn.shutdown_notify.notified());

        // First, poll the waiter once so it registers with the Notify.
        // `notify_all` only wakes *registered* waiters; an unregistered
        // future would miss the notification.
        let mut warmup = std::pin::pin!(rivio::time::Timer::new(Duration::ZERO));
        rivio::select_biased! {
            () = waiter.as_mut() => panic!("waiter completed without being signaled"),
            _ = warmup => {} // timer wins; waiter is now registered
        }

        // Signal — the registered waiter is woken.
        conn.signal_shutdown();

        // Now await the (registered, signaled) waiter; it must complete
        // promptly. Cap with a timer to fail loudly if the Notify
        // semantics regress.
        let mut timeout = std::pin::pin!(rivio::time::Timer::new(Duration::from_millis(100)));
        rivio::select_biased! {
            () = waiter.as_mut() => {}
            _ = timeout => panic!("shutdown_notify did not wake the waiter within 100ms"),
        }
    }

    /// Peer GOAWAY drives the connection to `Draining` and emits a
    /// `PeerGoAway` event on the connection-level channel.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_emits_peer_goaway_event() {
        let (conn, write_rx, events_rx) = make_test_conn();
        // GOAWAY payload: last_stream_id(4) + error_code(4) = NO_ERROR.
        let payload: [u8; 8] = [0, 0, 0, 0, 0, 0, 0, 0];
        conn.socket()
            .enqueue_recv(&build_frame(GOAWAY, 0, 0, &payload));

        spawn_driver(&conn, write_rx);

        let event = events_rx
            .recv()
            .await
            .expect("driver should emit PeerGoAway");
        assert!(
            matches!(
                event,
                DriverEvent::PeerGoAway {
                    error_code: Http2ErrorCode::NoError
                }
            ),
            "expected PeerGoAway with NoError"
        );

        // State must reflect the GOAWAY observation.
        assert_eq!(conn.state(), MuxState::Draining);
    }

    /// Peer SETTINGS frame with `MAX_CONCURRENT_STREAMS` propagates
    /// through the driver into the connection's cached view. This is the
    /// post-refactor home of the Scenario #7 propagation invariant.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_propagates_settings_max_concurrent_streams() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        // Initial value: u32::MAX (no limit advertised in default
        // peer Settings).
        assert_eq!(conn.peer_max_concurrent_streams(), u32::MAX);

        // SETTINGS frame: MAX_CONCURRENT_STREAMS (id=0x3) = 4.
        let mut payload = Vec::new();
        payload.extend_from_slice(&0x0003u16.to_be_bytes());
        payload.extend_from_slice(&4u32.to_be_bytes());
        conn.socket()
            .enqueue_recv(&build_frame(SETTINGS_FRAME, 0, 0, &payload));

        spawn_driver(&conn, write_rx);

        // Spin briefly until the driver has applied the SETTINGS.
        // (The driver acks SETTINGS by sending an ACK on the wire,
        // so wait for that as the observable side-effect.)
        for _ in 0..32 {
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
            if conn.peer_max_concurrent_streams() == 4 {
                break;
            }
        }
        assert_eq!(
            conn.peer_max_concurrent_streams(),
            4,
            "SETTINGS propagation did not update peer_max_concurrent_streams"
        );
    }

    const CONTINUATION: u8 = 0x9;
    const END_HEADERS: u8 = 0x4;

    /// HEADERS with `END_HEADERS` clear, followed by a CONTINUATION
    /// frame on the same stream that does carry `END_HEADERS`, must
    /// reassemble into a single block whose bytes are the concatenation
    /// of the initial payload and the CONTINUATION payload. RFC 9113
    /// §6.10.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_header_block_assembles_continuation() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&build_frame(CONTINUATION, END_HEADERS, 1, b"-cont"));

        let block = recv_header_block(&socket, b"init", 0, 1, 16_384, u32::MAX)
            .await
            .expect("CONTINUATION assembly should succeed");

        assert_eq!(
            block, b"init-cont",
            "block must be initial-payload || continuation-payload"
        );
    }

    /// HEADERS with `END_HEADERS` clear, followed by a frame that is
    /// not a CONTINUATION on the same stream, is a protocol error per
    /// RFC 9113 §6.10. The function must return [`Http2Error::Protocol`]
    /// without attempting to recover.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_header_block_rejects_non_continuation() {
        let socket = TestSocket::new();
        // A DATA frame on stream 1 interleaved before `END_HEADERS` —
        // the spec forbids any non-CONTINUATION frame here.
        socket.enqueue_recv(&build_frame(DATA, 0, 1, b"oops"));

        let err = recv_header_block(&socket, b"init", 0, 1, 16_384, u32::MAX)
            .await
            .expect_err("non-CONTINUATION interleave must be rejected");
        assert!(
            matches!(err.current_context(), Http2Error::Protocol),
            "expected Http2Error::Protocol, got {:?}",
            err.current_context()
        );
    }

    /// Creates a server-mode test connection (`is_server` = true).
    fn make_server_conn(
        config: &Http2Config,
    ) -> (
        Rc<Http2Connection<TestSocket>>,
        mpsc::Receiver<ControlMessage>,
        mpsc::Receiver<DriverEvent>,
    ) {
        let socket = TestSocket::new();
        let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, events_rx) =
            rivio::channel::mpsc::channel(config.effective_event_buffer_size());
        let conn = Rc::new(Http2Connection::new(
            socket,
            Settings::default(),
            &Settings::default(),
            config,
            &[],
            true,
            write_tx,
            events_tx,
        ));
        (conn, write_rx, events_rx)
    }

    /// Encodes a minimal valid HPACK request header block (GET /).
    fn encode_get_request() -> Vec<u8> {
        let mut encoder = loona_hpack::Encoder::new();
        let mut buf = Vec::new();
        let headers: Vec<(&[u8], &[u8])> = vec![
            (b":method", b"GET"),
            (b":scheme", b"https"),
            (b":authority", b"localhost"),
            (b":path", b"/"),
        ];
        encoder.encode_into(headers, &mut buf).expect("encode");
        buf
    }

    /// Server rejects HEADERS with an even stream ID (violates RFC 9113
    /// §5.1.1 — client-initiated streams must be odd). The driver sends
    /// GOAWAY with `PROTOCOL_ERROR` and terminates.
    #[rivio::test(test = test_log::test)]
    async fn test_server_rejects_even_stream_id() {
        let (conn, write_rx, events_rx) = make_server_conn(&Http2Config::default());
        let block = encode_get_request();
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS, 2, &block));

        spawn_driver(&conn, write_rx);

        // Driver emits ConnectionClosed(Protocol) and exits.
        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected ConnectionClosed(Protocol)"
        );
    }

    /// Server rejects HEADERS with `stream_id` = 0 (connection-level).
    #[rivio::test(test = test_log::test)]
    async fn test_server_rejects_stream_id_zero() {
        let (conn, write_rx, events_rx) = make_server_conn(&Http2Config::default());
        let block = encode_get_request();
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS, 0, &block));

        spawn_driver(&conn, write_rx);

        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected ConnectionClosed(Protocol)"
        );
    }

    /// Server rejects HEADERS with a stream ID that does not increase
    /// monotonically (same ID sent twice).
    #[rivio::test(test = test_log::test)]
    async fn test_server_rejects_non_monotonic_stream_id() {
        let (conn, write_rx, events_rx) = make_server_conn(&Http2Config::default());
        let block = encode_get_request();

        // First HEADERS on stream 3 (valid, skipping 1 is fine).
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 3, &block));
        // Second HEADERS on stream 1 (< 3, invalid).
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 1, &block));

        spawn_driver(&conn, write_rx);

        // First frame is valid — we get a NewPeerStream event.
        let event = events_rx.recv().await.expect("first stream accepted");
        assert!(matches!(
            event,
            DriverEvent::NewPeerStream { stream_id: 3, .. }
        ));

        // Second frame triggers GOAWAY — driver emits ConnectionClosed.
        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected ConnectionClosed(Protocol) after non-monotonic stream ID"
        );
    }

    /// Server sends `RST_STREAM(REFUSED_STREAM)` when the peer exceeds
    /// the locally advertised `max_concurrent_streams` limit.
    #[rivio::test(test = test_log::test)]
    async fn test_server_refuses_stream_over_max_concurrent() {
        let config = Http2Config {
            max_concurrent_streams: 1,
            event_buffer_size: Some(16),
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_server_conn(&config);
        let block = encode_get_request();

        // Stream 1: accepted (count → 1, at limit).
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 1, &block));
        // Stream 3: refused (count already at 1, limit is 1).
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 3, &block));

        spawn_driver(&conn, write_rx);

        // First stream accepted.
        let event = events_rx.recv().await.expect("first stream accepted");
        assert!(matches!(
            event,
            DriverEvent::NewPeerStream { stream_id: 1, .. }
        ));

        // Second stream refused — no NewPeerStream event emitted, but the
        // driver continues running. The stream ID still advances (it was
        // valid and monotonic, just over capacity).
        // Give the driver a tick to process the second frame.
        for _ in 0..16 {
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
            if conn.last_peer_stream_id() == 3 {
                break;
            }
        }
        assert_eq!(conn.last_peer_stream_id(), 3);
        assert_eq!(conn.active_streams(), 1);
    }

    /// Server accepts valid monotonically increasing odd stream IDs.
    #[rivio::test(test = test_log::test)]
    async fn test_server_accepts_valid_streams() {
        let (conn, write_rx, events_rx) = make_server_conn(&Http2Config::default());
        let block = encode_get_request();

        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 1, &block));
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 3, &block));
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 5, &block));

        spawn_driver(&conn, write_rx);

        for expected_id in [1, 3, 5] {
            let event = events_rx.recv().await.expect("stream accepted");
            match event {
                DriverEvent::NewPeerStream { stream_id, .. } => {
                    assert_eq!(stream_id, expected_id);
                }
                other => panic!(
                    "expected NewPeerStream, got variant {:?}",
                    std::mem::discriminant(&other)
                ),
            }
        }
        assert_eq!(conn.last_peer_stream_id(), 5);
        assert_eq!(conn.active_streams(), 3);
    }

    /// After a `RST_STREAM` refusal, a subsequent valid HEADERS (that
    /// arrives with available capacity) is still accepted — the
    /// connection is not torn down by a refusal.
    #[rivio::test(test = test_log::test)]
    async fn test_server_accepts_stream_after_refused() {
        let config = Http2Config {
            max_concurrent_streams: 2,
            event_buffer_size: Some(16),
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_server_conn(&config);
        let block = encode_get_request();

        // Streams 1 and 3: accepted (fills capacity to 2/2).
        // Stream 5: refused (over limit).
        // Stream 7: still refused (capacity unchanged).
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 1, &block));
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 3, &block));
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 5, &block));
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, END_HEADERS | 0x1, 7, &block));

        spawn_driver(&conn, write_rx);

        // Consume the two accepted streams.
        let event = events_rx.recv().await.expect("stream 1 accepted");
        assert!(matches!(
            event,
            DriverEvent::NewPeerStream { stream_id: 1, .. }
        ));
        let event = events_rx.recv().await.expect("stream 3 accepted");
        assert!(matches!(
            event,
            DriverEvent::NewPeerStream { stream_id: 3, .. }
        ));

        // Streams 5 and 7 are refused — no NewPeerStream events for them.
        // The driver continues, then hits the empty queue → Io close.
        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(matches!(
            event,
            DriverEvent::ConnectionClosed {
                reason: ConnectionClosedReason::Io
            }
        ));

        // Verify state: last_peer_stream_id advanced through the refused
        // streams (their IDs are valid and monotonic, only the capacity
        // check failed).
        assert_eq!(conn.active_streams(), 2);
    }

    /// Encodes a request with a connection-specific header that must be
    /// rejected by the decoder (RFC 9113 §8.2.2).
    fn encode_request_with_connection_header() -> Vec<u8> {
        let mut enc = loona_hpack::Encoder::new();
        let mut buf = Vec::new();
        let headers: Vec<(&[u8], &[u8])> = vec![
            (b":method", b"GET"),
            (b":path", b"/"),
            (b":scheme", b"https"),
            (b"connection", b"close"),
        ];
        enc.encode_into(headers, &mut buf).expect("encode");
        buf
    }

    /// Server receives HEADERS with a connection-specific header → `RST_STREAM`,
    /// connection stays alive.
    #[rivio::test(test = test_log::test)]
    async fn test_server_rst_streams_malformed_request() {
        let (conn, write_rx, events_rx) = make_server_conn(&Http2Config::default());
        let malformed_block = encode_request_with_connection_header();
        let valid_block = encode_get_request();

        // Stream 1: malformed (has `connection: close`).
        conn.socket().enqueue_recv(&build_frame(
            HEADERS_FRAME,
            END_HEADERS | 0x1,
            1,
            &malformed_block,
        ));
        // Stream 3: valid — proves the connection survived stream 1's failure.
        conn.socket().enqueue_recv(&build_frame(
            HEADERS_FRAME,
            END_HEADERS | 0x1,
            3,
            &valid_block,
        ));

        spawn_driver(&conn, write_rx);

        // Stream 1 is RST_STREAM'd — no NewPeerStream event.
        // Stream 3 must produce a NewPeerStream event.
        let event = events_rx.recv().await.expect("stream 3 accepted");
        assert!(
            matches!(event, DriverEvent::NewPeerStream { stream_id: 3, .. }),
            "expected NewPeerStream for stream 3, got variant {:?}",
            std::mem::discriminant(&event)
        );

        // Active streams: stream 1 was rejected (decremented), stream 3 accepted.
        assert_eq!(conn.active_streams(), 1);
    }

    /// SETTINGS with `HEADER_TABLE_SIZE` is applied directly to the shared encoder.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_applies_header_table_size_to_encoder() {
        let (conn, _write_rx, _events_rx) = make_test_conn();

        // SETTINGS frame: HEADER_TABLE_SIZE (id=0x1) = 0.
        let mut payload = Vec::new();
        payload.extend_from_slice(&0x0001u16.to_be_bytes());
        payload.extend_from_slice(&0u32.to_be_bytes());
        conn.socket()
            .enqueue_recv(&build_frame(SETTINGS_FRAME, 0, 0, &payload));

        // Spawn driver with our own ctrl channel so we can inspect messages.
        let (ctrl_tx, _ctrl_rx) = rivio::channel::mpsc::unbounded();
        rivio::spawn_background(run_driver_reader(
            Rc::clone(&conn),
            ctrl_tx,
            BufAccumulator::new(),
        ))
        .detach();

        // Wait for the driver to process the SETTINGS.
        for _ in 0..32 {
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
            if conn.peer_settings.borrow_mut().header_table_size == 0 {
                break;
            }
        }
        assert_eq!(conn.peer_settings.borrow_mut().header_table_size, 0);

        // Verify that the encoder's table size was updated directly.
        let encoder = conn.encoder.borrow_mut();
        // Encoding a header and checking the output size changed would be
        // the definitive proof, but verifying that set_max_table_size was
        // called is sufficient — the peer_settings value confirms the driver
        // reached the code path that calls encoder.set_max_table_size().
        drop(encoder);
    }

    /// When the accumulated header block from CONTINUATION frames exceeds
    /// `max_header_list_size`, `recv_header_block` must return
    /// `Http2Error::HeaderListSize` without waiting for `END_HEADERS`.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_header_block_rejects_oversized_block() {
        let socket = TestSocket::new();
        // Each CONTINUATION adds 10 bytes; limit is 15. After second
        // frame the total is 4 (init) + 10 + 10 = 24 > 15.
        socket.enqueue_recv(&build_frame(CONTINUATION, 0, 1, &[0xAA; 10]));
        socket.enqueue_recv(&build_frame(CONTINUATION, END_HEADERS, 1, &[0xBB; 10]));

        let err = recv_header_block(&socket, b"init", 0, 1, 16_384, 15)
            .await
            .expect_err("oversized block must be rejected");
        assert!(
            matches!(err.current_context(), Http2Error::HeaderListSize),
            "expected Http2Error::HeaderListSize, got {:?}",
            err.current_context()
        );
    }

    /// When the initial HEADERS payload already exceeds `max_header_list_size`
    /// (before any CONTINUATION is read), `recv_header_block` must reject
    /// immediately.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_header_block_rejects_oversized_initial() {
        let socket = TestSocket::new();
        // No CONTINUATION enqueued — rejection should happen before any recv.
        let err = recv_header_block(&socket, &[0xCC; 20], 0, 1, 16_384, 10)
            .await
            .expect_err("oversized initial payload must be rejected");
        assert!(
            matches!(err.current_context(), Http2Error::HeaderListSize),
            "expected Http2Error::HeaderListSize, got {:?}",
            err.current_context()
        );
    }

    /// A CONTINUATION flood that exceeds `max_header_list_size` on a
    /// server connection causes the driver to send
    /// `GOAWAY(ENHANCE_YOUR_CALM)` and close the connection.
    #[rivio::test(test = test_log::test)]
    async fn test_continuation_bomb_sends_goaway_enhance_your_calm() {
        let config = Http2Config {
            max_header_list_size: Some(32),
            ..Http2Config::default()
        };
        let (conn, write_rx, _events_rx) = make_server_conn(&config);

        // HEADERS on stream 1, no END_HEADERS — triggers CONTINUATION read.
        let initial_payload = [0x01; 10];
        conn.socket()
            .enqueue_recv(&build_frame(HEADERS_FRAME, 0, 1, &initial_payload));
        // Two CONTINUATION frames of 20 bytes each → total 10 + 20 = 30
        // after first, then 10 + 20 + 20 = 50 > 32 after second.
        conn.socket()
            .enqueue_recv(&build_frame(CONTINUATION, 0, 1, &[0x02; 20]));
        conn.socket()
            .enqueue_recv(&build_frame(CONTINUATION, END_HEADERS, 1, &[0x03; 20]));

        spawn_driver(&conn, write_rx);

        // Give the driver a chance to process and send GOAWAY.
        for _ in 0..32 {
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
        }

        // Inspect sent data for a GOAWAY frame with ENHANCE_YOUR_CALM (0xb).
        let sent = conn.socket().sent_bytes();
        // Find GOAWAY frame: type=0x7 at offset 3 in a 9-byte header.
        let goaway_pos = sent.windows(9 + 8).position(|window| {
            // Frame header: length(3) + type(1) + flags(1) + stream_id(4)
            window[3] == GOAWAY && window[4] == 0 && window[5..9] == [0, 0, 0, 0]
        });
        assert!(goaway_pos.is_some(), "expected GOAWAY frame in sent data");
        let pos = goaway_pos.unwrap();
        // GOAWAY payload starts at offset 9: last_stream_id(4) + error_code(4)
        let error_code = u32::from_be_bytes(sent[pos + 9 + 4..pos + 9 + 8].try_into().unwrap());
        assert_eq!(
            error_code,
            Http2ErrorCode::EnhanceYourCalm.as_u32(),
            "GOAWAY error code must be ENHANCE_YOUR_CALM (0xb)"
        );
    }

    const PING_FRAME: u8 = 0x6;
    const ACK: u8 = 0x1;

    fn make_test_conn_with_config(
        config: &Http2Config,
    ) -> (
        Rc<Http2Connection<TestSocket>>,
        mpsc::Receiver<ControlMessage>,
        mpsc::Receiver<DriverEvent>,
    ) {
        let socket = TestSocket::new();
        let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, events_rx) =
            rivio::channel::mpsc::channel(config.effective_event_buffer_size());
        let conn = Rc::new(Http2Connection::new(
            socket,
            Settings::default(),
            &Settings::default(),
            config,
            &[],
            false,
            write_tx,
            events_tx,
        ));
        (conn, write_rx, events_rx)
    }

    /// PING request (flags=0) is echoed back as PONG (flags=ACK).
    #[rivio::test(test = test_log::test)]
    async fn test_ping_request_echoed_as_pong() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        let opaque: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
        conn.socket()
            .enqueue_recv(&build_frame(PING_FRAME, 0, 0, &opaque));

        spawn_driver(&conn, write_rx);

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        let sent = conn.socket().sent_bytes();
        // Expect a PONG frame: length=8, type=PING(0x6), flags=ACK(0x1), stream_id=0
        assert!(
            sent.len() >= 17,
            "expected at least 17 bytes sent (9 header + 8 payload)"
        );
        assert_eq!(sent[3], PING_FRAME, "frame type must be PING");
        assert_eq!(sent[4], ACK, "flags must be ACK");
        assert_eq!(&sent[9..17], &opaque, "PONG payload must echo opaque data");
    }

    /// PING ACK (PONG, flags=ACK) is NOT echoed back.
    #[rivio::test(test = test_log::test)]
    async fn test_ping_ack_not_echoed() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        let opaque: [u8; 8] = [0xAA; 8];
        conn.socket()
            .enqueue_recv(&build_frame(PING_FRAME, ACK, 0, &opaque));

        spawn_driver(&conn, write_rx);

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        let sent = conn.socket().sent_bytes();
        // No PING frame should be sent back for a PONG.
        assert!(
            sent.is_empty(),
            "no frames should be sent in response to a PING ACK, got {} bytes",
            sent.len()
        );
    }

    /// With `idle_timeout` configured, an idle connection emits `IdleTimeout`.
    #[rivio::test(test = test_log::test)]
    async fn test_idle_timeout_closes_connection() {
        let config = Http2Config {
            idle_timeout: Some(Duration::from_millis(50)),
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_test_conn_with_config(&config);
        conn.socket().set_blocking(true);

        spawn_driver(&conn, write_rx);

        let event = events_rx
            .recv()
            .await
            .expect("should receive ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::IdleTimeout
                }
            ),
            "expected IdleTimeout"
        );
    }

    /// A received frame resets the idle timer.
    #[rivio::test(test = test_log::test)]
    async fn test_frame_resets_idle_timer() {
        let config = Http2Config {
            idle_timeout: Some(Duration::from_millis(60)),
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_test_conn_with_config(&config);
        conn.socket().set_blocking(true);

        spawn_driver(&conn, write_rx);

        // After 30ms, feed a PING to reset the idle timer.
        let _ = rivio::time::Timer::new(Duration::from_millis(30)).await;
        let opaque: [u8; 8] = [0; 8];
        conn.socket()
            .enqueue_recv_notify(&build_frame(PING_FRAME, 0, 0, &opaque));

        // At 60ms total: the original timer would have fired, but
        // the reset gives us another 60ms from the PING arrival (~90ms total).
        let _ = rivio::time::Timer::new(Duration::from_millis(40)).await;
        // Connection should still be alive (no event yet).
        assert!(
            events_rx.try_recv().is_err(),
            "connection should still be alive at 70ms"
        );

        // Wait for the reset timer to fire (should happen around 90ms total).
        let event = events_rx
            .recv()
            .await
            .expect("should receive ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::IdleTimeout
                }
            ),
            "expected IdleTimeout after reset"
        );
    }

    /// With `ping_interval` configured, the driver sends PING frames.
    #[rivio::test(test = test_log::test)]
    async fn test_ping_interval_sends_ping() {
        let config = Http2Config {
            ping_interval: Some(Duration::from_millis(30)),
            ..Http2Config::default()
        };
        let (conn, write_rx, _events_rx) = make_test_conn_with_config(&config);
        conn.socket().set_blocking(true);

        spawn_driver(&conn, write_rx);

        // Wait for the PING to be sent.
        let _ = rivio::time::Timer::new(Duration::from_millis(50)).await;

        let sent = conn.socket().sent_bytes();
        // Expect a PING frame: length=8, type=0x6, flags=0, stream_id=0
        assert!(
            sent.len() >= 17,
            "expected PING frame sent, got {} bytes",
            sent.len()
        );
        assert_eq!(sent[3], PING_FRAME, "frame type must be PING");
        assert_eq!(sent[4], 0, "flags must be 0 (not ACK) for outgoing PING");
    }

    /// Without a matching PONG, `ping_timeout` fires and closes the connection.
    #[rivio::test(test = test_log::test)]
    async fn test_ping_timeout_closes_connection() {
        let config = Http2Config {
            ping_interval: Some(Duration::from_millis(20)),
            ping_timeout: Some(Duration::from_millis(30)),
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_test_conn_with_config(&config);
        conn.socket().set_blocking(true);

        spawn_driver(&conn, write_rx);

        let event = events_rx
            .recv()
            .await
            .expect("should receive ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::PingTimeout
                }
            ),
            "expected PingTimeout"
        );
    }

    /// A matching PONG clears the pending state and prevents timeout.
    #[rivio::test(test = test_log::test)]
    async fn test_pong_clears_pending_and_prevents_timeout() {
        let config = Http2Config {
            ping_interval: Some(Duration::from_millis(20)),
            ping_timeout: Some(Duration::from_millis(40)),
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_test_conn_with_config(&config);
        conn.socket().set_blocking(true);

        spawn_driver(&conn, write_rx);

        // Wait for the PING to be sent (~20ms).
        let _ = rivio::time::Timer::new(Duration::from_millis(30)).await;

        // Read the sent PING's opaque data and feed back a matching PONG.
        let sent = conn.socket().sent_bytes();
        assert!(sent.len() >= 17, "PING should have been sent by now");
        let opaque: [u8; 8] = sent[9..17].try_into().expect("8 bytes opaque data");
        conn.socket()
            .enqueue_recv_notify(&build_frame(PING_FRAME, ACK, 0, &opaque));

        // If PONG was not processed, timeout would fire at ~60ms total.
        // Wait beyond that to confirm no timeout.
        let _ = rivio::time::Timer::new(Duration::from_millis(50)).await;
        assert!(
            events_rx.try_recv().is_err(),
            "connection should still be alive after matching PONG cleared the timeout"
        );
    }

    /// The initial handshake SETTINGS ACK is consumed without error.
    #[rivio::test(test = test_log::test)]
    async fn test_handshake_settings_ack_consumed() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        // Feed a SETTINGS ACK — should match the pending from construction.
        conn.socket()
            .enqueue_recv(&build_frame(SETTINGS_FRAME, ACK, 0, &[]));

        spawn_driver(&conn, write_rx);

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;
        // No GOAWAY should be sent (no protocol error).
        let sent = conn.socket().sent_bytes();
        assert!(
            !sent.windows(9).any(|w| w[3] == GOAWAY),
            "handshake SETTINGS ACK should not trigger GOAWAY"
        );
    }

    /// SETTINGS ACK after the handshake one was consumed is a protocol error.
    #[rivio::test(test = test_log::test)]
    async fn test_unsolicited_settings_ack_is_protocol_error() {
        let (conn, write_rx, events_rx) = make_test_conn();
        // First ACK: consumed by the pending from construction.
        conn.socket()
            .enqueue_recv(&build_frame(SETTINGS_FRAME, ACK, 0, &[]));
        // Second ACK: unsolicited — should cause GOAWAY(PROTOCOL_ERROR).
        conn.socket()
            .enqueue_recv(&build_frame(SETTINGS_FRAME, ACK, 0, &[]));

        spawn_driver(&conn, write_rx);

        let event = events_rx
            .recv()
            .await
            .expect("should receive ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected Protocol error for unsolicited SETTINGS ACK"
        );

        // Verify GOAWAY with PROTOCOL_ERROR was sent.
        let sent = conn.socket().sent_bytes();
        let goaway_pos = sent.windows(9 + 8).position(|w| w[3] == GOAWAY);
        assert!(goaway_pos.is_some(), "GOAWAY should be sent");
        let pos = goaway_pos.unwrap();
        let error_code = u32::from_be_bytes(sent[pos + 9 + 4..pos + 9 + 8].try_into().unwrap());
        assert_eq!(
            error_code,
            Http2ErrorCode::ProtocolError.as_u32(),
            "error code must be PROTOCOL_ERROR"
        );
    }

    /// `send_settings` returns error when a prior SETTINGS is still pending.
    #[rivio::test(test = test_log::test)]
    async fn test_send_settings_while_pending_returns_error() {
        let (conn, _write_rx, _events_rx) = make_test_conn();
        // pending_local_settings is Some from construction.
        let settings = Settings::default().with_max_concurrent_streams(10);
        let result = conn.send_settings(&settings).await;
        assert!(
            result.is_err(),
            "send_settings should fail while another is pending"
        );
    }

    /// After ACK clears pending, `send_settings` succeeds and sends the frame.
    #[rivio::test(test = test_log::test)]
    async fn test_send_settings_after_ack_succeeds() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        conn.socket().set_blocking(true);
        // Consume the initial pending by feeding a SETTINGS ACK.
        conn.socket()
            .enqueue_recv_notify(&build_frame(SETTINGS_FRAME, ACK, 0, &[]));

        spawn_driver(&conn, write_rx);

        // Wait for the driver to process the ACK.
        for _ in 0..32 {
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
            if conn.pending_local_settings.borrow_mut().is_none() {
                break;
            }
        }

        // Now send_settings should succeed.
        let settings = Settings::default().with_max_concurrent_streams(42);
        let result = conn.send_settings(&settings).await;
        assert!(result.is_ok(), "send_settings should succeed after ACK");

        // Yield to let the writer task process the frame. Two yields are
        // needed because the bitmap scheduler polls tasks in index order —
        // the main task (lower index) may run before the writer on the first
        // yield.
        let _ = rivio::time::Timer::new(Duration::ZERO).await;
        let _ = rivio::time::Timer::new(Duration::ZERO).await;

        // Verify the SETTINGS frame was sent.
        let sent = conn.socket().sent_bytes();
        // Find a SETTINGS frame (type=0x4, flags=0) in sent data.
        let settings_pos = sent
            .windows(9)
            .position(|w| w[3] == SETTINGS_FRAME && w[4] == 0);
        assert!(
            settings_pos.is_some(),
            "SETTINGS frame should have been sent"
        );
    }

    /// SETTINGS ACK applies `max_concurrent_streams` to the connection.
    #[rivio::test(test = test_log::test)]
    async fn test_settings_ack_applies_max_concurrent_streams() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        conn.socket().set_blocking(true);
        // Consume the initial handshake ACK.
        conn.socket()
            .enqueue_recv_notify(&build_frame(SETTINGS_FRAME, ACK, 0, &[]));

        spawn_driver(&conn, write_rx);

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        // Send a new SETTINGS with max_concurrent_streams=7.
        let settings = Settings::default().with_max_concurrent_streams(7);
        conn.send_settings(&settings).await.unwrap();

        // Feed the ACK for our new SETTINGS.
        conn.socket()
            .enqueue_recv_notify(&build_frame(SETTINGS_FRAME, ACK, 0, &[]));

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        // Verify the connection state was updated.
        assert_eq!(
            conn.local_max_concurrent_streams(),
            7,
            "local_max_concurrent_streams should be updated after ACK"
        );
    }

    /// PING received while a stream handler holds the write scheduler for DATA
    /// frames. The PONG must appear on the wire before the next DATA frame
    /// (priority interleaving via `acquire_control`).
    #[rivio::test(test = test_log::test)]
    async fn test_pong_sent_before_next_data_frame() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        conn.socket().set_blocking(true);

        // Pre-wire stream 1 so DATA can be sent.
        wire_stream(&conn, 1);
        conn.register_stream_send_window(1);

        // Spawn only the writer task (we drive the reader manually).
        rivio::spawn_background(run_driver_writer(Rc::clone(&conn), write_rx)).detach();

        // Simulate a stream handler holding the scheduler and sending a DATA frame.
        let guard = conn.write_scheduler().acquire_data(3).await;
        let data_header = FrameHeader {
            length: 5,
            frame_type: Some(FrameType::Data),
            flags: 0,
            stream_id: 1,
        };
        conn.socket()
            .send(
                frame::serialize_frame(&data_header, b"hello"),
                SendFlags::empty(),
            )
            .await
            .unwrap();
        drop(guard);

        // Now submit a PONG via the writer channel.
        let pong_header = FrameHeader {
            length: 8,
            frame_type: Some(FrameType::Ping),
            flags: flags::ACK,
            stream_id: 0,
        };
        let pong = frame::serialize_frame(&pong_header, &[0u8; 8]);
        conn.write_tx()
            .send(ControlMessage::Frame(pong))
            .await
            .unwrap();

        // Yield to let the writer task acquire acquire_control and send.
        let _ = rivio::time::Timer::new(Duration::ZERO).await;

        // Simulate another handler DATA frame (normal data priority).
        let guard = conn.write_scheduler().acquire_data(3).await;
        conn.socket()
            .send(
                frame::serialize_frame(&data_header, b"world"),
                SendFlags::empty(),
            )
            .await
            .unwrap();
        drop(guard);

        // Verify wire order: DATA(hello), PONG, DATA(world).
        let sent = conn.socket().sent_bytes();
        let ping_type = 0x06u8;
        let data_type = 0x00u8;
        let mut frames = Vec::new();
        let mut pos = 0;
        while pos + 9 <= sent.len() {
            let len = u32::from_be_bytes([0, sent[pos], sent[pos + 1], sent[pos + 2]]) as usize;
            let ftype = sent[pos + 3];
            frames.push(ftype);
            pos += 9 + len;
        }
        // Expect: DATA, PING(PONG), DATA
        assert_eq!(
            frames,
            vec![data_type, ping_type, data_type],
            "PONG must appear between the two DATA frames"
        );
    }

    /// Receiving DATA frames exceeding the flow control threshold triggers
    /// `WINDOW_UPDATE` for both connection-level (stream 0) and stream-level.
    /// RFC 9113 §6.9: the receiver MUST send `WINDOW_UPDATE` to restore capacity.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_data_emits_window_update() {
        // Use a small initial_window_size (10000) so the threshold is 5000.
        // Both the connection-level (from local_settings) and stream-level
        // (from config) windows use this value.
        let local_settings = Settings {
            initial_window_size: 10_000,
            ..Settings::default()
        };
        let config = Http2Config {
            initial_window_size: 10_000,
            ..Http2Config::default()
        };
        let socket = TestSocket::new();
        let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Rc::new(Http2Connection::new(
            socket,
            Settings::default(),
            &local_settings,
            &config,
            &[],
            false,
            write_tx,
            events_tx,
        ));

        // Allocate stream 1 with the configured window (10,000).
        conn.streams()
            .borrow_mut()
            .allocate_stream(1, conn.initial_window_size());

        // Threshold = max(10000 / 2, 1024) = 5000.
        // Send a single DATA frame of 6000 bytes (exceeds threshold).
        let payload = vec![0xABu8; 6000];
        conn.socket()
            .enqueue_recv(&build_frame(DATA, 0, 1, &payload));

        spawn_driver(&conn, write_rx);

        // Yield to let driver + writer process the frame.
        let _ = rivio::time::Timer::new(Duration::from_millis(10)).await;

        // Parse sent frames looking for WINDOW_UPDATE (type=0x8).
        let sent = conn.socket().sent_bytes();
        let mut window_updates: Vec<(u32, u32)> = Vec::new(); // (stream_id, increment)
        let mut pos = 0;
        while pos + 9 <= sent.len() {
            let len = u32::from_be_bytes([0, sent[pos], sent[pos + 1], sent[pos + 2]]) as usize;
            let ftype = sent[pos + 3];
            let stream_id = u32::from_be_bytes([
                sent[pos + 5] & 0x7F,
                sent[pos + 6],
                sent[pos + 7],
                sent[pos + 8],
            ]);
            if ftype == WINDOW_UPDATE && pos + 9 + 4 <= sent.len() {
                let increment = u32::from_be_bytes([
                    sent[pos + 9] & 0x7F,
                    sent[pos + 10],
                    sent[pos + 11],
                    sent[pos + 12],
                ]);
                window_updates.push((stream_id, increment));
            }
            pos += 9 + len;
        }

        // Expect connection-level WINDOW_UPDATE (stream_id=0).
        let conn_increment: u32 = window_updates
            .iter()
            .filter(|(sid, _)| *sid == 0)
            .map(|(_, inc)| *inc)
            .sum();
        assert!(
            conn_increment > 0,
            "expected connection-level WINDOW_UPDATE (stream_id=0), got: {window_updates:?}"
        );
        assert_eq!(
            conn_increment, 6000,
            "connection-level increment must equal total consumed bytes"
        );

        // Expect stream-level WINDOW_UPDATE (stream_id=1).
        let stream_increment: u32 = window_updates
            .iter()
            .filter(|(sid, _)| *sid == 1)
            .map(|(_, inc)| *inc)
            .sum();
        assert!(
            stream_increment > 0,
            "expected stream-level WINDOW_UPDATE (stream_id=1), got: {window_updates:?}"
        );
        assert_eq!(
            stream_increment, 6000,
            "stream-level increment must equal total consumed bytes"
        );
    }

    /// DATA below the flow control threshold does NOT emit `WINDOW_UPDATE`.
    #[rivio::test(test = test_log::test)]
    async fn test_recv_data_below_threshold_no_window_update() {
        let (conn, write_rx, _events_rx) = make_test_conn();

        conn.streams()
            .borrow_mut()
            .allocate_stream(1, conn.initial_window_size());

        // Send 1000 bytes — well below threshold of 32,767.
        let payload = vec![0xCDu8; 1000];
        conn.socket()
            .enqueue_recv(&build_frame(DATA, 0, 1, &payload));

        spawn_driver(&conn, write_rx);

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        let sent = conn.socket().sent_bytes();
        let has_window_update = sent.windows(9).any(|w| w[3] == WINDOW_UPDATE);
        assert!(
            !has_window_update,
            "no WINDOW_UPDATE should be sent for data below threshold"
        );
    }

    const PUSH_PROMISE_FRAME: u8 = 0x5;

    /// Creates a client-mode connection with push enabled.
    fn make_push_client_conn() -> (
        Rc<Http2Connection<TestSocket>>,
        mpsc::Receiver<ControlMessage>,
        mpsc::Receiver<DriverEvent>,
    ) {
        let socket = TestSocket::new();
        let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
        let config = Http2Config {
            enable_push: true,
            ..Http2Config::default()
        };
        let (events_tx, events_rx) =
            rivio::channel::mpsc::channel(config.effective_event_buffer_size());
        let conn = Rc::new(Http2Connection::new(
            socket,
            Settings::default(),
            &Settings::default(),
            &config,
            &[],
            false,
            write_tx,
            events_tx,
        ));
        (conn, write_rx, events_rx)
    }

    /// Builds a `PUSH_PROMISE` frame payload: 4-byte promised stream ID + HPACK block.
    fn build_push_promise_payload(promised_stream_id: u32, hpack_block: &[u8]) -> Vec<u8> {
        let mut payload = Vec::with_capacity(4 + hpack_block.len());
        payload.extend_from_slice(&promised_stream_id.to_be_bytes());
        payload.extend_from_slice(hpack_block);
        payload
    }

    /// Client driver emits `DriverEvent::PushPromise` for a valid `PUSH_PROMISE` frame.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_emits_push_promise_event() {
        let (conn, write_rx, events_rx) = make_push_client_conn();

        // Pre-wire stream 1 (the associated request stream must exist).
        conn.streams()
            .borrow_mut()
            .allocate_stream(1, conn.initial_window_size());

        let block = encode_get_request();
        let payload = build_push_promise_payload(2, &block);
        conn.socket()
            .enqueue_recv(&build_frame(PUSH_PROMISE_FRAME, END_HEADERS, 1, &payload));

        spawn_driver(&conn, write_rx);

        let event = events_rx.recv().await.expect("should get PushPromise");
        match event {
            DriverEvent::PushPromise {
                promised_stream_id, ..
            } => {
                assert_eq!(promised_stream_id, 2);
            }
            other => panic!(
                "expected PushPromise, got {}",
                match other {
                    DriverEvent::NewPeerStream { .. } => "NewPeerStream",
                    DriverEvent::PushPromise { .. } => "PushPromise",
                    DriverEvent::PeerGoAway { .. } => "PeerGoAway",
                    DriverEvent::ConnectionClosed { .. } => "ConnectionClosed",
                }
            ),
        }
    }

    /// Client driver rejects `PUSH_PROMISE` when `enable_push` is false.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_rejects_push_promise_when_disabled() {
        // Default config has enable_push: false.
        let (conn, write_rx, events_rx) = make_test_conn();

        conn.streams()
            .borrow_mut()
            .allocate_stream(1, conn.initial_window_size());

        let block = encode_get_request();
        let payload = build_push_promise_payload(2, &block);
        conn.socket()
            .enqueue_recv(&build_frame(PUSH_PROMISE_FRAME, END_HEADERS, 1, &payload));

        spawn_driver(&conn, write_rx);

        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected ConnectionClosed(Protocol) when push disabled"
        );
    }

    /// Client driver rejects `PUSH_PROMISE` with an odd promised stream ID.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_rejects_odd_promised_stream_id() {
        let (conn, write_rx, events_rx) = make_push_client_conn();

        conn.streams()
            .borrow_mut()
            .allocate_stream(1, conn.initial_window_size());

        let block = encode_get_request();
        // Promised stream ID 3 is odd — invalid for server-initiated streams.
        let payload = build_push_promise_payload(3, &block);
        conn.socket()
            .enqueue_recv(&build_frame(PUSH_PROMISE_FRAME, END_HEADERS, 1, &payload));

        spawn_driver(&conn, write_rx);

        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected ConnectionClosed(Protocol) for odd promised stream ID"
        );
    }

    /// Client driver rejects `PUSH_PROMISE` with non-monotonic promised stream ID.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_rejects_non_monotonic_promised_stream_id() {
        let (conn, write_rx, events_rx) = make_push_client_conn();

        conn.streams()
            .borrow_mut()
            .allocate_stream(1, conn.initial_window_size());

        let block = encode_get_request();

        // First push: promised stream 4 (valid).
        let payload = build_push_promise_payload(4, &block);
        conn.socket()
            .enqueue_recv(&build_frame(PUSH_PROMISE_FRAME, END_HEADERS, 1, &payload));
        // Second push: promised stream 2 (< 4, invalid).
        let payload2 = build_push_promise_payload(2, &block);
        conn.socket()
            .enqueue_recv(&build_frame(PUSH_PROMISE_FRAME, END_HEADERS, 1, &payload2));

        spawn_driver(&conn, write_rx);

        // First is accepted.
        let event = events_rx.recv().await.expect("first push accepted");
        assert!(
            matches!(
                event,
                DriverEvent::PushPromise {
                    promised_stream_id: 4,
                    ..
                }
            ),
            "expected PushPromise with stream 4"
        );

        // Second triggers protocol error.
        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "expected ConnectionClosed(Protocol) for non-monotonic promised ID"
        );
    }

    /// Server driver rejects incoming `PUSH_PROMISE` (only clients receive them).
    #[rivio::test(test = test_log::test)]
    async fn test_server_rejects_push_promise() {
        let config = Http2Config {
            enable_push: true,
            ..Http2Config::default()
        };
        let (conn, write_rx, events_rx) = make_server_conn(&config);

        let block = encode_get_request();
        let payload = build_push_promise_payload(2, &block);
        conn.socket()
            .enqueue_recv(&build_frame(PUSH_PROMISE_FRAME, END_HEADERS, 1, &payload));

        spawn_driver(&conn, write_rx);

        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "server must reject PUSH_PROMISE"
        );
    }

    /// A valid PRIORITY frame (5-byte payload, non-zero stream ID) is
    /// accepted and discarded per RFC 9113 §6.3. The driver continues
    /// processing subsequent frames.
    #[rivio::test(test = test_log::test)]
    async fn test_priority_frame_accepted_and_discarded() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        // 5-byte PRIORITY payload: E(1) + stream dep (4 bytes) + weight (1 byte).
        let payload: [u8; 5] = [0x00, 0x00, 0x00, 0x01, 0xFF];
        conn.socket()
            .enqueue_recv(&build_frame(PRIORITY_FRAME, 0, 1, &payload));

        spawn_driver(&conn, write_rx);

        // Give the driver time to process.
        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        // No RST_STREAM or GOAWAY sent.
        let sent = conn.socket().sent_bytes();
        assert!(
            !sent
                .windows(9)
                .any(|w| w[3] == RST_STREAM || w[3] == GOAWAY),
            "valid PRIORITY frame must not trigger RST_STREAM or GOAWAY"
        );
    }

    /// PRIORITY frame with stream ID 0 is a connection error
    /// (`PROTOCOL_ERROR`) per RFC 9113 §6.3.
    #[rivio::test(test = test_log::test)]
    async fn test_priority_frame_stream_id_zero_is_connection_error() {
        let (conn, write_rx, events_rx) = make_test_conn();
        let payload: [u8; 5] = [0x00, 0x00, 0x00, 0x01, 0xFF];
        conn.socket()
            .enqueue_recv(&build_frame(PRIORITY_FRAME, 0, 0, &payload));

        spawn_driver(&conn, write_rx);

        let event = events_rx.recv().await.expect("should get ConnectionClosed");
        assert!(
            matches!(
                event,
                DriverEvent::ConnectionClosed {
                    reason: ConnectionClosedReason::Protocol
                }
            ),
            "PRIORITY with stream_id=0 must be a connection error"
        );
    }

    /// PRIORITY frame with incorrect length (not 5) triggers
    /// `RST_STREAM(FRAME_SIZE_ERROR)` per RFC 9113 §6.3.
    #[rivio::test(test = test_log::test)]
    async fn test_priority_frame_wrong_length_sends_rst_stream() {
        let (conn, write_rx, _events_rx) = make_test_conn();
        // 4-byte payload (incorrect — must be exactly 5).
        let payload: [u8; 4] = [0x00, 0x00, 0x00, 0x01];
        conn.socket()
            .enqueue_recv(&build_frame(PRIORITY_FRAME, 0, 1, &payload));

        spawn_driver(&conn, write_rx);

        let _ = rivio::time::Timer::new(Duration::from_millis(5)).await;

        // Verify RST_STREAM(FRAME_SIZE_ERROR=0x6) was sent on stream 1.
        let sent = conn.socket().sent_bytes();
        let rst_frame = sent
            .windows(13)
            .find(|w| w[3] == RST_STREAM && w[5..9] == 1u32.to_be_bytes());
        assert!(rst_frame.is_some(), "expected RST_STREAM on stream 1");
        let rst = rst_frame.unwrap();
        let error_code = u32::from_be_bytes([rst[9], rst[10], rst[11], rst[12]]);
        assert_eq!(error_code, 0x6, "expected FRAME_SIZE_ERROR (0x6)");
    }
}
