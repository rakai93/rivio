//! HTTP/2 connection state and shared helpers.
//!
//! [`Http2Connection`] is the per-connection type that owns the socket,
//! protocol state, and per-stream tables. It is always used as
//! `Rc<Http2Connection<S>>`. The connection-driver task (see
//! [`super::driver`]) holds its own `Rc` and is the sole reader of the
//! socket; user-facing handles (`Connection`, `MultiplexedConnection`,
//! pool entries) hold additional `Rc`s and signal shutdown via
//! `user_handles`.

use std::cell::Cell;
use std::collections::HashMap;
use std::time::Duration;

#[cfg(kernel_6_1)]
use std::pin::Pin;
#[cfg(kernel_6_1)]
use std::rc::Rc;
#[cfg(kernel_6_1)]
use std::task::{Context, Poll};

use bytes::BufMut;
use error_stack::{Report, ResultExt};
use loona_hpack::Encoder;
use rivio::channel::mpsc;
use rivio::memory::io::IoBuffer;
use rivio::memory::io_view::IoBufferView;
use rivio::net::socket::SocketMethods;
use rivio::sync::{Notified, Notify};
use rivio::uring::op::{RecvFlags, SendFlags};
use rivio::uring::utils::MutCell;
use rivio_codec::BufAccumulator;
use rivio_codec::parser::drive_once::{DriveError, drive_once};

#[cfg(kernel_6_1)]
use futures_util::Stream;
#[cfg(kernel_6_1)]
use rivio::memory::io::IoMemory;
#[cfg(kernel_6_1)]
use rivio::uring::memory::provided_buffer::Group;
#[cfg(kernel_6_1)]
use rivio::uring::op::{
    RecvMsgFlags, RecvMsgMultishotModifier, RecvMsgMultishotResult, using_group,
};

/// The boxed multishot stream type stored inside [`Http2Connection`].
#[cfg(kernel_6_1)]
type MultishotStream<S> =
    MutCell<Option<Pin<Box<<S as SocketMethods>::RecvMsgManyStream<'static, IoMemory>>>>>;

/// Result type returned by [`Http2Connection::poll_stream`].
#[cfg(kernel_6_1)]
pub(crate) type PollStreamResult<S> =
    Poll<Option<rivio::Result<RecvMsgMultishotResult<<S as SocketMethods>::Addr, IoBuffer>>>>;

use crate::request::RequestHead;

use super::Http2Error;
use super::driver::DriverEvent;
use super::flow::{self, FlowController, FlowState};
use super::frame::{self, FrameHeader, FrameType, flags};
use super::frame_reader::Http2FrameDecoder;
use super::hpack::HpackDecoder;
use super::settings::Settings;
use super::stream_table::StreamTable;
use super::write_queue::ControlMessage;
use super::write_scheduler::WriteScheduler;

/// Configuration for HTTP/2 connections.
#[derive(Debug, Clone)]
#[allow(clippy::struct_field_names)] // fields map to RFC 9113 SETTINGS parameter names
pub struct Http2Config {
    /// Initial flow control window size for new streams (default: 65535).
    pub initial_window_size: u32,
    /// Maximum frame payload size (default: 16384).
    pub max_frame_size: u32,
    /// Advisory maximum header list size (default: 64 KiB).
    pub max_header_list_size: Option<u32>,
    /// Maximum number of concurrent streams allowed from the peer (default:
    /// 256). Always advertised in our SETTINGS frame and enforced by the
    /// driver.
    pub max_concurrent_streams: u32,
    /// Capacity of the connection-level driver event channel. Inferred from
    /// `max_concurrent_streams` if not set explicitly. Must be at least
    /// `max_concurrent_streams` to avoid dropping events when the driver
    /// dispatches a burst of new streams.
    pub event_buffer_size: Option<usize>,
    /// Close the connection if no frame is received within this duration
    /// (default: `None` = disabled).
    pub idle_timeout: Option<Duration>,
    /// Interval at which to send PING frames for liveness probing
    /// (default: `None` = disabled).
    pub ping_interval: Option<Duration>,
    /// Maximum time to wait for a PONG after sending a PING
    /// (default: `None` = disabled). If the PONG is not received in time,
    /// the connection is closed with `GOAWAY(NO_ERROR)`.
    pub ping_timeout: Option<Duration>,
    /// Enable server push (default: `false`).
    ///
    /// **Server**: when `true` and the peer's SETTINGS has `ENABLE_PUSH=1`,
    /// a [`Pusher`](crate::server::http2::Pusher) handle is injected into
    /// request extensions.
    ///
    /// **Client**: automatically set to `true` when
    /// [`ClientBuilder::on_push`](crate::client::ClientBuilder::on_push)
    /// is called. The client then advertises `ENABLE_PUSH=1` in its
    /// SETTINGS frame.
    pub enable_push: bool,
}

impl Default for Http2Config {
    fn default() -> Self {
        Self {
            initial_window_size: 65_535,
            max_frame_size: 16_384,
            max_header_list_size: Some(64 * 1024),
            max_concurrent_streams: 256,
            event_buffer_size: None,
            idle_timeout: None,
            ping_interval: None,
            ping_timeout: None,
            enable_push: false,
        }
    }
}

impl Http2Config {
    /// Returns the effective event buffer size, inferred from
    /// `max_concurrent_streams` if not explicitly set.
    pub fn effective_event_buffer_size(&self) -> usize {
        self.event_buffer_size
            .unwrap_or(self.max_concurrent_streams as usize)
    }
}

/// Connection lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MuxState {
    /// Connection is healthy, new streams can be opened.
    Active,
    /// GOAWAY received — no new streams, existing streams drain.
    Draining,
    /// Connection is closed.
    Closed,
}

/// HTTP/2 connection — protocol state plus driver-task lifecycle.
///
/// Always used as `Rc<Http2Connection<S>>`. The driver task and every
/// user-facing handle (`Connection`, `MultiplexedConnection`, pool entry)
/// each hold a strong reference. The driver is the sole reader of the
/// socket; concurrent writers coordinate via [`Self::write_scheduler`].
pub struct Http2Connection<S: SocketMethods> {
    /// Multishot recvmsg stream. Declared before `socket` to guarantee
    /// correct drop order (stream drops before the socket it borrows).
    ///
    /// # Safety
    ///
    /// Created via an unsafe `'static` lifetime transmute of a reference to
    /// `self.socket`. Sound because both fields live in the same `Rc`
    /// allocation.
    #[cfg(kernel_6_1)]
    stream: MultishotStream<S>,
    socket: S,
    pub(crate) write_scheduler: WriteScheduler,
    peer_max_frame_size: Cell<u32>,
    streams: MutCell<StreamTable>,
    flow: FlowState,
    next_stream_id: Cell<u32>,
    active_streams: Cell<u32>,
    peer_max_concurrent_streams: Cell<u32>,
    local_max_concurrent_streams: Cell<u32>,
    last_peer_stream_id: Cell<u32>,
    local_max_frame_size: u32,
    max_header_list_size: u32,
    initial_window_size: u32,
    state: Cell<MuxState>,
    /// Wakes [`Http2Connection::allocate_stream_id`] waiters whenever capacity
    /// or state changes:
    ///
    /// * a stream slot was released ([`Http2Connection::decrement_active_streams`]),
    /// * peer `SETTINGS` raised `peer_max_concurrent_streams`,
    /// * state left [`MuxState::Active`] (GOAWAY or local close).
    ///
    /// Uses `notify_all` so every blocked allocator re-checks on each
    /// transition. The number of concurrent waiters is bounded by
    /// `sum(num_streams)` across all `MultiplexedConnection<S>` handles
    /// on this connection, which is small in practice.
    capacity_notify: Notify,

    /// Peer-advertised SETTINGS. Mutated by the driver task on every
    /// `SETTINGS` frame and read by request senders for header-list-size
    /// validation. Single-threaded `RefCell`-like access (the driver is
    /// the only writer; user-side reads happen on the same executor
    /// thread, never across an await held by the driver).
    pub(crate) peer_settings: MutCell<Settings>,

    /// HPACK decoder. Used exclusively by the driver task.
    pub(crate) decoder: MutCell<HpackDecoder>,

    /// HPACK encoder. Borrowed synchronously (never across `.await`) by stream
    /// handlers during response header encoding and by the driver reader when
    /// applying peer `SETTINGS` table-size changes.
    pub(crate) encoder: MutCell<Encoder<'static>>,

    /// Sender side of the connection-level event channel. Driver pushes
    /// `DriverEvent`s here. Cloned per use; the matching `Receiver` is
    /// held by the connection's owner (server `serve_http2` or client
    /// push consumer).
    pub(crate) events_tx: mpsc::Sender<DriverEvent>,

    /// Sender for the writer task's control channel. Stream handlers
    /// submit HEADERS requests here; the reader driver has its own
    /// clone (passed at spawn time). The writer task owns the receiver.
    pub(crate) write_tx: mpsc::Sender<ControlMessage>,

    /// Local SETTINGS that we have sent but not yet received an ACK for.
    /// Initialized to `Some(local_settings)` during construction so that
    /// the initial handshake ACK is consumed cleanly by the driver.
    pub(crate) pending_local_settings: MutCell<Option<Settings>>,

    /// Count of live user-facing holders that depend on the driver task:
    /// `Connection`, `MultiplexedConnection`, and `Http2Body` (the response
    /// body must remain readable until the consumer is done). Pool entries
    /// and the driver task itself are NOT counted. Last drop to 0 fires
    /// [`Self::shutdown_notify`]. Access goes through
    /// [`Self::add_user_handle`], [`Self::remove_user_handle`], and
    /// [`Self::user_handle_count`] so the counter stays encapsulated.
    user_handles: Cell<u32>,

    /// Fired when `user_handles` transitions to 0. The driver awaits
    /// this in `select_biased!` and exits gracefully (GOAWAY then
    /// drop).
    pub(crate) shutdown_notify: Notify,

    /// Server (true) or client (false) role. Determines stream ID
    /// allocation parity and whether incoming HEADERS for unknown
    /// streams are decoded as requests (server) or protocol errors
    /// (client, when not a PUSH_PROMISE-initiated stream).
    pub(crate) is_server: bool,

    /// Whether this connection locally accepts/offers push. Set from
    /// `Http2Config::enable_push` at construction time. On servers this
    /// gates `Pusher` injection; on clients this gates `PUSH_PROMISE`
    /// acceptance.
    enable_push: bool,

    /// Close the connection if no frame is received within this duration.
    pub(crate) idle_timeout: Option<Duration>,
    /// Interval at which to send PING frames for liveness probing.
    pub(crate) ping_interval: Option<Duration>,
    /// Maximum time to wait for a PONG after sending a PING.
    pub(crate) ping_timeout: Option<Duration>,
}

impl<S: SocketMethods> Http2Connection<S> {
    /// Creates a new connection from an already-established socket.
    ///
    /// Called by the client/server connect functions after the preface exchange.
    /// The `events_tx` is the send side of a channel created by the caller;
    /// the matching receiver is owned directly by the event consumer
    /// (`serve_http2` or client push loop).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        socket: S,
        peer_settings: Settings,
        local_settings: &Settings,
        config: &Http2Config,
        preface_window_increments: &[(u32, u32)],
        is_server: bool,
        write_tx: mpsc::Sender<ControlMessage>,
        events_tx: mpsc::Sender<DriverEvent>,
    ) -> Self {
        let mut conn_send_window = FlowController::new(peer_settings.initial_window_size);
        let conn_recv = FlowController::new(local_settings.initial_window_size);

        // Apply any WINDOW_UPDATEs received during the preface exchange
        for &(sid, increment) in preface_window_increments {
            if sid == 0 {
                conn_send_window.apply_increment(increment);
            }
            // Stream-level increments during preface are unlikely (no streams open)
            // but harmless to ignore.
        }

        let peer_max_concurrent_streams = peer_settings.max_concurrent_streams.unwrap_or(u32::MAX);
        let local_max_concurrent_streams = config.max_concurrent_streams;
        let peer_max_frame_size = peer_settings.max_frame_size;

        Self {
            #[cfg(kernel_6_1)]
            stream: MutCell::new(None),
            socket,
            write_scheduler: WriteScheduler::new(),
            peer_max_frame_size: Cell::new(peer_max_frame_size),
            streams: MutCell::new(StreamTable::new()),
            flow: FlowState {
                conn_recv: MutCell::new(conn_recv),
                stream_send_windows: MutCell::new(HashMap::new()),
                conn_send_window: MutCell::new(conn_send_window),
                window_notify: Notify::new(),
            },
            next_stream_id: Cell::new(if is_server { 2 } else { 1 }),
            active_streams: Cell::new(0),
            peer_max_concurrent_streams: Cell::new(peer_max_concurrent_streams),
            local_max_concurrent_streams: Cell::new(local_max_concurrent_streams),
            last_peer_stream_id: Cell::new(0),
            local_max_frame_size: config.max_frame_size,
            max_header_list_size: config.max_header_list_size.unwrap_or(u32::MAX),
            initial_window_size: config.initial_window_size,
            state: Cell::new(MuxState::Active),
            capacity_notify: Notify::new(),
            peer_settings: MutCell::new(peer_settings),
            decoder: MutCell::new(HpackDecoder::new()),
            encoder: MutCell::new(Encoder::new()),
            events_tx,
            write_tx,
            pending_local_settings: MutCell::new(Some(local_settings.clone())),
            user_handles: Cell::new(0),
            shutdown_notify: Notify::new(),
            is_server,
            enable_push: config.enable_push,
            idle_timeout: config.idle_timeout,
            ping_interval: config.ping_interval,
            ping_timeout: config.ping_timeout,
        }
    }

    /// Computes `WINDOW_UPDATE` increments for connection and stream flow control
    /// and sends them via the control channel to the writer task.
    pub(crate) async fn send_flow_updates(
        &self,
        stream_id: u32,
        consumed: u32,
        ctrl_tx: &mpsc::Sender<ControlMessage>,
    ) -> Result<(), Report<Http2Error>> {
        // Connection-level flow control:
        let conn_update = {
            let mut conn_recv = self.flow.conn_recv.borrow_mut();
            conn_recv.consume(consumed);
            conn_recv.window_update_needed()
        };
        if let Some(increment) = conn_update {
            let update = flow::window_update_frame(0, increment);
            ctrl_tx
                .send(ControlMessage::Frame(update))
                .await
                .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
            self.flow.conn_recv.borrow_mut().update_sent(increment);
        }

        // Stream-level (adaptive via per-stream FlowController)
        let stream_update = {
            let mut table = self.streams.borrow_mut();
            if let Some(slot) = table.get_mut(stream_id) {
                slot.recv_flow.consume(consumed);
                slot.recv_flow.window_update_needed()
            } else {
                None
            }
        };
        if let Some(increment) = stream_update {
            let update = flow::window_update_frame(stream_id, increment);
            ctrl_tx
                .send(ControlMessage::Frame(update))
                .await
                .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
            let mut table = self.streams.borrow_mut();
            if let Some(slot) = table.get_mut(stream_id) {
                slot.recv_flow.update_sent(increment);
            }
        }

        Ok(())
    }

    /// Applies a `WINDOW_UPDATE` to send-side flow control.
    pub(crate) fn apply_window_update(&self, stream_id: u32, payload: &[u8]) {
        if payload.len() < 4 {
            return;
        }
        let increment = u32::from_be_bytes([payload[0] & 0x7F, payload[1], payload[2], payload[3]]);
        if stream_id == 0 {
            self.flow
                .conn_send_window
                .borrow_mut()
                .apply_increment(increment);
        } else {
            let mut windows = self.flow.stream_send_windows.borrow_mut();
            if let Some(window) = windows.get_mut(&stream_id) {
                // RFC 9113 §6.9.1: window increment is at most 2^31 - 1, fits in i32
                *window += increment.cast_signed();
            }
        }
        // Wake ALL blocked senders: a connection-level update may unblock
        // multiple streams, and stream-level updates are harmless to broadcast
        // (each sender re-checks its own stream window).
        self.flow.window_notify.notify_all();
    }

    /// Registers a per-stream send window when a stream is opened.
    ///
    /// Must be called alongside [`StreamTable::allocate_stream`] to
    /// wire flow control for outgoing DATA frames on this stream.
    pub(crate) fn register_stream_send_window(&self, stream_id: u32) {
        let initial = self.peer_settings.borrow_mut().initial_window_size;
        self.flow
            .stream_send_windows
            .borrow_mut()
            .insert(stream_id, initial.cast_signed());
    }

    /// Removes the per-stream send window when a stream is closed.
    ///
    /// Must be called alongside [`StreamTable::remove`].
    pub(crate) fn remove_stream_send_window(&self, stream_id: u32) {
        self.flow
            .stream_send_windows
            .borrow_mut()
            .remove(&stream_id);
    }

    /// Consumes `n` bytes from both the connection-level and per-stream
    /// send windows. Called after successfully sending a DATA frame.
    pub(crate) fn consume_send_window(&self, stream_id: u32, n: u32) {
        self.flow.conn_send_window.borrow_mut().decrement(n);
        if let Some(window) = self
            .flow
            .stream_send_windows
            .borrow_mut()
            .get_mut(&stream_id)
        {
            *window -= n.cast_signed();
        }
    }

    /// Returns the number of bytes available to send on `stream_id`,
    /// bounded by both the connection-level and per-stream send windows.
    ///
    /// Returns 0 if either window is exhausted or the stream has no entry.
    pub(crate) fn send_window_available(&self, stream_id: u32) -> i32 {
        let conn_window = self.flow.conn_send_window.borrow_mut().window();
        let stream_window = self
            .flow
            .stream_send_windows
            .borrow_mut()
            .get(&stream_id)
            .copied()
            .unwrap_or(0);
        conn_window.min(stream_window)
    }

    /// Returns a future that completes when a `WINDOW_UPDATE` is received.
    ///
    /// Used by [`Http2Mode::send_data`](super::super::super::body::outgoing::http2::Http2Mode)
    /// to wait for send window capacity.
    pub(crate) fn window_notified(&self) -> Notified<'_> {
        self.flow.window_notify.notified()
    }

    /// Sends a new SETTINGS frame to the peer and records it as pending
    /// until the peer ACKs.
    ///
    /// # Errors
    ///
    /// Returns an error if a previously sent SETTINGS has not yet been
    /// ACK'd (only one outstanding SETTINGS is allowed at a time).
    pub(crate) async fn send_settings(
        &self,
        settings: &Settings,
    ) -> Result<(), Report<Http2Error>> {
        if self.pending_local_settings.borrow_mut().is_some() {
            return Err(Report::new(Http2Error::Protocol));
        }
        let frame_data = settings.to_frame();
        self.write_tx
            .send(ControlMessage::Frame(frame_data))
            .await
            .map_err(|_| Report::new(Http2Error::Io).attach("writer task closed"))?;
        *self.pending_local_settings.borrow_mut() = Some(settings.clone());
        Ok(())
    }

    /// Initializes the multishot recvmsg stream from the provided buffer group.
    ///
    /// Taking `self: &Rc<Self>` guarantees the struct lives behind an Rc
    /// (stable heap address). The stream borrows `self.socket` via a `'static`
    /// lifetime transmute — sound because the Rc ensures the socket outlives
    /// the stream (both live in the same allocation).
    #[cfg(kernel_6_1)]
    pub(crate) fn start_multishot_stream(
        self: &Rc<Self>,
        group: Group<IoMemory>,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) {
        // SAFETY: The stream borrows self.socket. The 'static transmute is sound
        // because self is behind an Rc — the socket lives in the same heap
        // allocation as the stream field and cannot be dropped independently.
        let stream = unsafe {
            std::mem::transmute::<
                S::RecvMsgManyStream<'_, IoMemory>,
                S::RecvMsgManyStream<'static, IoMemory>,
            >(
                self.socket
                    .recvmsg_many(using_group(group), 0, flags, modifier),
            )
        };
        *self.stream.borrow_mut() = Some(Box::pin(stream));
    }

    /// Polls the multishot stream for the next result.
    ///
    /// Returns `Poll::Ready(None)` if the stream is not active or has terminated.
    #[cfg(kernel_6_1)]
    pub(crate) fn poll_stream(&self, cx: &mut Context<'_>) -> PollStreamResult<S> {
        let mut stream = self.stream.borrow_mut();
        let Some(stream) = stream.as_mut() else {
            return Poll::Ready(None);
        };
        stream.as_mut().poll_next(cx)
    }
}

/// Core accessor methods shared by the driver, body writer, and user-facing handles.
impl<S: SocketMethods> Http2Connection<S> {
    /// Returns the socket reference for I/O operations.
    pub(crate) fn socket(&self) -> &S {
        &self.socket
    }

    /// Returns a reference to the write scheduler for body writers.
    pub(crate) fn write_scheduler(&self) -> &WriteScheduler {
        &self.write_scheduler
    }

    /// Returns the writer task's control channel sender.
    ///
    /// Stream handlers use this to submit HEADERS requests.
    pub(crate) fn write_tx(&self) -> &mpsc::Sender<ControlMessage> {
        &self.write_tx
    }

    /// Returns a reference to the stream table.
    pub(crate) fn streams(&self) -> &MutCell<StreamTable> {
        &self.streams
    }

    /// Returns a reference to the flow state.
    #[cfg(test)]
    pub(crate) fn flow(&self) -> &FlowState {
        &self.flow
    }

    /// The local maximum frame size.
    pub(crate) fn local_max_frame_size(&self) -> u32 {
        self.local_max_frame_size
    }

    /// The peer's maximum frame size (from their SETTINGS).
    ///
    /// Updated by the reader driver on each SETTINGS frame.
    pub(crate) fn peer_max_frame_size(&self) -> u32 {
        self.peer_max_frame_size.get()
    }

    /// Updates the peer's maximum frame size when a SETTINGS frame arrives.
    pub(crate) fn set_peer_max_frame_size(&self, size: u32) {
        self.peer_max_frame_size.set(size);
    }

    /// The local maximum header list size (cumulative HPACK block bytes).
    pub(crate) fn max_header_list_size(&self) -> u32 {
        self.max_header_list_size
    }

    /// The initial window size for new streams.
    pub(crate) fn initial_window_size(&self) -> u32 {
        self.initial_window_size
    }

    /// Current connection state.
    pub fn state(&self) -> MuxState {
        self.state.get()
    }

    /// Number of active streams.
    pub fn active_streams(&self) -> u32 {
        self.active_streams.get()
    }

    /// Peer's max concurrent streams setting.
    #[cfg(test)]
    pub fn peer_max_concurrent_streams(&self) -> u32 {
        self.peer_max_concurrent_streams.get()
    }

    /// Whether the connection has capacity for new streams.
    pub fn has_capacity(&self) -> bool {
        self.state.get() == MuxState::Active
            && self.active_streams.get() < self.peer_max_concurrent_streams.get()
    }

    /// Number of additional streams that can be opened.
    ///
    /// Returns 0 if the connection is draining or closed.
    pub fn available_capacity(&self) -> u32 {
        if self.state.get() != MuxState::Active {
            return 0;
        }
        self.peer_max_concurrent_streams
            .get()
            .saturating_sub(self.active_streams.get())
    }

    /// Promotes the connection state to [`MuxState::Closed`]. Idempotent
    /// and terminal. Used by [`Connection::close`](crate::client::Connection::close)
    /// after sending GOAWAY so any leftover handles see the right state.
    ///
    /// Wakes [`Http2Connection::allocate_stream_id`] waiters so they observe the
    /// terminal state and return `None`.
    pub(crate) fn close_state(&self) {
        self.state.set(MuxState::Closed);
        self.capacity_notify.notify_all();
    }

    /// Driver-facing: transitions state to `Draining` (peer GOAWAY
    /// observed). Idempotent.
    pub(crate) fn set_state_draining(&self) {
        if self.state.get() == MuxState::Active {
            self.state.set(MuxState::Draining);
            self.capacity_notify.notify_all();
        }
    }

    /// Driver-facing: updates the cached
    /// `peer_settings.max_concurrent_streams` view after a SETTINGS
    /// frame. Returns the previous value so the caller can decide
    /// whether to wake `allocate_stream_id` waiters.
    pub(crate) fn set_peer_max_concurrent_streams(&self, value: u32) -> u32 {
        self.peer_max_concurrent_streams.replace(value)
    }

    /// Driver-facing: wakes `allocate_stream_id` waiters. Called by the
    /// driver when the peer raises `peer_max_concurrent_streams` via a
    /// SETTINGS frame.
    pub(crate) fn notify_capacity(&self) {
        self.capacity_notify.notify_all();
    }

    /// Updates the locally advertised `max_concurrent_streams` after the
    /// peer has ACK'd a SETTINGS frame that changed it.
    pub(crate) fn set_local_max_concurrent_streams(&self, value: u32) {
        self.local_max_concurrent_streams.set(value);
    }

    /// Returns the locally advertised `max_concurrent_streams` value.
    #[cfg(test)]
    pub(crate) fn local_max_concurrent_streams(&self) -> u32 {
        self.local_max_concurrent_streams.get()
    }

    /// Highest peer-initiated stream ID accepted so far. Used by the
    /// driver to validate monotonically increasing stream IDs from the
    /// peer and to populate GOAWAY's `last_stream_id` field.
    pub(crate) fn last_peer_stream_id(&self) -> u32 {
        self.last_peer_stream_id.get()
    }

    /// Records a successfully accepted peer-initiated stream ID.
    pub(crate) fn set_last_peer_stream_id(&self, stream_id: u32) {
        self.last_peer_stream_id.set(stream_id);
    }

    /// Whether the peer's SETTINGS currently has `ENABLE_PUSH=1`.
    pub(crate) fn peer_push_enabled(&self) -> bool {
        self.peer_settings.borrow_mut().enable_push
    }

    /// Whether this connection locally accepts push (client advertised
    /// `ENABLE_PUSH=1` in SETTINGS).
    pub(crate) fn enable_push(&self) -> bool {
        self.enable_push
    }

    /// Whether the locally advertised `max_concurrent_streams` limit
    /// would be exceeded by accepting another inbound stream.
    pub(crate) fn peer_streams_at_capacity(&self) -> bool {
        self.active_streams.get() >= self.local_max_concurrent_streams.get()
    }

    /// Increments the active stream count. Used by the driver when
    /// accepting an inbound peer-initiated stream.
    pub(crate) fn increment_active_streams(&self) {
        self.active_streams.set(self.active_streams.get() + 1);
    }

    /// Decrements the active stream count and wakes any
    /// [`Http2Connection::allocate_stream_id`] waiters so they can grab the
    /// freed slot.
    pub(crate) fn decrement_active_streams(&self) {
        let current = self.active_streams.get();
        if current > 0 {
            self.active_streams.set(current - 1);
            self.capacity_notify.notify_all();
        }
    }

    /// Allocates the next local stream ID (odd for clients, even for
    /// servers).
    ///
    /// **Awaits** when the connection is at capacity (`active_streams >=
    /// peer_max_concurrent_streams`) until a slot is released, peer `SETTINGS`
    /// raises the limit, or state leaves [`MuxState::Active`]. This
    /// preserves backpressure semantics for shared connections: a caller whose
    /// local semaphore lets it proceed but whose connection is temporarily full
    /// waits here instead of getting a misleading
    /// [`ClientError::ConnectionClosing`](crate::client::ClientError::ConnectionClosing).
    ///
    /// Returns `None` only for **terminal** outcomes:
    ///
    /// * state has left `Active` (peer GOAWAY observed or local
    ///   [`Http2Connection::close_state`] ran);
    /// * stream-ID exhaustion ([`MAX_STREAM_ID`] just got handed
    ///   out — state self-transitions to `Draining` to short-circuit
    ///   further sends).
    ///
    /// Callers should translate `None` to
    /// [`ClientError::ConnectionClosing`](crate::client::ClientError::ConnectionClosing)
    /// so the user is steered onto a fresh connection.
    pub(crate) async fn allocate_stream_id(&self) -> Option<u32> {
        loop {
            // Subscribe BEFORE re-checking to avoid the lost-wakeup race
            // where a sibling task releases a slot and notifies between
            // our check and our await.
            let notified = self.capacity_notify.notified();

            match self.state.get() {
                MuxState::Draining | MuxState::Closed => return None,
                MuxState::Active => {}
            }

            let active = self.active_streams.get();
            let max = self.peer_max_concurrent_streams.get();
            if active < max {
                let id = self.next_stream_id.get();
                self.next_stream_id.set(id.saturating_add(2));
                self.active_streams.set(active + 1);
                if id >= MAX_STREAM_ID - 1 {
                    self.state.set(MuxState::Draining);
                    // Wake any other waiters so they see `Draining` and
                    // return `None` instead of waiting forever.
                    self.capacity_notify.notify_all();
                }
                return Some(id);
            }

            // At capacity. Wait for a slot to free up, SETTINGS to raise
            // the limit, or state to change.
            notified.await;
        }
    }

    /// Signals shutdown. Called by user-handle `Drop` impls when
    /// `user_handles` transitions to 0.
    pub(crate) fn signal_shutdown(&self) {
        self.shutdown_notify.notify_all();
    }

    /// Records a new user-facing handle. Paired with
    /// [`Self::remove_user_handle`].
    pub(crate) fn add_user_handle(&self) {
        self.user_handles.set(self.user_handles.get() + 1);
    }

    /// Records that a user-facing handle has been dropped. Saturating
    /// decrement; returns the new count so the caller can decide whether
    /// to fire shutdown.
    pub(crate) fn remove_user_handle(&self) -> u32 {
        let next = self.user_handles.get().saturating_sub(1);
        self.user_handles.set(next);
        next
    }

    /// Current count of live user-facing handles. Primarily a test and
    /// internal-observation hook — callers that need to mutate the count
    /// must go through [`Self::add_user_handle`] /
    /// [`Self::remove_user_handle`].
    pub(crate) fn user_handle_count(&self) -> u32 {
        self.user_handles.get()
    }
}

/// The largest legal client-initiated stream ID per RFC 9113 §5.1.1
/// Maximum valid stream ID (31 bits, RFC 9113 §5.1.1). Stream IDs
/// above this value cannot be represented in a 31-bit field. Once
/// [`Http2Connection::allocate_stream_id`] hands out a value at or
/// above `MAX_STREAM_ID - 1`, the connection is promoted to
/// [`MuxState::Draining`] so no further allocations are attempted.
pub(crate) const MAX_STREAM_ID: u32 = 0x7FFF_FFFF;

/// Sends a `PUSH_PROMISE` frame (RFC 9113 §6.6) on the associated stream.
///
/// The frame payload is `[Promised-Stream-ID (4 bytes)] ++ header_block`.
/// If the total exceeds `max_frame_size`, the remainder is sent as
/// CONTINUATION frames on the same `associated_stream_id`.
///
/// The `header_block` must already be HPACK-encoded (request pseudo-headers
/// + headers for the promised resource).
pub(crate) async fn send_push_promise<S: SocketMethods>(
    socket: &S,
    associated_stream_id: u32,
    promised_stream_id: u32,
    header_block: &[u8],
    max_frame_size: usize,
) -> Result<(), Report<Http2Error>> {
    // PUSH_PROMISE payload: 4-byte Promised-Stream-ID + header block fragment.
    // The first frame can carry (max_frame_size - 4) bytes of header block.
    let first_block_capacity = max_frame_size.saturating_sub(4);
    let first_block_len = header_block.len().min(first_block_capacity);
    let is_complete = first_block_len == header_block.len();

    let push_flags = if is_complete { flags::END_HEADERS } else { 0 };
    let payload_len = 4 + first_block_len;

    // Build payload into a single IoBuffer: 4-byte promised ID + fragment.
    let mut payload = rivio::alloc_io_buffer(payload_len);
    payload.put_slice(&(promised_stream_id & 0x7FFF_FFFF).to_be_bytes());
    payload.put_slice(&header_block[..first_block_len]);

    #[allow(clippy::cast_possible_truncation)] // max_frame_size is at most 2^24-1 per RFC 9113
    let fh = FrameHeader {
        length: payload_len as u32,
        frame_type: Some(FrameType::PushPromise),
        flags: push_flags,
        stream_id: associated_stream_id,
    };

    socket
        .send(
            frame::serialize_frame(&fh, payload.as_ref()),
            SendFlags::MORE,
        )
        .await
        .change_context(Http2Error::Io)?;

    // Send remaining header block as CONTINUATION frames.
    if !is_complete {
        let mut offset = first_block_len;
        while offset < header_block.len() {
            let remaining = header_block.len() - offset;
            let chunk_len = remaining.min(max_frame_size);
            let is_last = offset + chunk_len >= header_block.len();
            let cont_flags = if is_last { flags::END_HEADERS } else { 0 };

            #[allow(clippy::cast_possible_truncation)] // chunk_len <= max_frame_size <= 2^24-1
            let cont_header = FrameHeader {
                length: chunk_len as u32,
                frame_type: Some(FrameType::Continuation),
                flags: cont_flags,
                stream_id: associated_stream_id,
            };
            socket
                .send(
                    frame::serialize_frame(&cont_header, &header_block[offset..offset + chunk_len]),
                    SendFlags::MORE,
                )
                .await
                .change_context(Http2Error::Io)?;

            offset += chunk_len;
        }
    }

    Ok(())
}

/// Sends a header block that exceeds `max_frame_size` using HEADERS + CONTINUATION.
pub(crate) async fn send_header_continuation<S: SocketMethods>(
    socket: &S,
    stream_id: u32,
    header_block: &[u8],
    max_frame_size: usize,
    has_body: bool,
) -> Result<(), Report<Http2Error>> {
    let first_flags = if has_body { 0 } else { flags::END_STREAM };
    #[allow(clippy::cast_possible_truncation)] // max_frame_size <= 16_777_215 (HTTP/2 spec limit)
    let first_header = FrameHeader {
        length: max_frame_size as u32,
        frame_type: Some(FrameType::Headers),
        flags: first_flags,
        stream_id,
    };
    socket
        .send(
            frame::serialize_frame(&first_header, &header_block[..max_frame_size]),
            SendFlags::MORE,
        )
        .await
        .change_context(Http2Error::Io)?;

    let mut offset = max_frame_size;
    while offset < header_block.len() {
        let remaining = header_block.len() - offset;
        let chunk_len = remaining.min(max_frame_size);
        let is_last = offset + chunk_len >= header_block.len();
        let cont_flags = if is_last { flags::END_HEADERS } else { 0 };

        #[allow(clippy::cast_possible_truncation)] // chunk_len <= max_frame_size <= 16_777_215
        let cont_header = FrameHeader {
            length: chunk_len as u32,
            frame_type: Some(FrameType::Continuation),
            flags: cont_flags,
            stream_id,
        };
        let send_flags = if is_last && !has_body {
            SendFlags::empty()
        } else {
            SendFlags::MORE
        };
        socket
            .send(
                frame::serialize_frame(&cont_header, &header_block[offset..offset + chunk_len]),
                send_flags,
            )
            .await
            .change_context(Http2Error::Io)?;

        offset += chunk_len;
    }

    Ok(())
}

/// Reads a 9-byte frame header from the socket.
///
/// Accepts a pre-allocated buffer to allow callers to reuse the same
/// allocation across frames. The buffer is returned alongside the parsed
/// header so the caller can [`IoBuffer::reset`] and pass it in again.
pub(crate) async fn recv_frame_header<S: SocketMethods>(
    socket: &S,
    buf: IoBuffer,
) -> Result<(FrameHeader, IoBuffer), Report<Http2Error>> {
    let buf = socket
        .recv(buf, RecvFlags::WAIT_ALL)
        .await
        .change_context(Http2Error::Io)?;

    if buf.as_ref().len() < frame::FRAME_HEADER_SIZE {
        return Err(
            Report::new(Http2Error::Io).attach("incomplete frame header (peer closed connection?)")
        );
    }

    let header =
        FrameHeader::parse(buf.as_ref()).ok_or_else(|| Report::new(Http2Error::Protocol))?;
    Ok((header, buf))
}

/// Reads a frame payload of the given length.
pub(crate) async fn recv_frame_payload<S: SocketMethods>(
    socket: &S,
    header: &FrameHeader,
) -> Result<Option<IoBuffer>, Report<Http2Error>> {
    if header.length == 0 {
        return Ok(None);
    }

    #[allow(clippy::cast_possible_truncation)] // u32 fits in usize on supported targets
    let buf = rivio::alloc_io_buffer(header.length as usize);
    socket
        .recv(buf, RecvFlags::WAIT_ALL)
        .await
        .map(Some)
        .change_context(Http2Error::Io)
}

/// Reads a single complete HTTP/2 frame using [`drive_once`](rivio_codec::parser::drive_once::drive_once).
///
/// Issues socket recvs until a complete frame is decoded. Returns the frame
/// header and optional payload, plus the decoder and accumulator (which may
/// hold leftover bytes for the next frame).
pub(crate) async fn recv_frame<S: SocketMethods>(
    socket: &S,
    mut decoder: Http2FrameDecoder,
    mut acc: BufAccumulator,
) -> Result<
    (
        FrameHeader,
        Option<IoBufferView>,
        Http2FrameDecoder,
        BufAccumulator,
    ),
    Report<Http2Error>,
> {
    let (header, payload) = drive_once(&mut decoder, &mut acc, || async {
        let buf = rivio::alloc_io_buffer(super::frame::FRAME_HEADER_SIZE + 256);
        socket.recv(buf, RecvFlags::empty()).await
    })
    .await
    .map_err(|e| match e {
        DriveError::Decode(e) => e.change_context(Http2Error::Protocol),
        DriveError::Recv(e) => e.change_context(Http2Error::Io),
    })?;

    Ok((header, payload, decoder, acc))
}

/// Validates that a received frame does not exceed local `max_frame_size`.
pub(crate) fn validate_frame_size(
    header: &FrameHeader,
    local_max_frame_size: u32,
) -> Result<(), Report<Http2Error>> {
    if header.length > local_max_frame_size {
        return Err(Report::new(Http2Error::FrameSize));
    }
    Ok(())
}

/// Strips padding from a frame payload when the PADDED flag (0x8) is set.
pub(crate) fn strip_padding(frame_flags: u8, payload: &[u8]) -> Result<&[u8], Report<Http2Error>> {
    if frame_flags & flags::PADDED == 0 {
        return Ok(payload);
    }
    if payload.is_empty() {
        return Err(Report::new(Http2Error::Protocol));
    }
    let pad_len = payload[0] as usize;
    if pad_len + 1 > payload.len() {
        return Err(Report::new(Http2Error::Protocol));
    }
    Ok(&payload[1..payload.len() - pad_len])
}

/// Calculates the header list size per RFC 9113 section 6.5.2.
pub(crate) fn header_list_size(head: &RequestHead<IoBuffer>, scheme: Option<&[u8]>) -> u64 {
    let mut size: u64 = 0;

    // :method
    size += 7 + head.method.as_str().len() as u64 + 32;
    // :scheme
    if let Some(s) = scheme {
        size += 7 + s.len() as u64 + 32;
    }
    // :authority
    if let Some(ref auth) = head.authority {
        size += 10 + (auth.end - auth.start) as u64 + 32;
    }
    // :path
    size += 5 + (head.uri.end - head.uri.start) as u64 + 32;

    // Regular headers
    for (name, value) in head.headers().iter() {
        size += name.len() as u64 + value.len() as u64 + 32;
    }

    size
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;

    use super::*;
    use crate::tests::utils::TestSocket;

    #[test_log::test]
    fn test_validate_frame_size_within_limit() {
        let header = FrameHeader {
            length: 16_384,
            frame_type: Some(FrameType::Data),
            flags: 0,
            stream_id: 1,
        };
        assert!(validate_frame_size(&header, 16_384).is_ok());
    }

    #[test_log::test]
    fn test_validate_frame_size_exceeds_limit() {
        let header = FrameHeader {
            length: 16_385,
            frame_type: Some(FrameType::Data),
            flags: 0,
            stream_id: 1,
        };
        assert!(validate_frame_size(&header, 16_384).is_err());
    }

    #[test_log::test]
    fn test_strip_padding_no_pad_flag() {
        let payload = b"hello";
        let result = strip_padding(0, payload).unwrap();
        assert_eq!(result, b"hello");
    }

    #[test_log::test]
    fn test_strip_padding_with_padding() {
        let payload = &[3u8, b'h', b'i', 0, 0, 0];
        let result = strip_padding(flags::PADDED, payload).unwrap();
        assert_eq!(result, b"hi");
    }

    #[test_log::test]
    fn test_strip_padding_empty_payload() {
        assert!(strip_padding(flags::PADDED, &[]).is_err());
    }

    #[test_log::test]
    fn test_strip_padding_exceeds_payload() {
        let payload = &[10u8, b'x', b'y', b'z', 0];
        assert!(strip_padding(flags::PADDED, payload).is_err());
    }

    #[test_log::test]
    fn test_header_list_size_basic() {
        // Build a RequestHead with method=GET, scheme=https, authority=example.com, path=/
        let mut buf = rivio::alloc_io_buffer(64);
        buf.buf_writer().put_slice(b"/");
        let uri = 0..1;
        buf.buf_writer().put_slice(b"example.com");
        let authority = Some(1..12);
        let headers = Vec::new();
        let head = crate::request::RequestHead {
            buffer: buf,
            method: crate::method::Method::Get,
            uri,
            version: crate::version::Version::H2,
            headers,
            authority,
        };
        // :method = 7 + 3 + 32 = 42; :scheme = 7 + 5 + 32 = 44;
        // :authority = 10 + 11 + 32 = 53; :path = 5 + 1 + 32 = 38
        // total = 42 + 44 + 53 + 38 = 177
        assert_eq!(header_list_size(&head, Some(b"https")), 177);
    }

    #[test_log::test]
    fn test_header_list_size_with_headers() {
        // Build a RequestHead with method=GET, no scheme, no authority, path=/,
        // and one header: host: example.com
        let mut buf = rivio::alloc_io_buffer(64);
        buf.buf_writer().put_slice(b"/");
        let uri = 0..1;
        buf.buf_writer().put_slice(b"host");
        let name_range = 1..5;
        buf.buf_writer().put_slice(b"example.com");
        let value_range = 5..16;
        let headers = vec![(name_range, value_range)];
        let head = crate::request::RequestHead {
            buffer: buf,
            method: crate::method::Method::Get,
            uri,
            version: crate::version::Version::H2,
            headers,
            authority: None,
        };
        // :method = 7 + 3 + 32 = 42; :path = 5 + 1 + 32 = 38;
        // host header = 4 + 11 + 32 = 47. total = 42 + 38 + 47 = 127
        assert_eq!(header_list_size(&head, None), 127);
    }

    /// Creates a test connection with default settings.
    fn make_conn(socket: TestSocket) -> Http2Connection<TestSocket> {
        let peer_settings = Settings::default();
        let local_settings = Settings::default();
        let config = Http2Config::default();
        let (write_tx, _write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        Http2Connection::new(
            socket,
            peer_settings,
            &local_settings,
            &config,
            &[],
            false,
            write_tx,
            events_tx,
        )
    }

    #[rivio::test(test = test_log::test)]
    async fn test_available_capacity() {
        let socket = TestSocket::new();
        let peer_settings = Settings {
            max_concurrent_streams: Some(100),
            ..Settings::default()
        };
        let local_settings = Settings::default();
        let config = Http2Config::default();
        let (write_tx, _write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Http2Connection::new(
            socket,
            peer_settings,
            &local_settings,
            &config,
            &[],
            false,
            write_tx,
            events_tx,
        );

        // Active state with no streams: full capacity
        assert_eq!(conn.available_capacity(), 100);

        // Allocate some streams
        let _ = conn.allocate_stream_id().await; // stream 1
        let _ = conn.allocate_stream_id().await; // stream 3
        assert_eq!(conn.available_capacity(), 98);

        // Draining state: zero capacity
        conn.state.set(MuxState::Draining);
        assert_eq!(conn.available_capacity(), 0);

        // Closed state: zero capacity
        conn.state.set(MuxState::Closed);
        assert_eq!(conn.available_capacity(), 0);
    }

    /// `allocate_stream_id` promotes the connection to `Draining` once the last
    /// legal client stream ID is handed out, so the next attempt to send
    /// a request hits the `Draining` precheck instead of wrapping into
    /// invalid stream-ID territory.
    #[rivio::test(test = test_log::test)]
    async fn test_allocate_stream_id_promotes_to_draining_at_max() {
        let socket = TestSocket::new();
        let conn = make_conn(socket);

        // Pretend we've reached the last legal client stream ID. (We can
        // safely poke `next_stream_id` here because this is the unit-test
        // scope.)
        conn.next_stream_id.set(MAX_STREAM_ID);
        assert_eq!(conn.state(), MuxState::Active);

        let id = conn.allocate_stream_id().await;
        assert_eq!(id, Some(MAX_STREAM_ID));
        assert_eq!(
            conn.state(),
            MuxState::Draining,
            "connection must transition to Draining after handing out the last legal stream ID"
        );
    }

    /// `allocate_stream_id` refuses with `None` once the connection state has
    /// left `Active` (e.g. server GOAWAY observed).
    #[rivio::test(test = test_log::test)]
    async fn test_allocate_stream_id_returns_none_when_draining() {
        let socket = TestSocket::new();
        let conn = make_conn(socket);

        conn.state.set(MuxState::Draining);
        assert!(conn.allocate_stream_id().await.is_none());
        assert_eq!(conn.active_streams(), 0);
    }

    /// `allocate_stream_id` hands out two slots at the peer's
    /// `SETTINGS_MAX_CONCURRENT_STREAMS` and then blocks on the third
    /// until a slot is freed. This test verifies the "block until
    /// slot available" path by cancelling the third allocate via a
    /// short timer.
    #[rivio::test(test = test_log::test)]
    async fn test_allocate_stream_id_waits_at_max_concurrent_streams() {
        let socket = TestSocket::new();
        let peer_settings = Settings {
            max_concurrent_streams: Some(2),
            ..Settings::default()
        };
        let local_settings = Settings::default();
        let config = Http2Config::default();
        let (write_tx, _write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Http2Connection::new(
            socket,
            peer_settings,
            &local_settings,
            &config,
            &[],
            false,
            write_tx,
            events_tx,
        );

        assert_eq!(conn.allocate_stream_id().await, Some(1));
        assert_eq!(conn.allocate_stream_id().await, Some(3));

        // Third allocation must wait — race against a zero-duration timer
        // to confirm it does not complete synchronously.
        let mut allocate = std::pin::pin!(conn.allocate_stream_id().fuse());
        let mut timer = std::pin::pin!(rivio::time::Timer::new(std::time::Duration::ZERO));
        rivio::select_biased! {
            _ = allocate.as_mut() => panic!("allocate must not complete while connection is at capacity"),
            _ = timer => {}
        }

        // Now release a slot. The pending allocate should complete.
        conn.decrement_active_streams();
        let third = allocate.await;
        assert_eq!(third, Some(5));
        assert_eq!(conn.active_streams(), 2);
    }

    /// A pending `allocate_stream_id` that blocks on capacity wakes up
    /// and returns `None` when the connection state flips to
    /// `Draining` (e.g. via `set_state_draining`). Without the
    /// state-change notify, waiters would block forever.
    #[rivio::test(test = test_log::test)]
    async fn test_allocate_stream_id_wakes_on_state_change() {
        let socket = TestSocket::new();
        let peer_settings = Settings {
            max_concurrent_streams: Some(1),
            ..Settings::default()
        };
        let local_settings = Settings::default();
        let config = Http2Config::default();
        let (write_tx, _write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Http2Connection::new(
            socket,
            peer_settings,
            &local_settings,
            &config,
            &[],
            false,
            write_tx,
            events_tx,
        );

        assert_eq!(conn.allocate_stream_id().await, Some(1));

        // Second allocate is now blocked on capacity.
        let mut allocate = std::pin::pin!(conn.allocate_stream_id().fuse());
        let mut timer = std::pin::pin!(rivio::time::Timer::new(std::time::Duration::ZERO));
        rivio::select_biased! {
            _ = allocate.as_mut() => panic!("must wait at capacity"),
            _ = timer => {}
        }

        // Set state to Draining. The pending allocate must wake and return None.
        conn.set_state_draining();
        assert_eq!(allocate.await, None);
    }

    #[test_log::test]
    fn test_register_and_remove_stream_send_window() {
        let socket = TestSocket::new();
        let conn = make_conn(socket);
        // No window registered → available is 0.
        assert_eq!(conn.send_window_available(1), 0);

        conn.register_stream_send_window(1);
        // Default peer settings: initial_window_size = 65535.
        // conn_send_window is also 65535.
        assert_eq!(conn.send_window_available(1), 65_535);

        conn.remove_stream_send_window(1);
        assert_eq!(conn.send_window_available(1), 0);
    }

    #[test_log::test]
    fn test_consume_send_window() {
        let socket = TestSocket::new();
        let conn = make_conn(socket);
        conn.register_stream_send_window(1);
        conn.register_stream_send_window(3);

        conn.consume_send_window(1, 1000);
        // Stream 1: 65535 - 1000 = 64535; conn: 65535 - 1000 = 64535.
        assert_eq!(conn.send_window_available(1), 64_535);
        // Stream 3 is unaffected at the stream level but shares conn window.
        assert_eq!(conn.send_window_available(3), 64_535);
    }

    #[test_log::test]
    fn test_apply_window_update_increments_and_notifies() {
        let socket = TestSocket::new();
        let conn = make_conn(socket);
        conn.register_stream_send_window(1);
        conn.consume_send_window(1, 65_535);
        assert_eq!(conn.send_window_available(1), 0);

        // Connection-level WINDOW_UPDATE.
        let increment = 10_000_u32.to_be_bytes();
        conn.apply_window_update(0, &increment);
        // conn window: 0 + 10000 = 10000; stream: still 0.
        assert_eq!(conn.send_window_available(1), 0);

        // Stream-level WINDOW_UPDATE.
        conn.apply_window_update(1, &increment);
        // stream: 0 + 10000 = 10000; conn: 10000. min = 10000.
        assert_eq!(conn.send_window_available(1), 10_000);
    }
}
