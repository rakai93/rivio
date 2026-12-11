//! TLS handshake driver for [`TlsStream`](crate::TlsStream).
//!
//! This module drives a TLS 1.2 / TLS 1.3 handshake over any
//! [`rivio::net::socket::SocketMethods`] implementor using rustls's
//! *unbuffered* API ([`rustls::client::UnbufferedClientConnection`]).
//!
//! # Architecture
//!
//! The main entry point is [`handshake`], which creates a [`TlsHandshake`]
//! future.  When polled, `TlsHandshake` runs the rustls state machine step by
//! step via the [`TlsHandshakeDriver`] trait:
//!
//! ```text
//! +-------------------------------------------------------------+
//! |                     TlsHandshake                            |
//! |                                                             |
//! |  +--------------+    +---------------+                     |
//! |  | IncomingTls  |    |  OutboundTls  |                     |
//! |  |              |    |               |                     |
//! |  |  peek header |    |  send         |                     |
//! |  |  read record |    |  (pipelined)  |                     |
//! |  +------+-------+    +-------^-------+                     |
//! |         | &mut [u8]          | Vec<u8>                     |
//! |         +------> TlsHandshakeDriver --> HandshakeProgress  |
//! +-------------------------------------------------------------+
//! ```
//!
//! [`IncomingTls`] reads exactly one TLS record at a time using a two-phase
//! approach: first it peeks the 5-byte TLS record header (with `PEEK|WAITALL`)
//! to learn the record length, then it reads the full record (with `WAITALL`,
//! consuming).  This avoids over-reading past the handshake boundary, which
//! would race with the subsequent kTLS `setsockopt` that installs RX keys.
//! [`OutboundTls`] pipelines a single `send` future.
//!
//! On completion the future returns the finished
//! [`rustls::client::UnbufferedClientConnection`] whose secrets can then be
//! extracted for kTLS.

use std::ops::{Deref, DerefMut};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::{Buf, BufMut};
use error_stack::{Report, ResultExt};
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio::{
    memory::io::{IoBuffer, IoRequirements, UsingIoBufferWrite, using_io_buffer_write},
    net::socket::SocketMethods,
    uring::op::{RecvMsgFlags, SendFlags, UsingBufMutIovec, using_buf_mut},
};
use rustls::{
    ClientConfig, ServerConfig,
    client::UnbufferedClientConnection,
    pki_types::ServerName,
    server::UnbufferedServerConnection,
    unbuffered::{ConnectionState, EncodeError, InsufficientSizeError, UnbufferedStatus},
};

use crate::Error;

/// Initial receive buffer size for handshake messages (4 KiB).
///
/// TLS handshake records are typically well under 4 KiB; the buffer is grown
/// automatically when a record does not fit.
const RECV_BUFFER_SIZE: usize = 4 * 1024;

/// Initial send buffer size for handshake messages (4 KiB).
///
/// `EncodeTlsData` starts with a 4 KiB scratch buffer and reallocates if
/// rustls reports `InsufficientSize`.
const SEND_BUFFER_SIZE: usize = 4 * 1024;

type Result<T, E = Error> = std::result::Result<T, Report<E>>;

/// The outcome of one step through the TLS handshake state machine.
pub(crate) enum HandshakeProgress {
    /// The state machine looped internally (e.g. after the driver called `done()`
    /// on a `TransmitTlsData` state). The poll loop should call `advance` again
    /// immediately.
    Continue,
    /// The state machine encoded `data` bytes that must be written to the peer.
    Encode(Vec<u8>),
    /// The outbound buffer must be flushed. The poll loop must call `advance`
    /// again with `confirmed = true` once flushing is complete.
    Transmit,
    /// The state machine is blocked; it needs more data from the peer.
    NeedData,
    /// The handshake is complete. Call [`TlsHandshakeDriver::into_connection`]
    /// to retrieve the finished connection.
    Done,
}

/// Abstracts over the TLS state machine used during the handshake.
///
/// The separation exists so that [`TlsHandshake`] can be driven by a mock in
/// unit tests without running a real TLS session.
pub(crate) trait TlsHandshakeDriver: Unpin {
    /// The finished connection type returned after the handshake completes.
    type Connection;

    /// Advance the state machine one step using the available incoming bytes.
    ///
    /// `confirmed` must be `true` if and only if the previous call returned
    /// [`HandshakeProgress::Transmit`] and the outbound data has since been
    /// fully sent.  The driver uses this to call `done()` on the
    /// `TransmitTlsData` state and return [`HandshakeProgress::Continue`].
    ///
    /// Returns `(bytes_to_discard, progress)`:
    /// - `bytes_to_discard` is the number of leading bytes in `incoming` that
    ///   the state machine has consumed and that the caller should drop.
    /// - `progress` describes what the poll loop should do next.
    fn advance(
        &mut self,
        incoming: &mut [u8],
        confirmed: bool,
    ) -> (usize, std::result::Result<HandshakeProgress, rustls::Error>);

    /// Consume the driver and return the finished TLS connection.
    ///
    /// Only valid to call after `advance` returned [`HandshakeProgress::Done`].
    fn into_connection(self) -> Self::Connection;
}

impl TlsHandshakeDriver for UnbufferedClientConnection {
    type Connection = UnbufferedClientConnection;

    fn advance(
        &mut self,
        incoming: &mut [u8],
        confirmed: bool,
    ) -> (usize, std::result::Result<HandshakeProgress, rustls::Error>) {
        let UnbufferedStatus { discard, state } = self.process_tls_records(incoming);

        let state = match state {
            Ok(s) => s,
            Err(e) => return (discard, Err(e)),
        };

        let progress = match state {
            ConnectionState::EncodeTlsData(mut encode_state) => {
                let mut buf = vec![0u8; SEND_BUFFER_SIZE];
                let encoded_len = loop {
                    match encode_state.encode(&mut buf) {
                        Ok(n) => break n,
                        Err(EncodeError::InsufficientSize(InsufficientSizeError {
                            required_size,
                        })) => {
                            buf.resize(required_size.max(buf.len() + 1), 0);
                        }
                        Err(EncodeError::AlreadyEncoded) => {
                            panic!("TLS data was already encoded")
                        }
                    }
                };
                buf.truncate(encoded_len);
                Ok(HandshakeProgress::Encode(buf))
            }

            ConnectionState::TransmitTlsData(transmit_state) => {
                if confirmed {
                    // The caller confirmed that the outbound data has been sent;
                    // advance the state machine and let the poll loop continue.
                    transmit_state.done();
                    tracing::trace!("TLS handshake data confirmed as transmitted");
                    Ok(HandshakeProgress::Continue)
                } else {
                    Ok(HandshakeProgress::Transmit)
                }
            }

            ConnectionState::BlockedHandshake => Ok(HandshakeProgress::NeedData),

            ConnectionState::WriteTraffic(_) | ConnectionState::ReadTraffic(_) => {
                Ok(HandshakeProgress::Done)
            }

            ConnectionState::PeerClosed => todo!("TlsHandshakeDriver: PeerClosed"),
            ConnectionState::Closed => todo!("TlsHandshakeDriver: Closed"),
            state => panic!("unexpected TLS handshake state: {state:?}"),
        };

        (discard, progress)
    }

    fn into_connection(self) -> UnbufferedClientConnection {
        self
    }
}

impl TlsHandshakeDriver for UnbufferedServerConnection {
    type Connection = UnbufferedServerConnection;

    fn advance(
        &mut self,
        incoming: &mut [u8],
        confirmed: bool,
    ) -> (usize, std::result::Result<HandshakeProgress, rustls::Error>) {
        let UnbufferedStatus { discard, state } = self.process_tls_records(incoming);

        let state = match state {
            Ok(s) => s,
            Err(e) => return (discard, Err(e)),
        };

        let progress = match state {
            ConnectionState::EncodeTlsData(mut encode_state) => {
                let mut buf = vec![0u8; SEND_BUFFER_SIZE];
                let encoded_len = loop {
                    match encode_state.encode(&mut buf) {
                        Ok(n) => break n,
                        Err(EncodeError::InsufficientSize(InsufficientSizeError {
                            required_size,
                        })) => {
                            buf.resize(required_size.max(buf.len() + 1), 0);
                        }
                        Err(EncodeError::AlreadyEncoded) => {
                            panic!("TLS data was already encoded")
                        }
                    }
                };
                buf.truncate(encoded_len);
                Ok(HandshakeProgress::Encode(buf))
            }

            ConnectionState::TransmitTlsData(transmit_state) => {
                if confirmed {
                    transmit_state.done();
                    tracing::trace!("TLS handshake data confirmed as transmitted");
                    Ok(HandshakeProgress::Continue)
                } else {
                    Ok(HandshakeProgress::Transmit)
                }
            }

            ConnectionState::BlockedHandshake => Ok(HandshakeProgress::NeedData),

            ConnectionState::WriteTraffic(_) | ConnectionState::ReadTraffic(_) => {
                Ok(HandshakeProgress::Done)
            }

            ConnectionState::PeerClosed => todo!("TlsHandshakeDriver: PeerClosed"),
            ConnectionState::Closed => todo!("TlsHandshakeDriver: Closed"),
            state => panic!("unexpected TLS handshake state: {state:?}"),
        };

        (discard, progress)
    }

    fn into_connection(self) -> UnbufferedServerConnection {
        self
    }
}

/// Creates a new [`TlsHandshake`] future for `socket`.
///
/// This is a thin constructor that validates the `client_config` by asking
/// rustls to create an [`UnbufferedClientConnection`] and then wraps it in a
/// [`TlsHandshake`] future.  The actual I/O does not start until the returned
/// future is polled.
///
/// # Arguments
///
/// - `socket` — a reference to the connected socket.  The socket is borrowed
///   for the lifetime of the returned future; it must not be dropped or
///   moved while the future is alive.
/// - `domain` — the server name for SNI and certificate verification.
/// - `client_config` — rustls client configuration shared via `Arc`.
/// - `alpn_protocols` — ALPN protocol identifiers to advertise, in preference
///   order.  Pass an empty `Vec` to omit ALPN.
/// - `recv_requirements` — memory requirements for the receive buffers
///   allocated during the handshake.
///
/// # Errors
///
/// Returns [`Error::InvalidConfiguration`] when `client_config` is rejected
/// by rustls (e.g. the `max_fragment_size` value is out of range).
pub fn handshake<'s, T: SocketMethods>(
    socket: &'s T,
    domain: ServerName<'static>,
    client_config: Arc<ClientConfig>,
    alpn_protocols: Vec<Vec<u8>>,
    recv_requirements: IoRequirements,
) -> Result<TlsHandshake<'s, T>> {
    tracing::debug!(
        ?domain,
        alpn_count = alpn_protocols.len(),
        "Starting TLS client handshake"
    );
    let connection =
        UnbufferedClientConnection::new_with_alpn(client_config, domain, alpn_protocols)
            .change_context(Error::InvalidConfiguration)?;

    Ok(TlsHandshake::new(socket, recv_requirements, connection))
}

/// Creates a new server-side [`TlsHandshake`] future for `socket`.
///
/// This is the server-side counterpart of [`handshake`].  It creates an
/// [`UnbufferedServerConnection`] using the provided `server_config` and wraps
/// it in a [`TlsHandshake`] future.  ALPN protocols are configured in the
/// [`ServerConfig`] itself.
///
/// # Arguments
///
/// - `socket` — a reference to the connected socket.
/// - `server_config` — rustls server configuration shared via `Arc`.
/// - `recv_requirements` — memory requirements for the receive buffers
///   allocated during the handshake.
///
/// # Errors
///
/// Returns [`Error::InvalidConfiguration`] when `server_config` is rejected
/// by rustls.
pub fn accept_handshake<T: SocketMethods>(
    socket: &T,
    server_config: Arc<ServerConfig>,
    recv_requirements: IoRequirements,
) -> Result<TlsHandshake<'_, T, UnbufferedServerConnection>> {
    tracing::debug!("Starting TLS server handshake");
    let connection = UnbufferedServerConnection::new(server_config)
        .change_context(Error::InvalidConfiguration)?;

    Ok(TlsHandshake::new(socket, recv_requirements, connection))
}

/// Future returned by [`handshake`] or [`accept_handshake`].
///
/// Poll this future to drive the TLS handshake to completion.  On success it
/// yields the finished connection whose session secrets can then be extracted
/// for kTLS.
#[derive(derive_more::Debug)]
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub(crate) struct TlsHandshake<
    's,
    T: SocketMethods,
    D: TlsHandshakeDriver = UnbufferedClientConnection,
> {
    #[debug(skip)]
    driver: Option<D>,
    #[pin]
    incoming_tls: IncomingTls<'s, T>,
    #[pin]
    outbound_tls: OutboundTls<'s, T>,
    /// `true` when the previous poll returned [`HandshakeProgress::Transmit`] and
    /// the outbound flush has since completed.  The next call to `driver.advance`
    /// must pass `confirmed = true` so the driver can call `done()`.
    awaiting_done: bool,
}

impl<'s, T: SocketMethods, D: TlsHandshakeDriver> TlsHandshake<'s, T, D> {
    fn new(socket: &'s T, recv_requirements: IoRequirements, driver: D) -> Self {
        Self {
            driver: Some(driver),
            incoming_tls: IncomingTls::new(socket, recv_requirements),
            outbound_tls: OutboundTls::new(socket),
            awaiting_done: false,
        }
    }
}

impl<T: SocketMethods, D: TlsHandshakeDriver> Future for TlsHandshake<'_, T, D> {
    type Output = Result<D::Connection>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        loop {
            this.incoming_tls.as_mut().poll_state(cx)?;

            let driver_ref = this
                .driver
                .as_mut()
                .expect("TlsHandshake polled after completion");
            let confirmed = std::mem::replace(this.awaiting_done, false);

            let (discard, progress) = if let IncomingTlsStateProj::Ready(ready) =
                this.incoming_tls.as_mut().project().state.project()
            {
                let (d, p) = driver_ref.advance(&mut *ready, confirmed);
                if d > 0 {
                    ready.advance(d);
                }
                (d, p)
            } else {
                driver_ref.advance(&mut [], confirmed)
            };

            if discard > 0 {
                this.incoming_tls.as_mut().reclaim_if_consumed();
            }

            match progress.change_context(Error::Tls)? {
                HandshakeProgress::Continue => {}

                HandshakeProgress::Encode(data) => {
                    this.outbound_tls.as_mut().write_encoded(&data);
                }

                HandshakeProgress::Transmit => {
                    this.outbound_tls.as_mut().send(cx, false)?;
                    if this.outbound_tls.as_mut().is_sending() {
                        return Poll::Pending;
                    }
                    *this.awaiting_done = true;
                }

                HandshakeProgress::NeedData => {
                    if !this.incoming_tls.as_mut().more_data_needed(cx)? {
                        return Poll::Pending;
                    }
                }

                HandshakeProgress::Done => {
                    tracing::debug!("TLS handshake completed successfully");
                    let finished_driver = this
                        .driver
                        .take()
                        .expect("TlsHandshake polled after completion");
                    return Poll::Ready(Ok(finished_driver.into_connection()));
                }
            }
        }
    }
}

impl<T: SocketMethods, D: TlsHandshakeDriver> FusedFuture for TlsHandshake<'_, T, D> {
    fn is_terminated(&self) -> bool {
        self.driver.is_none()
    }
}

/// A complete TLS record buffer ready for consumption by rustls.
struct IncomingTlsReady {
    buffer: IoBuffer,
    pos: usize,
}

impl IncomingTlsReady {
    fn advance(&mut self, amount: usize) {
        self.pos += amount;
        assert!(
            self.pos <= self.buffer.as_ref().len(),
            "advanced past buffer end"
        );
    }

    fn is_consumed(&self) -> bool {
        self.pos >= self.buffer.as_ref().len()
    }
}

impl Deref for IncomingTlsReady {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buffer.as_ref()[self.pos..]
    }
}

impl DerefMut for IncomingTlsReady {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.buffer.as_mut()[self.pos..]
    }
}

#[pin_project(project = IncomingTlsStateProj, project_replace = IncomingTlsStateProjOwn)]
enum IncomingTlsState<T: SocketMethods> {
    /// Temporary state during transitions to move the `IoBuffer` out.
    Transitioning,
    /// No in-flight operation. The `IoBuffer` is held here for reuse.
    Idle(IoBuffer),
    /// Peeking at the 5-byte TLS record header (PEEK | WAITALL).
    PeekingHeader(#[pin] T::RecvMsgFuture<'static, UsingBufMutIovec<IoBuffer>>),
    /// Reading the full record (WAITALL, consuming). Carries expected length.
    ReadingRecord(
        #[pin] T::RecvMsgFuture<'static, UsingBufMutIovec<IoBuffer>>,
        usize,
    ),
    /// A complete record is ready for processing.
    Ready(IncomingTlsReady),
}

/// Manages incoming TLS data by reading exactly one record at a time.
///
/// Uses a two-phase approach: peek 5-byte header to learn the record length,
/// then read the full record consuming exactly that many bytes from the socket.
#[derive(derive_more::Debug)]
#[pin_project]
struct IncomingTls<'s, T: SocketMethods> {
    socket: &'s T,
    recv_requirements: IoRequirements,
    #[debug(skip)]
    #[pin]
    state: IncomingTlsState<T>,
}

impl<'s, T: SocketMethods> IncomingTls<'s, T> {
    fn new(socket: &'s T, recv_requirements: IoRequirements) -> Self {
        let buffer = rivio::alloc_io_buffer_with_requirements(RECV_BUFFER_SIZE, recv_requirements);
        Self {
            socket,
            recv_requirements,
            state: IncomingTlsState::Idle(buffer),
        }
    }

    /// Drives the state machine forward by polling in-flight futures.
    fn poll_state(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Result<()> {
        let mut this = self.project();
        loop {
            match this.state.as_mut().project() {
                IncomingTlsStateProj::PeekingHeader(future) => {
                    let Poll::Ready(result) = future.poll(cx) else {
                        return Ok(());
                    };
                    // Future completed; transition state via project_replace.
                    this.state
                        .as_mut()
                        .project_replace(IncomingTlsState::Transitioning);
                    let buffer = result.change_context(Error::IO)?.into_buffer();

                    // Parse TLS record header
                    let header = buffer.as_ref();
                    if header.len() < 5 {
                        return Err(Report::new(Error::IO).attach(
                            "client disconnected during TLS handshake (short header read)",
                        ));
                    }
                    let payload_len = u16::from_be_bytes([header[3], header[4]]) as usize;
                    let record_len = 5 + payload_len;
                    tracing::trace!(record_len, "TLS record header peeked, reading full record");

                    // Reuse or reallocate buffer for full record
                    let mut buffer = if record_len <= buffer.allocated_len() {
                        buffer
                    } else {
                        rivio::alloc_io_buffer_with_requirements(
                            record_len,
                            *this.recv_requirements,
                        )
                    };
                    buffer.reset();
                    buffer.set_capacity(record_len);

                    // Start consuming read for full record.
                    // SAFETY: socket outlives future (same struct), fd is erased to 'static internally.
                    this.state.set(IncomingTlsState::ReadingRecord(
                        unsafe {
                            std::mem::transmute(
                                this.socket
                                    .recvmsg(using_buf_mut(buffer), RecvMsgFlags::WAITALL),
                            )
                        },
                        record_len,
                    ));
                    // Continue loop to poll the new future immediately
                }
                IncomingTlsStateProj::ReadingRecord(future, _) => {
                    let Poll::Ready(result) = future.poll(cx) else {
                        return Ok(());
                    };
                    let old_state = this
                        .state
                        .as_mut()
                        .project_replace(IncomingTlsState::Transitioning);
                    let IncomingTlsStateProjOwn::ReadingRecord(_, expected_len) = old_state else {
                        unreachable!()
                    };
                    let buffer = result.change_context(Error::IO)?.into_buffer();
                    if buffer.as_ref().len() < expected_len {
                        return Err(Report::new(Error::IO).attach(
                            "client disconnected during TLS handshake (incomplete record)",
                        ));
                    }
                    tracing::trace!(
                        record_len = buffer.as_ref().len(),
                        "TLS handshake record received"
                    );
                    this.state
                        .set(IncomingTlsState::Ready(IncomingTlsReady { buffer, pos: 0 }));
                    return Ok(());
                }
                IncomingTlsStateProj::Idle(_)
                | IncomingTlsStateProj::Ready(_)
                | IncomingTlsStateProj::Transitioning => {
                    return Ok(());
                }
            }
        }
    }

    /// Starts a peek from the Idle state.  Returns `true` if data became
    /// available synchronously (i.e. state is now Ready), `false` if the recv
    /// is pending and the caller should return `Poll::Pending`.
    fn more_data_needed(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Result<bool> {
        {
            let state_proj = self.as_mut().project().state.project();
            if !matches!(state_proj, IncomingTlsStateProj::Idle(_)) {
                return Ok(false);
            }
        }

        // Extract the buffer from Idle state via project_replace
        let mut this = self.as_mut().project();
        let old_state = this
            .state
            .as_mut()
            .project_replace(IncomingTlsState::Transitioning);
        let IncomingTlsStateProjOwn::Idle(mut buffer) = old_state else {
            unreachable!()
        };

        // Prepare buffer for 5-byte header peek
        buffer.reset();
        buffer.set_capacity(5);

        // SAFETY: socket outlives future (same struct), fd is erased to 'static internally.
        this.state.set(IncomingTlsState::PeekingHeader(unsafe {
            std::mem::transmute(this.socket.recvmsg(
                using_buf_mut(buffer),
                RecvMsgFlags::PEEK | RecvMsgFlags::WAITALL,
            ))
        }));

        // Poll once to submit and check for synchronous completion
        self.as_mut().poll_state(cx)?;
        let is_ready = matches!(
            self.project().state.project(),
            IncomingTlsStateProj::Ready(_)
        );
        Ok(is_ready)
    }

    /// Transitions Ready -> Idle when the record has been fully consumed.
    fn reclaim_if_consumed(self: Pin<&mut Self>) {
        let mut this = self.project();
        let is_consumed = match this.state.as_ref().get_ref() {
            IncomingTlsState::Ready(ready) => ready.is_consumed(),
            _ => false,
        };
        if is_consumed {
            let old_state = this
                .state
                .as_mut()
                .project_replace(IncomingTlsState::Transitioning);
            let IncomingTlsStateProjOwn::Ready(ready) = old_state else {
                unreachable!()
            };
            this.state.set(IncomingTlsState::Idle(ready.buffer));
        }
    }
}

/// Manages outbound TLS handshake data via a pipelined send future.
///
/// Encoded handshake records are buffered and then flushed asynchronously via
/// [`OutboundTls::send`].  Only one send future is allowed to be in flight at a
/// time; attempting to start a second flush while one is pending panics.
#[derive(derive_more::Debug)]
#[pin_project]
struct OutboundTls<'s, T: SocketMethods> {
    socket: &'s T,
    buffer: Option<IoBuffer>,
    #[debug(skip)]
    #[pin]
    future: Option<T::SendFuture<'static, UsingIoBufferWrite>>,
}

impl<'s, T: SocketMethods> OutboundTls<'s, T> {
    fn new(socket: &'s T) -> Self {
        Self {
            socket,
            buffer: None,
            future: None,
        }
    }
}

impl<T: SocketMethods> OutboundTls<'_, T> {
    /// Appends `data` to the outbound buffer.
    ///
    /// Multiple calls accumulate data until [`OutboundTls::send`] flushes
    /// everything in one go.  This supports servers that produce several
    /// `EncodeTlsData` states before a single `TransmitTlsData`.
    fn write_encoded(self: Pin<&mut Self>, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let this = self.project();
        match this.buffer.as_mut() {
            Some(existing) if existing.remaining_mut() >= data.len() => {
                existing.put_slice(data);
            }
            Some(existing) => {
                // Not enough room: allocate a bigger buffer and copy.
                let needed = existing.as_ref().len() + data.len();
                let mut merged = rivio::alloc_io_buffer(needed);
                merged.put_slice(existing.as_ref());
                merged.put_slice(data);
                *existing = merged;
            }
            None => {
                let mut buffer = rivio::alloc_io_buffer(data.len());
                buffer.put_slice(data);
                *this.buffer = Some(buffer);
            }
        }
    }

    /// Flushes the outbound buffer.  Polls any in-flight send future first; if
    /// it is not yet ready this method panics (the caller must not start a new
    /// flush while one is already in flight).
    ///
    /// If `more` is set the kernel is hinted that more data will follow
    /// (corresponds to `MSG_MORE`).
    fn send(self: Pin<&mut Self>, cx: &mut Context<'_>, more: bool) -> Result<()> {
        let mut this = self.project();

        if let Some(future) = this.future.as_mut().as_pin_mut() {
            let poll = future.poll(cx).map_err(|err| err.change_context(Error::IO));
            this.future.set(None);
            assert!(
                poll?.is_ready(),
                "previous send future is not yet done — concurrent flushes are not allowed"
            );
        }

        if let Some(buffer) = this.buffer.take()
            && buffer.has_remaining()
        {
            let mut flags = SendFlags::default();
            if more {
                flags |= SendFlags::MORE;
            }
            // SAFETY: The socket outlives the future (both are held by this struct).
            // The future's lifetime parameter is purely phantom (the fd is erased to 'static internally).
            let new_future = unsafe {
                std::mem::transmute(this.socket.send(using_io_buffer_write(buffer), flags))
            };
            this.future.set(Some(new_future));
            let pinned = this.future.as_mut().as_pin_mut().unwrap();
            assert!(
                pinned.poll(cx).is_pending(),
                "send future completed synchronously"
            );
        }
        Ok(())
    }

    /// Returns `true` while an in-flight send future has not yet completed.
    fn is_sending(self: Pin<&mut Self>) -> bool {
        self.project().future.is_some()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::RefCell,
        fmt::Debug,
        net::Ipv4Addr,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::Poll,
    };

    use bytes::BufMut;
    use error_stack::Report;
    #[cfg(kernel_5_19)]
    use futures_util::stream::LocalBoxStream;
    use futures_util::{FutureExt, future::LocalBoxFuture};
    #[cfg(kernel_6_0)]
    use rivio::uring::op::{IntoSendZcKind, SendZcKind};
    #[cfg(kernel_6_1)]
    use rivio::uring::op::{
        ProvidedBufferSource, RecvMsgMultishotModifier, RecvMsgMultishotResult, UsingGroup,
    };
    use rivio::{
        memory::io::{IoBuffer, IoRequirements, UsingIoBufferWrite},
        net::socket::SocketMethods,
        uring::{
            AnySocketAddr,
            op::{
                AcceptFlags, IntoRecvKind, IntoRecvMsgKind, IntoSendKind, IntoSendMsgKind,
                RecvFlags, RecvKind, RecvMsgFlags, RecvMsgKind, RecvMsgResult, SendFlags, SendKind,
                SendMsgFlags, SendMsgKind, SocketOpt, SocketOptLevel, SocketOptValue,
                UsingBufMutIovec,
            },
        },
    };
    use rustls::{
        ClientConfig, RootCertStore, client::UnbufferedClientConnection, pki_types::ServerName,
    };

    use crate::{Error, global_crypto_provider};

    use super::{HandshakeProgress, TlsHandshake, TlsHandshakeDriver, handshake};

    type RecvMsgFactory = Box<
        dyn FnMut(
            IoBuffer,
            RecvMsgFlags,
        )
            -> LocalBoxFuture<'static, rivio::Result<RecvMsgResult<AnySocketAddr, IoBuffer>>>,
    >;

    type SendFactory = Box<
        dyn FnMut(
            UsingIoBufferWrite,
            SendFlags,
        )
            -> LocalBoxFuture<'static, rivio::Result<<UsingIoBufferWrite as SendKind>::Ok>>,
    >;

    /// A minimal hand-crafted mock that implements [`SocketMethods`] for testing
    /// the TLS handshake. Only `recvmsg` and `send` are configurable; all other
    /// methods panic if called.
    struct TestSocket {
        recvmsg_fn: RefCell<Option<RecvMsgFactory>>,
        send_fn: RefCell<Option<SendFactory>>,
    }

    impl Debug for TestSocket {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("TestSocket").finish_non_exhaustive()
        }
    }

    impl rivio::uring::fd::AsFd for TestSocket {
        fn as_fd(&self) -> rivio::uring::fd::Fd<'_> {
            rivio::uring::fd::Fd::raw(-1)
        }
    }

    impl TestSocket {
        fn new() -> Self {
            Self {
                recvmsg_fn: RefCell::new(None),
                send_fn: RefCell::new(None),
            }
        }

        fn with_pending_recvmsg(self) -> Self {
            *self.recvmsg_fn.borrow_mut() = Some(Box::new(|_, _| {
                Box::pin(std::future::pending::<
                    rivio::Result<RecvMsgResult<AnySocketAddr, IoBuffer>>,
                >())
            }));
            self
        }

        fn with_pending_send(self) -> Self {
            *self.send_fn.borrow_mut() = Some(Box::new(|_, _| Box::pin(std::future::pending())));
            self
        }

        fn with_error_recvmsg(self) -> Self {
            *self.recvmsg_fn.borrow_mut() = Some(Box::new(|_, _| {
                Box::pin(std::future::ready(Err(Report::new(rivio::Error::IO))))
            }));
            self
        }

        fn with_send_fn(
            self,
            f: impl FnMut(
                UsingIoBufferWrite,
                SendFlags,
            ) -> LocalBoxFuture<
                'static,
                rivio::Result<<UsingIoBufferWrite as SendKind>::Ok>,
            > + 'static,
        ) -> Self {
            *self.send_fn.borrow_mut() = Some(Box::new(f));
            self
        }
    }

    impl SocketMethods for TestSocket {
        type Addr = AnySocketAddr;
        type AcceptResult = Self;

        type BindFuture<'s>
            = LocalBoxFuture<'static, rivio::Result<()>>
        where
            Self: 's;
        type ListenFuture<'s>
            = LocalBoxFuture<'static, rivio::Result<()>>
        where
            Self: 's;
        type AcceptFuture<'s>
            = LocalBoxFuture<'static, rivio::Result<Self>>
        where
            Self: 's;
        #[cfg(kernel_5_19)]
        type AcceptManyStream<'s>
            = LocalBoxStream<'static, rivio::Result<Self>>
        where
            Self: 's;
        type ConnectFuture<'s>
            = LocalBoxFuture<'static, rivio::Result<()>>
        where
            Self: 's;
        type SendFuture<'s, K: SendKind>
            = rivio::recoverable::MockOpFuture<K::Ok, K>
        where
            Self: 's;
        #[cfg(kernel_6_0)]
        type SendZcFuture<'s, K: SendZcKind>
            = rivio::recoverable::MockOpFuture<K::Ok, K>
        where
            Self: 's;
        #[cfg(kernel_6_0)]
        type SendMsgZcFuture<'s, K: SendMsgKind>
            = rivio::recoverable::MockOpFuture<K::Ok, K>
        where
            Self: 's;
        type RecvFuture<'s, K: RecvKind>
            = rivio::recoverable::MockOpFuture<K::Ok, K>
        where
            Self: 's;
        #[cfg(kernel_6_1)]
        type RecvManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
            = LocalBoxStream<'static, rivio::Result<S::Buffer>>
        where
            Self: 's;
        type RecvMsgFuture<'s, K: RecvMsgKind>
            = LocalBoxFuture<'static, rivio::Result<RecvMsgResult<K::Addr, K::Ok, K::CmsgBuffer>>>
        where
            Self: 's;
        type SendMsgFuture<'s, K: SendMsgKind>
            = LocalBoxFuture<'static, rivio::Result<K::Ok>>
        where
            Self: 's;
        #[cfg(kernel_6_1)]
        type RecvMsgManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
            =
            LocalBoxStream<'static, rivio::Result<RecvMsgMultishotResult<AnySocketAddr, S::Buffer>>>
        where
            Self: 's;
        type CloseFuture = LocalBoxFuture<'static, rivio::Result<()>>;
        type SetSocketOptFuture<'s, V: SocketOptValue>
            = LocalBoxFuture<'static, rivio::Result<()>>
        where
            Self: 's;

        fn local_addr(&self) -> Option<Self::Addr> {
            None
        }

        fn peer_addr(&self) -> Option<Self::Addr> {
            None
        }

        fn as_raw_fd(&self) -> std::os::fd::RawFd {
            -1
        }

        fn bind(&self, _: Self::Addr) -> Self::BindFuture<'_> {
            unimplemented!("TestSocket::bind not needed for handshake tests")
        }

        fn listen(&self, _: i32) -> Self::ListenFuture<'_> {
            unimplemented!("TestSocket::listen not needed for handshake tests")
        }

        fn accept(&self, _: AcceptFlags) -> Self::AcceptFuture<'_> {
            unimplemented!("TestSocket::accept not needed for handshake tests")
        }

        #[cfg(kernel_5_19)]
        fn accept_many(&self, _: AcceptFlags) -> Self::AcceptManyStream<'_> {
            unimplemented!("TestSocket::accept_many not needed for handshake tests")
        }

        fn connect(&self, _: Self::Addr) -> Self::ConnectFuture<'_> {
            unimplemented!("TestSocket::connect not needed for handshake tests")
        }

        fn send<K: IntoSendKind + 'static>(
            &self,
            kind: K,
            flags: SendFlags,
        ) -> Self::SendFuture<'_, K::Kind> {
            let mut send_fn = self.send_fn.borrow_mut();
            let f = send_fn
                .as_mut()
                .expect("TestSocket::send called but no send_fn configured");
            let kind = kind.into_send_kind();
            // SAFETY: The handshake only calls send with UsingIoBufferWrite.
            // K::Kind == UsingIoBufferWrite in all test call paths.
            let kind_erased =
                unsafe { std::mem::transmute_copy::<K::Kind, UsingIoBufferWrite>(&kind) };
            std::mem::forget(kind);
            let future = f(kind_erased, flags);
            // SAFETY: K::Ok == <UsingIoBufferWrite as SendKind>::Ok in all test paths.
            #[allow(clippy::type_complexity)]
            let boxed: std::pin::Pin<
                Box<dyn std::future::Future<Output = rivio::Result<<K::Kind as SendKind>::Ok>>>,
            > = unsafe { std::mem::transmute(future) };
            rivio::recoverable::MockOpFuture(boxed, std::marker::PhantomData)
        }

        #[cfg(kernel_6_0)]
        fn send_zc<K: IntoSendZcKind + 'static>(
            &self,
            _: K,
            _: SendFlags,
        ) -> Self::SendZcFuture<'_, K::Kind> {
            unimplemented!("TestSocket::send_zc not needed for handshake tests")
        }

        #[cfg(kernel_6_0)]
        fn sendmsg_zc<K: IntoSendMsgKind + 'static>(
            &self,
            _: K,
            _: SendMsgFlags,
        ) -> Self::SendMsgZcFuture<'_, K::Kind> {
            unimplemented!("TestSocket::sendmsg_zc not needed for handshake tests")
        }

        fn recv<K: IntoRecvKind + 'static>(
            &self,
            _: K,
            _: RecvFlags,
        ) -> Self::RecvFuture<'_, K::Kind> {
            rivio::recoverable::MockOpFuture(
                Box::pin(std::future::ready(Err(Report::new(rivio::Error::IO)))),
                std::marker::PhantomData,
            )
        }

        #[cfg(kernel_6_1)]
        fn recv_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
            &self,
            _: UsingGroup<S>,
            _: RecvFlags,
        ) -> Self::RecvManyStream<'_, S> {
            unimplemented!("TestSocket::recv_many not needed for handshake tests")
        }

        fn recvmsg<K: IntoRecvMsgKind + 'static>(
            &self,
            kind: K,
            flags: RecvMsgFlags,
        ) -> Self::RecvMsgFuture<'_, K::Kind> {
            let mut recvmsg_fn = self.recvmsg_fn.borrow_mut();
            let f = recvmsg_fn
                .as_mut()
                .expect("TestSocket::recvmsg called but no recvmsg_fn configured");
            // SAFETY: The handshake only calls recvmsg with using_buf_mut(IoBuffer).
            // K::Kind == UsingBufMutIovec<IoBuffer> in all test call paths.
            let kind_concrete = kind.into_recv_msg_kind();
            // Downcast the generic kind to UsingBufMutIovec<IoBuffer> via Any.
            let boxed: Box<dyn std::any::Any> = Box::new(kind_concrete);
            let buffer_erased = *boxed
                .downcast::<UsingBufMutIovec<IoBuffer>>()
                .expect("K::Kind must be UsingBufMutIovec<IoBuffer> in handshake tests");
            let buffer = buffer_erased.into_buffer();
            let future = f(buffer, flags);
            // SAFETY: Both source and target are LocalBoxFuture<'static, Result<RecvMsgResult<...>>>
            // with identical output type (AnySocketAddr, IoBuffer, NoCmsg). The only difference
            // is the generic parameter K::Kind vs concrete UsingBufMutIovec<IoBuffer> in the GAT,
            // which doesn't affect the boxed future's layout.
            unsafe { std::mem::transmute(future) }
        }

        fn sendmsg<K: IntoSendMsgKind + 'static>(
            &self,
            _: K,
            _: SendMsgFlags,
        ) -> Self::SendMsgFuture<'_, K::Kind> {
            unimplemented!("TestSocket::sendmsg not needed for handshake tests")
        }

        #[cfg(kernel_6_1)]
        fn recvmsg_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
            &self,
            _: UsingGroup<S>,
            _: usize,
            _: RecvMsgFlags,
            _: RecvMsgMultishotModifier,
        ) -> Self::RecvMsgManyStream<'_, S> {
            unimplemented!("TestSocket::recvmsg_many not needed for handshake tests")
        }

        fn set_socket_opt<V: SocketOptValue>(
            &self,
            _: SocketOptLevel,
            _: SocketOpt,
            _: V,
        ) -> Self::SetSocketOptFuture<'_, V> {
            unimplemented!("TestSocket::set_socket_opt not needed for handshake tests")
        }

        fn close(self) -> Self::CloseFuture {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    fn valid_config() -> Arc<ClientConfig> {
        Arc::new(
            ClientConfig::builder_with_provider(global_crypto_provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(RootCertStore::empty())
                .with_no_client_auth(),
        )
    }

    fn make_test_connection() -> UnbufferedClientConnection {
        UnbufferedClientConnection::new_with_alpn(
            valid_config(),
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            vec![],
        )
        .expect("test connection creation should succeed")
    }

    fn make_pending_recv_socket() -> TestSocket {
        TestSocket::new().with_pending_recvmsg()
    }

    fn make_pending_socket() -> TestSocket {
        TestSocket::new().with_pending_recvmsg().with_pending_send()
    }

    /// A test double that replays a pre-programmed sequence of
    /// [`HandshakeProgress`] values.
    struct MockTlsHandshakeDriver {
        actions: std::vec::IntoIter<(usize, std::result::Result<HandshakeProgress, rustls::Error>)>,
        connection: Option<UnbufferedClientConnection>,
    }

    impl MockTlsHandshakeDriver {
        fn new(
            actions: Vec<(usize, std::result::Result<HandshakeProgress, rustls::Error>)>,
            connection: UnbufferedClientConnection,
        ) -> Self {
            Self {
                actions: actions.into_iter(),
                connection: Some(connection),
            }
        }
    }

    impl TlsHandshakeDriver for MockTlsHandshakeDriver {
        type Connection = UnbufferedClientConnection;

        fn advance(
            &mut self,
            _incoming: &mut [u8],
            _confirmed: bool,
        ) -> (usize, std::result::Result<HandshakeProgress, rustls::Error>) {
            self.actions
                .next()
                .expect("MockTlsHandshakeDriver ran out of actions")
        }

        fn into_connection(mut self) -> UnbufferedClientConnection {
            self.connection
                .take()
                .expect("MockTlsHandshakeDriver has no pre-built connection")
        }
    }

    type HandshakeResult = crate::handshake::Result<UnbufferedClientConnection>;

    fn poll_once<
        T: SocketMethods,
        D: TlsHandshakeDriver<Connection = UnbufferedClientConnection>,
    >(
        hs: &mut TlsHandshake<'_, T, D>,
    ) -> Option<HandshakeResult> {
        // SAFETY: `hs` is a mutable reference to a stack-pinned value in all
        // callers (the `TlsHandshake` is created on the stack and never moved
        // after the first poll). `pin_project` guarantees structural pinning.
        unsafe { Pin::new_unchecked(hs) }.now_or_never()
    }

    #[test_log::test]
    fn test_driver_fresh_connection_encodes_client_hello() {
        let mut connection = make_test_connection();

        let (discard, progress) = connection.advance(&mut [], false);

        assert_eq!(discard, 0, "no incoming bytes should be consumed");
        let HandshakeProgress::Encode(data) = progress.expect("should not error") else {
            panic!("expected Encode on a fresh connection");
        };
        assert!(!data.is_empty(), "ClientHello must not be empty");
    }

    #[test_log::test]
    fn test_driver_encode_followed_by_transmit() {
        let mut connection = make_test_connection();

        let (_, progress) = connection.advance(&mut [], false);
        assert!(
            matches!(progress, Ok(HandshakeProgress::Encode(_))),
            "first advance should produce Encode"
        );

        let (discard, progress) = connection.advance(&mut [], false);
        assert_eq!(discard, 0, "no bytes consumed on Transmit");
        assert!(
            matches!(progress, Ok(HandshakeProgress::Transmit)),
            "second advance should produce Transmit"
        );
    }

    #[test_log::test]
    fn test_driver_confirmed_advances_past_transmit_state() {
        let mut connection = make_test_connection();

        let _ = connection.advance(&mut [], false);
        let _ = connection.advance(&mut [], false);

        let (_, progress) = connection.advance(&mut [], true);
        assert!(
            matches!(progress, Ok(HandshakeProgress::Continue)),
            "advance with confirmed=true should call done() and return Continue"
        );
    }

    #[test_log::test]
    fn test_tls_error_propagates_as_error_tls() {
        let socket = make_pending_recv_socket();
        let error = rustls::Error::General("synthetic TLS error".into());
        let driver = MockTlsHandshakeDriver::new(vec![(0, Err(error))], make_test_connection());
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs).expect("future should resolve immediately on a TLS error");
        let err = result.err().expect("expected an error from TLS failure");
        assert!(
            matches!(err.current_context(), Error::Tls),
            "TLS error must be wrapped in Error::Tls"
        );
    }

    #[test_log::test]
    fn test_done_resolves_with_connection() {
        let socket = make_pending_recv_socket();
        let driver = MockTlsHandshakeDriver::new(
            vec![(0, Ok(HandshakeProgress::Done))],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs).expect("future should resolve immediately on Done");
        assert!(result.is_ok(), "Done must produce Ok");
    }

    #[test_log::test]
    #[ignore = "async state machine drop segfaults after IoBuffer size reduction; needs miri investigation"]
    fn test_need_data_returns_pending() {
        let socket = make_pending_recv_socket();
        let driver = MockTlsHandshakeDriver::new(
            vec![(0, Ok(HandshakeProgress::NeedData))],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs);
        assert!(
            result.is_none(),
            "NeedData with no buffered data must leave the future Pending"
        );
    }

    #[test_log::test]
    fn test_encode_then_transmit_is_pending_while_sending() {
        let socket = make_pending_socket();
        let driver = MockTlsHandshakeDriver::new(
            vec![
                (
                    0,
                    Ok(HandshakeProgress::Encode(vec![0xde, 0xad, 0xbe, 0xef])),
                ),
                (0, Ok(HandshakeProgress::Transmit)),
            ],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs);
        assert!(
            result.is_none(),
            "future must be Pending while the send future is in flight"
        );
    }

    #[test_log::test]
    #[ignore = "async state machine drop segfaults after IoBuffer size reduction; needs miri investigation"]
    fn test_recv_io_error_propagates_as_error_io() {
        let socket = TestSocket::new().with_error_recvmsg();
        let driver = MockTlsHandshakeDriver::new(
            vec![(0, Ok(HandshakeProgress::NeedData))],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs).expect("future should resolve immediately on recv error");
        let err = result.err().expect("expected an error from recv failure");
        assert!(
            matches!(err.current_context(), Error::IO),
            "recv error must be wrapped in Error::IO, got {err:?}"
        );
    }

    #[test_log::test]
    fn test_async_send_completes_on_second_poll() {
        let send_ready = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&send_ready);
        let socket = TestSocket::new()
            .with_pending_recvmsg()
            .with_send_fn(move |_, _| {
                let flag = Arc::clone(&flag);
                Box::pin(std::future::poll_fn(move |_| {
                    if flag.load(Ordering::Relaxed) {
                        Poll::Ready(Ok((IoBuffer::empty(), 0u64)))
                    } else {
                        Poll::Pending
                    }
                }))
            });
        let driver = MockTlsHandshakeDriver::new(
            vec![
                (
                    0,
                    Ok(HandshakeProgress::Encode(vec![0xde, 0xad, 0xbe, 0xef])),
                ),
                (0, Ok(HandshakeProgress::Transmit)),
                (0, Ok(HandshakeProgress::Transmit)),
                (0, Ok(HandshakeProgress::Done)),
            ],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        assert!(
            poll_once(&mut hs).is_none(),
            "future must be Pending while the send is in flight"
        );

        send_ready.store(true, Ordering::Relaxed);
        let result = poll_once(&mut hs).expect("future should resolve once the send completes");
        assert!(
            result.is_ok(),
            "handshake must succeed after the send drains"
        );
    }

    #[test_log::test]
    fn test_valid_config_creates_handshake_future() {
        let socket = TestSocket::new();
        let result = handshake(
            &socket,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            valid_config(),
            vec![],
            IoRequirements::default(),
        );
        assert!(
            result.is_ok(),
            "valid config should create handshake future: {result:?}"
        );
    }

    #[test_log::test]
    fn test_valid_config_with_alpn_creates_handshake_future() {
        let socket = TestSocket::new();
        let result = handshake(
            &socket,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            valid_config(),
            vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            IoRequirements::default(),
        );
        assert!(
            result.is_ok(),
            "config with ALPN protocols should also create handshake future: {result:?}"
        );
    }

    #[test_log::test]
    fn test_invalid_max_fragment_size_returns_configuration_error() {
        let socket = TestSocket::new();
        let mut config = ClientConfig::builder_with_provider(global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(RootCertStore::empty())
            .with_no_client_auth();
        config.max_fragment_size = Some(32 * 1024);

        let err = handshake(
            &socket,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            Arc::new(config),
            vec![],
            IoRequirements::default(),
        )
        .expect_err("oversized max_fragment_size should be rejected");
        assert!(
            matches!(err.current_context(), Error::InvalidConfiguration),
            "error must be InvalidConfiguration, got {err:?}"
        );
    }

    /// Helper to create a `TestSocket` whose `recvmsg` immediately returns the
    /// buffer with `n` bytes "received" (simulated via `advance_mut`).
    fn socket_with_short_recv(n: usize) -> TestSocket {
        let socket = TestSocket::new();
        *socket.recvmsg_fn.borrow_mut() = Some(Box::new(move |mut buf, _flags| {
            if n > 0 {
                // SAFETY: simulates kernel writing n bytes into the buffer.
                unsafe { buf.advance_mut(n) };
            }
            let result = RecvMsgResult::new(
                AnySocketAddr::default(),
                buf,
                // SAFETY: msghdr is repr(C) and zero-initialized is valid for tests.
                unsafe { std::mem::zeroed() },
                None,
                None,
            );
            Box::pin(std::future::ready(Ok(result)))
        }));
        socket
    }

    #[test_log::test]
    fn test_peek_eof_returns_io_error() {
        let socket = socket_with_short_recv(0);
        let driver = MockTlsHandshakeDriver::new(
            vec![(0, Ok(HandshakeProgress::NeedData))],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs).expect("future should resolve on short recv");
        let err = result
            .err()
            .expect("EOF during header peek must be an error");
        assert!(
            matches!(err.current_context(), Error::IO),
            "expected Error::IO, got {err:?}"
        );
    }

    #[test_log::test]
    fn test_peek_short_read_returns_io_error() {
        let socket = socket_with_short_recv(3);
        let driver = MockTlsHandshakeDriver::new(
            vec![(0, Ok(HandshakeProgress::NeedData))],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs).expect("future should resolve on short recv");
        let err = result
            .err()
            .expect("short header peek (3 bytes) must be an error");
        assert!(
            matches!(err.current_context(), Error::IO),
            "expected Error::IO, got {err:?}"
        );
    }

    #[test_log::test]
    fn test_record_read_short_returns_io_error() {
        // Phase 1: peek returns a valid 5-byte TLS record header.
        // Header: content_type=0x16 (handshake), version=0x0303 (TLS 1.2),
        //         payload_length=5 → record_len = 10.
        // Phase 2: the full record read returns only 4 bytes (less than 10).
        let call_count = RefCell::new(0usize);
        let socket = TestSocket::new();
        *socket.recvmsg_fn.borrow_mut() = Some(Box::new(move |mut buf, _flags| {
            let call = *call_count.borrow();
            *call_count.borrow_mut() += 1;
            let n = if call == 0 {
                // First call: peek header — write 5 valid header bytes.
                let header: &[u8] = &[0x16, 0x03, 0x03, 0x00, 0x05];
                buf.chunk_mut()[..5].copy_from_slice(header);
                5
            } else {
                // Second call: record read — simulate short read (4 bytes < 10 expected).
                4
            };
            // SAFETY: simulates kernel writing n bytes.
            unsafe { buf.advance_mut(n) };
            let result = RecvMsgResult::new(
                AnySocketAddr::default(),
                buf,
                // SAFETY: msghdr is repr(C); zero-initialized is valid for test assertions.
                unsafe { std::mem::zeroed() },
                None,
                None,
            );
            Box::pin(std::future::ready(Ok(result)))
        }));

        let driver = MockTlsHandshakeDriver::new(
            vec![(0, Ok(HandshakeProgress::NeedData))],
            make_test_connection(),
        );
        let mut hs = TlsHandshake::new(&socket, IoRequirements::default(), driver);

        let result = poll_once(&mut hs).expect("future should resolve on short record read");
        let err = result
            .err()
            .expect("incomplete record read must be an error");
        assert!(
            matches!(err.current_context(), Error::IO),
            "expected Error::IO, got {err:?}"
        );
    }
}
