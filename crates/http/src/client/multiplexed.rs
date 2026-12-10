//! Concurrent HTTP/2 connection handle.
//!
//! [`MultiplexedConnection`] allows multiple concurrent requests over a single
//! HTTP/2 connection. Each [`send(&self)`](MultiplexedConnection::send) call
//! allocates a new HTTP/2 stream. A semaphore limits concurrency to the number
//! of streams requested at creation time.
//!
//! # Wire serialization
//!
//! Concurrency in `send` is at the level of **in-flight HTTP/2 streams**, not
//! interleaved frame bytes. The connection's driver task is the sole reader of
//! the socket and dispatches frames into per-stream mpsc channels; the write
//! mutex serializes outgoing frame sends. Tail latency on the slowest of
//! `num_streams` concurrent sends therefore grows with the number of in-flight
//! streams, not with `num_streams` alone.
//!
//! # Shared connections
//!
//! Two `MultiplexedConnection`s for the same origin may share the same
//! `Rc<Http2Connection>` (typical when [`PoolConfig::max_h2_connections`](
//! crate::client::pool::PoolConfig) is 1). Both then enforce **only** their
//! own local `num_streams` semaphores — the connection additionally enforces the
//! peer's `SETTINGS_MAX_CONCURRENT_STREAMS`. When the sum of `num_streams`
//! across handles exceeds the connection's capacity, `send` calls block inside
//! [`Http2Connection::allocate_stream_id`](crate::codec::http2::connection::Http2Connection::allocate_stream_id)
//! until a slot frees up or the peer raises the limit. Callers see
//! [`ClientError::ConnectionClosing`]
//! only when the connection is genuinely going away (peer GOAWAY or
//! local close), never for transient saturation.
//!
//! # Example
//!
//! ```no_run
//! use rivio_http::prelude::*;
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::builder()
//!         .pool(PoolConfig::default())
//!         .build();
//!
//!     // Acquire a multiplexed connection allowing up to 4 concurrent streams.
//!     let mc = client
//!         .multiplexed_connection(4, "https://api.example.com/")
//!         .await
//!         .unwrap();
//!
//!     // MultiplexedConnection does not yet expose a request/send API directly.
//!     // Use Client::request() for now, which picks up pooled HTTP/2 connections
//!     // automatically.
//!     println!("available streams: {}", mc.available_streams());
//! }
//! ```

use std::fmt;
use std::mem::ManuallyDrop;
use std::rc::{Rc, Weak};

use error_stack::Report;
use rivio::net::socket::SocketMethods;
use rivio::sync::Semaphore;
use rivio_service::Service;

use crate::body::incoming::BoundIncomingBody;
use crate::body::outgoing::BoxBody;
use crate::client::error::ClientError;
use crate::client::pool::Pool;
use crate::client::request_types::ConnectionRequest;
use crate::codec::http2::connection::{Http2Connection, MuxState};
use crate::method::Method;
use crate::origin::Origin;
use crate::request::OutgoingRequest;
use crate::request_builder::{RequestBuilder, extract_host, split_uri};
use crate::response::{IncomingResponse, Response};
use crate::version::Version;

/// A concurrent HTTP/2 connection handle.
///
/// Acquired via [`Client::multiplexed_connection`](super::Client::multiplexed_connection).
/// Allows `num_streams` concurrent in-flight requests via `send(&self)`.
/// Each call allocates a new HTTP/2 stream on the underlying multiplexed
/// connection.
///
/// The semaphore blocks `send` when all stream slots are in use. Slots are
/// released when the [`BoundIncomingBody`] is dropped.
///
/// # Drop / explicit close
///
/// When this handle is dropped, the user-handle count is decremented; when
/// it reaches zero, the driver task is signalled to send GOAWAY and exit.
///
/// [`close()`](MultiplexedConnection::close) provides the same explicit
/// teardown path that [`Connection::close()`](super::Connection::close)
/// offers: evicts the connection from the pool when this handle is the only
/// non-pool reference, signals shutdown, and returns immediately.
///
/// `S: SocketMethods` is required because `Drop` may need to interact with
/// the connection driver carrying an `Rc<Http2Connection<S>>`; Rust forces
/// `Drop` impls to share trait bounds with the struct definition. The extra
/// `'static` lifetime bound lives only on the `Drop` impl.
pub struct MultiplexedConnection<S: SocketMethods> {
    pub(crate) fields: ManuallyDrop<MultiplexedConnectionFields<S>>,
}

/// Inner fields of [`MultiplexedConnection<S>`], wrapped in [`ManuallyDrop`]
/// so that `close()` can take ownership of them without invoking the `Drop`
/// impl.
pub(crate) struct MultiplexedConnectionFields<S: SocketMethods> {
    pub(crate) conn: Rc<Http2Connection<S>>,
    pub(crate) semaphore: Rc<Semaphore>,
    pub(crate) pool: Option<Weak<Pool<S>>>,
    pub(crate) pool_key: Option<Origin>,
    pub(crate) request_service: super::request_service::RequestService<S>,
}

impl<S: SocketMethods> fmt::Debug for MultiplexedConnection<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiplexedConnection")
            .field("available_streams", &self.available_streams())
            .finish_non_exhaustive()
    }
}

impl<S: SocketMethods + 'static> Drop for MultiplexedConnection<S> {
    fn drop(&mut self) {
        // SAFETY: This is the `Drop` impl; `self.fields` is not accessed
        // again after this point.
        let fields = unsafe { ManuallyDrop::take(&mut self.fields) };

        // Decrement the user-handle count. When the last handle drops to
        // 0, signal the driver task to send GOAWAY and exit.
        if fields.conn.remove_user_handle() == 0 {
            fields.conn.signal_shutdown();
        }
        // `fields.semaphore` drops normally.
    }
}

impl<S: SocketMethods> MultiplexedConnection<S> {
    /// Number of streams that can be issued **right now** without
    /// blocking on either the local semaphore or the shared HTTP/2
    /// connection.
    ///
    /// Returns `min(local_semaphore_permits, conn.available_capacity())`.
    /// Under shared-connection usage (two `MultiplexedConnection` handles on
    /// the same `Rc<Http2Connection>`) the local semaphore alone is not enough
    /// to predict whether `send` will succeed without waiting — the connection
    /// also enforces the peer's `SETTINGS_MAX_CONCURRENT_STREAMS`. This
    /// accessor reports the effective minimum.
    ///
    /// The value is racy with respect to concurrent allocations and
    /// stream-completions; treat it as a hint, not a contract.
    #[allow(clippy::cast_possible_truncation)] // bounded by num_streams: u32 at construction
    pub fn available_streams(&self) -> u32 {
        let local = self.fields.semaphore.available_permits() as u32;
        let global = self.fields.conn.available_capacity();
        local.min(global)
    }

    /// Whether the underlying connection has received GOAWAY.
    pub fn is_draining(&self) -> bool {
        self.fields.conn.state() == MuxState::Draining
    }

    /// Creates a multiplexed connection with the given stream limit.
    pub(crate) fn new(
        conn: Rc<Http2Connection<S>>,
        num_streams: u32,
        pool: Option<Weak<Pool<S>>>,
        pool_key: Option<Origin>,
        request_service: super::request_service::RequestService<S>,
    ) -> Self {
        conn.add_user_handle();
        Self {
            fields: ManuallyDrop::new(MultiplexedConnectionFields {
                conn,
                semaphore: Rc::new(Semaphore::new(num_streams as usize)),
                pool,
                pool_key,
                request_service,
            }),
        }
    }

    /// Creates a request builder for the given method and URI.
    ///
    /// Returns a [`ConnectionRequest`]
    /// that writes headers into a pre-allocated buffer. Call `.header()` to
    /// append headers, then `.send(body)` to allocate an HTTP/2 stream and
    /// dispatch.
    ///
    /// Takes `&self` — multiple concurrent requests are allowed on a
    /// multiplexed HTTP/2 connection (up to the stream limit configured at
    /// creation time). Each `.send()` acquires a semaphore permit.
    ///
    /// # URI handling
    ///
    /// Same as [`Connection::request`](super::Connection::request): absolute
    /// URIs have authority stripped and Host injected; relative paths are
    /// written as-is.
    pub fn request(&self, method: Method, uri: &str) -> ConnectionRequest<'_, S> {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::H2);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        ConnectionRequest::from_multiplexed(self, builder)
    }

    /// Shorthand for `self.request(Method::Get, uri)`.
    pub fn get(&self, uri: &str) -> ConnectionRequest<'_, S> {
        self.request(Method::Get, uri)
    }

    /// Shorthand for `self.request(Method::Post, uri)`.
    pub fn post(&self, uri: &str) -> ConnectionRequest<'_, S> {
        self.request(Method::Post, uri)
    }

    /// Shorthand for `self.request(Method::Put, uri)`.
    pub fn put(&self, uri: &str) -> ConnectionRequest<'_, S> {
        self.request(Method::Put, uri)
    }

    /// Shorthand for `self.request(Method::Delete, uri)`.
    pub fn delete(&self, uri: &str) -> ConnectionRequest<'_, S> {
        self.request(Method::Delete, uri)
    }

    /// Shorthand for `self.request(Method::Head, uri)`.
    pub fn head(&self, uri: &str) -> ConnectionRequest<'_, S> {
        self.request(Method::Head, uri)
    }

    pub(crate) async fn do_send(
        &self,
        request: OutgoingRequest<BoxBody<S>>,
    ) -> Result<IncomingResponse<BoundIncomingBody<'_, S>>, Report<ClientError>> {
        // Short-circuit when the mux is already dead: avoids consuming a
        // semaphore permit on a request that `send_request` would refuse
        // at `allocate_stream_id` anyway. The check is racy with respect
        // to a concurrent state transition, but the inner check is the
        // source of truth — the precheck just spares the common case.
        if self.fields.conn.state() != MuxState::Active {
            tracing::trace!("H2 mux connection is closing, refusing send");
            return Err(Report::new(ClientError::ConnectionClosing));
        }

        let permit = self.fields.semaphore.clone().acquire_owned().await;

        let sendable = super::request_service::SendableRequest {
            conn_inner: super::connection::ConnectionInner::Http2 {
                conn: self.fields.conn.clone(),
            },
            #[cfg(feature = "http1")]
            pool: self.fields.pool.clone(),
            origin: self.fields.pool_key.clone(),
            request,
        };

        let work = self.fields.request_service.call(sendable).await?;
        let response = work.await?;
        let (parts, body) = response.into_parts();
        Ok(Response::from_parts(
            parts,
            BoundIncomingBody::with_permit(body, permit),
        ))
    }
}

impl<S: SocketMethods + 'static> MultiplexedConnection<S> {
    /// Closes this multiplexed connection gracefully and waits for the
    /// close to complete.
    ///
    /// Mirrors [`Connection::close()`](super::Connection::close) for the
    /// HTTP/2 arm:
    ///
    /// * **Sole owner (`strong_count == 1`)** — decrements the user-handle
    ///   count to 0, which signals the driver task to send `GOAWAY(NO_ERROR)`
    ///   and exit.
    /// * **Pool + this handle (`strong_count == 2`)** — evicts the pool's
    ///   `Rc` first, then proceeds as the sole-owner case.
    /// * **Shared with another handle (`strong_count > 2`)** — best-effort
    ///   no-op `Ok(())`; this handle releases its `Rc`, surviving holders
    ///   keep using the connection, and the eventual last-handle drop runs
    ///   the silent close.
    ///
    /// `BoundIncomingBody`'s `'conn` lifetime structurally prevents an
    /// outstanding body at this point, so a refcount > 2 always means
    /// another `Connection<S>` or `MultiplexedConnection<S>` holder.
    ///
    /// # Errors
    ///
    /// * [`ClientError::Io`] — the socket close itself failed.
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn close(mut self) -> Result<(), Report<ClientError>> {
        // SAFETY: take fields and forget self so the Drop impl never runs
        // on already-moved data.
        let fields = unsafe { ManuallyDrop::take(&mut self.fields) };
        std::mem::forget(self);

        // If the pool also holds the connection, evict its `Rc` so we can
        // signal shutdown cleanly.
        if Rc::strong_count(&fields.conn) == 2
            && let Some(key) = fields.pool_key.as_ref()
            && let Some(pool) = fields.pool.as_ref().and_then(Weak::upgrade)
        {
            pool.evict_h2(key, &fields.conn);
        }

        // Decrement user_handles. If we are the last user handle, signal
        // shutdown — the driver task will send GOAWAY and exit. With the
        // driver model we don't await the socket close here because the
        // driver owns the socket.
        if fields.conn.remove_user_handle() == 0 {
            fields.conn.signal_shutdown();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use super::*;
    use crate::body::outgoing::Empty;
    use crate::client::http2;
    use crate::client::request_service;
    use crate::codec::http2::connection::Http2Connection;
    use crate::codec::http2::frame::{FrameType, flags};
    use crate::codec::http2::settings::Settings;
    use crate::request::OutgoingRequest;
    use crate::request_builder::{RequestBuilder, extract_host, split_uri};
    use crate::server::Http2Config;
    use crate::tests::utils::TestSocket;

    fn make_h2_request(method: Method, uri: &str) -> OutgoingRequest<BoxBody<TestSocket>> {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::H2);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        builder.body(BoxBody::new(Empty))
    }

    #[allow(clippy::cast_possible_truncation)]
    fn build_frame(
        frame_type: FrameType,
        frame_flags: u8,
        stream_id: u32,
        payload: &[u8],
    ) -> Vec<u8> {
        let len = payload.len();
        let mut frame = Vec::with_capacity(9 + len);
        frame.push((len >> 16) as u8);
        frame.push((len >> 8) as u8);
        frame.push(len as u8);
        frame.push(frame_type as u8);
        frame.push(frame_flags);
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn settings_frame() -> Vec<u8> {
        build_frame(FrameType::Settings, 0, 0, &[])
    }

    fn settings_ack() -> Vec<u8> {
        build_frame(FrameType::Settings, flags::ACK, 0, &[])
    }

    fn test_request_service() -> request_service::RequestService<TestSocket> {
        rivio_service::util::SharedService::new(request_service::RawSendService)
    }

    async fn make_conn() -> Rc<Http2Connection<TestSocket>> {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame());
        socket.enqueue_recv(&settings_ack());
        http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap()
    }

    /// `MultiplexedConnection::Drop` decrements the `user_handles` count.
    #[rivio::test(test = test_log::test)]
    async fn test_mc_drop_decrements_user_handles() {
        let conn = make_conn().await;
        assert_eq!(conn.user_handle_count(), 0);
        let mc =
            MultiplexedConnection::new(Rc::clone(&conn), 4, None, None, test_request_service());
        assert_eq!(conn.user_handle_count(), 1);
        drop(mc);
        assert_eq!(conn.user_handle_count(), 0);
        drop(conn);
        let _ = rivio::time::Timer::new(Duration::ZERO).await;
    }

    /// `send` short-circuits when the connection is no longer `Active`.
    #[rivio::test(test = test_log::test)]
    async fn test_mc_send_short_circuits_when_draining() {
        let conn = make_conn().await;
        // Drive the conn to `Draining` directly.
        conn.set_state_draining();
        assert_eq!(conn.state(), MuxState::Draining);

        let mc = MultiplexedConnection::new(conn, 2, None, None, test_request_service());
        let permits_before = mc.available_streams();

        let err = mc
            .do_send(make_h2_request(Method::Get, "https://example.com/"))
            .await
            .unwrap_err();
        assert!(matches!(
            err.current_context(),
            ClientError::ConnectionClosing
        ));
        assert_eq!(mc.available_streams(), permits_before);
    }

    /// `close()` on a sole-owner MC signals shutdown and returns Ok.
    #[rivio::test(test = test_log::test)]
    async fn test_mc_close_sole_owner_returns_ok() {
        let conn = make_conn().await;
        let mc = MultiplexedConnection::new(conn, 4, None, None, test_request_service());
        mc.close().await.unwrap();
    }

    /// Sanity: an empty MC (never used) drops cleanly.
    #[rivio::test(test = test_log::test)]
    async fn test_mc_drop_without_use_is_clean() {
        let conn = make_conn().await;
        let mc = MultiplexedConnection::new(conn, 8, None, None, test_request_service());
        drop(mc);
        let _ = rivio::time::Timer::new(Duration::ZERO).await;
    }

    /// `available_streams` reports `min(local, global)`. Under shared
    /// connection (two MC handles), allocations through one are visible
    /// to the other.
    #[rivio::test(test = test_log::test)]
    async fn test_mc_available_streams_reflects_global_capacity() {
        let peer_settings = Settings {
            max_concurrent_streams: Some(2),
            ..Settings::default()
        };
        let local_settings = Settings::default();
        let (write_tx, _write_rx) = rivio::channel::mpsc::unbounded();
        let (events_tx, _events_rx) = rivio::channel::mpsc::channel(64);
        let conn = Rc::new(Http2Connection::new(
            TestSocket::new(),
            peer_settings,
            &local_settings,
            &Http2Config::default(),
            &[],
            false,
            write_tx,
            events_tx,
        ));

        let mc_a =
            MultiplexedConnection::new(Rc::clone(&conn), 2, None, None, test_request_service());
        let mc_b =
            MultiplexedConnection::new(Rc::clone(&conn), 2, None, None, test_request_service());

        assert_eq!(mc_a.available_streams(), 2);
        assert_eq!(mc_b.available_streams(), 2);

        let _ = conn.allocate_stream_id().await;
        let _ = conn.allocate_stream_id().await;

        assert_eq!(mc_a.available_streams(), 0);
        assert_eq!(mc_b.available_streams(), 0);

        drop(mc_a);
        drop(mc_b);
        drop(conn);
        let _ = rivio::time::Timer::new(Duration::ZERO).await;
    }
}
