//! Connection pool for HTTP/1.1 and HTTP/2 connections.
//!
//! [`Pool`] manages idle HTTP/1.1 sockets and active HTTP/2 multiplexed
//! connections keyed by origin. Eviction is lazy — stale connections are
//! discarded at checkout time, not via background timers.

#[cfg(feature = "http2")]
mod connection_set;
#[cfg(feature = "http1")]
mod idle_connections;
pub(crate) mod service;

use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

#[cfg(feature = "http1")]
use std::rc::Weak;

use rivio::net::socket::SocketMethods;
use rivio::sync::Mutex;
use rivio::uring::op::RecvFlags;
use rivio::uring::utils::MutCell;

use crate::origin::Origin;

#[cfg(feature = "http1")]
use crate::codec::http1::state::{Http1ConnState, Http1Health};

#[cfg(feature = "http2")]
use crate::codec::http2::connection::Http2Connection;

#[cfg(feature = "http2")]
use self::connection_set::ConnectionSet;
#[cfg(feature = "http1")]
use self::idle_connections::IdleConnections;

/// Configuration for the connection pool.
///
/// Controls how many idle connections are kept, how long they survive, and
/// the maximum number of concurrent HTTP/2 connections per origin.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use rivio_http::client::PoolConfig;
///
/// // Defaults: 8 idle HTTP/1.1, 90s timeout, 1 HTTP/2 per origin
/// let config = PoolConfig::default();
///
/// // Custom: fewer idle connections, shorter timeout
/// let config = PoolConfig {
///     max_idle_per_origin: 4,
///     idle_timeout: Duration::from_secs(30),
///     max_h2_connections: 2,
/// };
/// ```
#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Maximum idle HTTP/1.1 connections per origin (default: 8).
    pub max_idle_per_origin: usize,
    /// How long an idle connection survives before eviction (default: 90s).
    pub idle_timeout: Duration,
    /// Maximum HTTP/2 connections per origin (default: 1).
    pub max_h2_connections: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_idle_per_origin: 8,
            idle_timeout: Duration::from_secs(90),
            max_h2_connections: 1,
        }
    }
}

/// Result of a pool checkout.
pub(crate) enum Checkout<S: SocketMethods> {
    /// An HTTP/2 driver-backed connection with available stream capacity.
    #[cfg(feature = "http2")]
    Http2(Rc<Http2Connection<S>>),
    /// An idle HTTP/1.1 socket-state.
    #[cfg(feature = "http1")]
    Http1(Rc<Http1ConnState<S>>),
}

/// Per-origin connection state.
struct OriginPool<S: SocketMethods> {
    #[cfg(feature = "http2")]
    h2: ConnectionSet<S>,
    #[cfg(feature = "http1")]
    h1: IdleConnections<S>,
}

impl<S: SocketMethods> OriginPool<S> {
    fn new() -> Self {
        Self {
            #[cfg(feature = "http2")]
            h2: ConnectionSet::new(),
            #[cfg(feature = "http1")]
            h1: IdleConnections::new(),
        }
    }
}

/// Connection pool keyed by origin.
///
/// Always used as `Rc<Pool<S>>`. Bodies hold `Weak<Pool<S>>` for return.
///
/// `S: SocketMethods` is required so the [`Drop`] impl can signal shutdown
/// on every pooled HTTP/2 connection at client teardown — Rust forces
/// `Drop` impls to share trait bounds with the struct definition.
/// The `'static` bound lives only on the `Drop` impl.
pub(crate) struct Pool<S: SocketMethods> {
    origins: MutCell<HashMap<Origin, OriginPool<S>>>,
    /// Per-origin dialing serialization.
    ///
    /// When two tasks call `client.connection()` for the same origin and the
    /// pool currently has nothing for that key, only one of them should
    /// dial. The second one should wait, then re-check the pool (and use
    /// the now-registered connection). The map of `Rc<Mutex<()>>` per key
    /// implements that: every dialer takes the per-origin lock, double-
    /// checks the pool, and dials only if the pool is still empty. The
    /// mutex value is dropped from the map once the last lock holder
    /// releases — the next dialer for the same key gets a fresh one.
    ///
    /// The `Rc<Mutex<_>>` indirection is required because the lock guard
    /// must outlive any single `borrow_mut` of the map, but the lock
    /// itself lives in the map.
    dial_locks: MutCell<HashMap<Origin, Rc<Mutex<()>>>>,
    config: PoolConfig,
}

#[cfg(feature = "http2")]
impl<S: SocketMethods + 'static> Drop for Pool<S> {
    fn drop(&mut self) {
        // Take ownership of every origin's `ConnectionSet` and signal
        // shutdown for each pooled connection's driver task so they can
        // emit GOAWAY and exit cleanly.
        let mut origins = self.origins.borrow_mut();
        for (_key, origin) in origins.drain() {
            #[cfg(feature = "http2")]
            {
                let mut h2 = origin.h2;
                for conn in h2.drain() {
                    conn.signal_shutdown();
                }
            }
            #[cfg(feature = "http1")]
            {
                drop(origin.h1);
            }
            #[cfg(not(feature = "http1"))]
            let _ = origin;
        }
    }
}

/// Probes an HTTP/2 connection's socket for liveness with a non-blocking PEEK.
///
/// Unlike the HTTP/1 equivalent, buffered bytes do **not** disqualify the
/// connection: HTTP/2 servers can legitimately push unsolicited frames at any
/// time (`PING`, `WINDOW_UPDATE`, `SETTINGS`, even a stale `RST_STREAM` or
/// `GOAWAY`) — the driver task processes them on the next read. Only a peer FIN
/// (recv returning `Ok` with an empty buffer) means the connection is
/// definitively unusable.
///
/// Returns:
///
/// * `Ok(buf)` empty → peer FIN → unusable.
/// * `Ok(buf)` non-empty → bytes pending, but reusable (the driver will
///   dispatch on first use; if it's a GOAWAY, the next send fails the
///   precheck cleanly).
/// * `Err(EAGAIN)` → idle, ready for reuse.
/// * any other error → unusable.
#[cfg(feature = "http2")]
async fn is_h2_conn_usable<S: SocketMethods>(conn: &Http2Connection<S>) -> bool {
    let buf = rivio::alloc_io_buffer(1);
    match conn
        .socket()
        .recv(buf, RecvFlags::PEEK | RecvFlags::DONT_WAIT)
        .await
    {
        Ok(buf) => !buf.as_ref().is_empty(),
        Err(err) => rivio::Error::downcast_io(&err)
            .is_some_and(|io_err| io_err.raw_os_error() == Some(libc::EAGAIN)),
    }
}

/// Returns an HTTP/1.1 state to its pool if it is still healthy and the caller
/// holds the last `Rc`. Used by both [`Http1Body::Drop`](crate::body) and
/// [`Connection<S>::Drop`](crate::client::Connection) so the checkin contract
/// lives in one place.
///
/// The function is a no-op when:
///
/// * `state.health()` is not [`Http1Health::Healthy`] (server `Connection:
///   close`, body dropped early, mid-cycle I/O error, …),
/// * the caller does not hold the last `Rc` (some other handle would still see
///   the socket, so checking it in would alias),
/// * `pool` / `key` is `None` (the connection was never bound to a pool).
#[cfg(feature = "http1")]
pub(crate) fn try_checkin_h1<S: SocketMethods>(
    state: &Rc<Http1ConnState<S>>,
    pool: Option<Weak<Pool<S>>>,
    key: Option<Origin>,
) {
    if state.health() != Http1Health::Healthy {
        return;
    }
    if Rc::strong_count(state) != 1 {
        return;
    }
    if let (Some(weak), Some(key)) = (pool, key)
        && let Some(pool) = weak.upgrade()
    {
        pool.checkin_h1(&key, state.clone());
    }
}

impl<S: SocketMethods> Pool<S> {
    /// Creates a new pool with the given configuration.
    pub fn new(config: PoolConfig) -> Self {
        Self {
            origins: MutCell::new(HashMap::new()),
            dial_locks: MutCell::new(HashMap::new()),
            config,
        }
    }

    /// Returns the per-origin dial lock, creating it on first use.
    ///
    /// Callers should `lock().await` the returned `Rc<Mutex<()>>` before
    /// dialing a new connection, then re-check the pool under the guard
    /// before initiating the actual TCP/TLS handshake. This serializes
    /// concurrent first-time connects to the same origin so that two
    /// tasks don't each dial a fresh socket and then race to register
    /// only one of them.
    pub(crate) fn dial_lock(&self, key: &Origin) -> Rc<Mutex<()>> {
        let mut locks = self.dial_locks.borrow_mut();
        locks
            .entry(key.clone())
            .or_insert_with(|| Rc::new(Mutex::new(())))
            .clone()
    }

    /// Removes the dial lock for an origin when no callers reference it
    /// any more. Called best-effort after each dial section.
    ///
    /// Map growth is otherwise bounded only by the number of distinct
    /// origins the client has ever contacted, which is fine in practice
    /// but cheap to clean.
    pub(crate) fn release_dial_lock(&self, key: &Origin) {
        let mut locks = self.dial_locks.borrow_mut();
        if let Some(lock) = locks.get(key)
            && Rc::strong_count(lock) == 1
        {
            locks.remove(key);
        }
    }

    /// Returns an HTTP/1.1 state to the idle set.
    ///
    /// The body's `Drop` only invokes this when the connection was
    /// `Http1Health::Healthy` at body construction time and the framing has
    /// reached `Done` on a success path that cannot poison — so under normal
    /// operation `state.health()` is `Healthy` here. The runtime guard below
    /// is defence-in-depth for future callers; if it ever fires, that is a
    /// regression and we log it at `debug!` so it isn't silent.
    #[cfg(feature = "http1")]
    pub(crate) fn checkin_h1(&self, key: &Origin, state: Rc<Http1ConnState<S>>) {
        let health = state.health();
        if health != Http1Health::Healthy {
            tracing::debug!(
                ?key,
                ?health,
                "Refusing to check in non-healthy H1 state — pool invariant violation upstream"
            );
            return;
        }
        let mut origins = self.origins.borrow_mut();
        let origin = origins.entry(key.clone()).or_insert_with(OriginPool::new);
        origin.h1.checkin(state, self.config.max_idle_per_origin);
    }
}

impl<S: SocketMethods> Pool<S> {
    /// Checks out a reusable connection, probing liveness.
    ///
    /// HTTP/1.1: idle queue eviction by `idle_timeout`, then non-blocking
    /// PEEK ([`is_socket_alive`]).
    ///
    /// HTTP/2: pruning of `Draining`/`Closed` connections with no active
    /// streams (in [`ConnectionSet::checkout`]), then non-blocking PEEK
    /// ([`is_h2_conn_usable`]). On peer FIN the dead connection is
    /// **evicted** from the [`ConnectionSet`] so subsequent calls don't
    /// return it again. Other pre-buffered frames (`PING`, `WINDOW_UPDATE`,
    /// `GOAWAY`, …) are NOT a sign of unusability — the driver task will
    /// dispatch them on first real use.
    pub(crate) async fn checkout(&self, key: &Origin) -> Option<Checkout<S>> {
        // Prefer HTTP/2 with available capacity. Loop so that if the
        // first candidate fails the liveness probe we evict it and try
        // the next.
        #[cfg(feature = "http2")]
        loop {
            let conn = {
                let mut origins = self.origins.borrow_mut();
                let Some(origin) = origins.get_mut(key) else {
                    break;
                };
                origin.h2.checkout()
            };
            let Some(conn) = conn else { break };
            // RefCell borrow dropped — safe to do async I/O.
            if is_h2_conn_usable(&conn).await {
                tracing::trace!(?key, "Pool H2 checkout hit");
                return Some(Checkout::Http2(conn));
            }
            // Peer FIN: evict the dead connection and loop.
            self.evict_h2(key, &conn);
            drop(conn);
        }

        // Fall back to idle HTTP/1.1 with liveness check
        #[cfg(feature = "http1")]
        loop {
            let state = {
                let mut origins = self.origins.borrow_mut();
                let origin = origins.get_mut(key)?;
                origin.h1.checkout(self.config.idle_timeout)?
            };
            // RefCell borrow dropped — safe to do async I/O
            if is_socket_alive(state.socket()).await {
                tracing::trace!(?key, "Pool H1 checkout hit");
                return Some(Checkout::Http1(state));
            }
            // Dead or poisoned-by-leftover-bytes connection — loop to try
            // the next candidate.
        }

        #[cfg(not(feature = "http1"))]
        None
    }

    /// Removes an HTTP/2 connection from the pool by pointer equality.
    #[cfg(feature = "http2")]
    pub(crate) fn evict_h2(&self, key: &Origin, conn: &Rc<Http2Connection<S>>) {
        tracing::debug!(?key, "Evicting dead H2 connection from pool");
        let mut origins = self.origins.borrow_mut();
        if let Some(origin) = origins.get_mut(key) {
            origin.h2.remove(conn);
        }
    }

    /// Registers a new HTTP/2 connection in the pool.
    #[cfg(feature = "http2")]
    pub(crate) fn register_h2(&self, key: &Origin, conn: Rc<Http2Connection<S>>) {
        let mut origins = self.origins.borrow_mut();
        let origin = origins.entry(key.clone()).or_insert_with(OriginPool::new);
        origin.h2.prune();
        if origin.h2.len() < self.config.max_h2_connections {
            tracing::debug!(?key, "Registered new H2 connection in pool");
            origin.h2.register(conn);
        } else {
            tracing::debug!(
                ?key,
                max = self.config.max_h2_connections,
                "H2 pool at capacity; discarding new connection"
            );
        }
    }
}

/// Checks whether an idle socket is reusable: the socket must be open AND
/// have no buffered bytes pending.
///
/// A non-blocking PEEK that returns:
///
/// * `Err(EAGAIN)` — the socket is open and has nothing pending. Reusable.
/// * `Ok(_)` — either the peer FIN'd (zero-length result) or the previous
///   response left bytes in the recv queue. Either way the socket cannot
///   safely carry the next request, so treat it as unusable.
/// * any other error — likewise unusable.
#[cfg(feature = "http1")]
async fn is_socket_alive<S: SocketMethods>(socket: &S) -> bool {
    let buf = rivio::alloc_io_buffer(1);
    match socket
        .recv(buf, RecvFlags::PEEK | RecvFlags::DONT_WAIT)
        .await
    {
        Ok(_) => false,
        Err(err) => rivio::Error::downcast_io(&err)
            .is_some_and(|io_err| io_err.raw_os_error() == Some(libc::EAGAIN)),
    }
}

#[cfg(test)]
#[cfg(all(feature = "http1", feature = "http2"))]
mod tests {
    use std::rc::Rc;

    use super::*;
    use crate::client::http2;
    use crate::codec::http1::state::Http1ConnState;
    use crate::codec::http2::connection::Http2Connection;
    use crate::server::Http2Config;
    use crate::tests::utils::TestSocket;

    const SETTINGS: u8 = 0x4;
    const ACK: u8 = 0x1;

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

    fn test_key() -> Origin {
        "https://example.com".parse().unwrap()
    }

    fn h1_state(socket: TestSocket) -> Rc<Http1ConnState<TestSocket>> {
        Rc::new(Http1ConnState::new(socket))
    }

    async fn make_conn() -> Rc<Http2Connection<TestSocket>> {
        let socket = TestSocket::new();
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap()
    }

    #[rivio::test(test = test_log::test)]
    async fn test_checkout_empty_pool() {
        let pool: Pool<TestSocket> = Pool::new(PoolConfig::default());
        assert!(pool.checkout(&test_key()).await.is_none());
    }

    #[rivio::test(test = test_log::test)]
    async fn test_checkin_and_checkout_h1() {
        let pool: Pool<TestSocket> = Pool::new(PoolConfig::default());
        let key = test_key();
        let state = h1_state(TestSocket::new());
        pool.checkin_h1(&key, state.clone());

        let checkout = pool.checkout(&key).await.unwrap();
        assert!(matches!(checkout, Checkout::Http1(s) if Rc::ptr_eq(&s, &state)));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_register_and_checkout_h2() {
        let pool: Pool<TestSocket> = Pool::new(PoolConfig::default());
        let key = test_key();

        let conn = make_conn().await;
        pool.register_h2(&key, conn.clone());

        let checkout = pool.checkout(&key).await.unwrap();
        assert!(matches!(checkout, Checkout::Http2(ref c) if Rc::ptr_eq(c, &conn)));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_h2_preferred_over_h1() {
        let pool: Pool<TestSocket> = Pool::new(PoolConfig::default());
        let key = test_key();

        pool.checkin_h1(&key, h1_state(TestSocket::new()));

        let conn = make_conn().await;
        pool.register_h2(&key, conn);

        assert!(matches!(
            pool.checkout(&key).await,
            Some(Checkout::Http2(_))
        ));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_max_h2_connections_enforced() {
        let config = PoolConfig {
            max_h2_connections: 1,
            ..Default::default()
        };
        let pool: Pool<TestSocket> = Pool::new(config);
        let key = test_key();

        let conn1 = make_conn().await;
        pool.register_h2(&key, conn1.clone());

        let conn2 = make_conn().await;
        pool.register_h2(&key, conn2);

        let checkout = pool.checkout(&key).await.unwrap();
        assert!(matches!(checkout, Checkout::Http2(ref c) if Rc::ptr_eq(c, &conn1)));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_evict_h2_removes_conn() {
        let pool: Pool<TestSocket> = Pool::new(PoolConfig::default());
        let key = test_key();

        let conn = make_conn().await;
        pool.register_h2(&key, conn.clone());

        pool.evict_h2(&key, &conn);
        assert!(pool.checkout(&key).await.is_none());
    }
}
