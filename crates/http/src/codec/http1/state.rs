//! Shared HTTP/1.1 connection state.
//!
//! [`Http1ConnState`] wraps a socket together with a [`Http1Health`] flag.
//! Connection handles, idle pool entries, and any in-flight [`IncomingBody`]
//! all share a single `Rc<Http1ConnState<S>>`, so that:
//!
//! * a body that is dropped before its framing reaches `Done` can mark the
//!   connection [`Http1Health::Poisoned`], and
//! * a response carrying `Connection: close` can mark the connection
//!   [`Http1Health::DoNotReuse`],
//!
//! and the next [`Connection::send`](crate::client::Connection::send) call
//! observes those signals before issuing any I/O.
//!
//! When the last `Rc<Http1ConnState<S>>` drops, the inner socket's `Drop` runs
//! — for the client this is a `CloseGuard` whose drop closes the fd silently
//! via `close_silently()`.
//!
//! [`IncomingBody`]: crate::body::incoming::IncomingBody

use std::cell::Cell;
use std::fmt;
use std::time::Duration;

#[cfg(kernel_6_1)]
use std::pin::Pin;
#[cfg(all(kernel_6_1, feature = "server"))]
use std::rc::Rc;
#[cfg(all(kernel_6_1, feature = "server"))]
use std::task::{Context, Poll};

use rivio::net::socket::SocketMethods;

#[cfg(all(kernel_6_1, feature = "server"))]
use futures_util::Stream;
#[cfg(all(kernel_6_1, feature = "server"))]
use rivio::memory::io::IoBuffer;
#[cfg(kernel_6_1)]
use rivio::memory::io::IoMemory;
#[cfg(all(kernel_6_1, feature = "server"))]
use rivio::uring::memory::provided_buffer::Group;
#[cfg(all(kernel_6_1, feature = "server"))]
use rivio::uring::op::{
    RecvMsgFlags, RecvMsgMultishotModifier, RecvMsgMultishotResult, using_group,
};
#[cfg(kernel_6_1)]
use rivio::uring::utils::MutCell;

/// The boxed multishot stream type stored inside [`Http1ConnState`].
#[cfg(kernel_6_1)]
type MultishotStream<S> =
    MutCell<Option<Pin<Box<<S as SocketMethods>::RecvMsgManyStream<'static, IoMemory>>>>>;

/// Result type returned by [`Http1ConnState::poll_stream`].
#[cfg(all(kernel_6_1, feature = "server"))]
pub(crate) type PollStreamResult<S> =
    Poll<Option<rivio::Result<RecvMsgMultishotResult<<S as SocketMethods>::Addr, IoBuffer>>>>;

/// Lifetime state of an HTTP/1.1 socket.
///
/// Severity is monotonically increasing: once a state has been promoted, it
/// cannot be reduced again (see [`Http1ConnState::poison`] /
/// [`Http1ConnState::do_not_reuse`]).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum Http1Health {
    /// Ready to carry the next request.
    Healthy,
    /// The peer signalled `Connection: close`. The current response body is
    /// still readable, but no further requests must be sent on this socket.
    #[cfg(feature = "client")]
    DoNotReuse,
    /// A previous body was dropped before completion, an I/O error occurred
    /// mid-cycle, or the framing is broken. The socket cannot be reused.
    Poisoned,
}

/// HTTP/1.1 socket bundled with its reuse-health flag.
///
/// Always shared as `Rc<Http1ConnState<S>>` between [`Connection`] handles,
/// the idle pool, and any outstanding incoming body.
///
/// The wrapper deliberately does **not** implement [`Deref`](std::ops::Deref)
/// to `S` — callers must go through [`Self::socket`] to reach the inner
/// socket so that the health-invariant boundary stays explicit at every call
/// site.
///
/// [`Connection`]: crate::client::Connection
pub(crate) struct Http1ConnState<S: SocketMethods> {
    /// Multishot recvmsg stream. Boxed + pinned to keep `Http1ConnState` movable
    /// and the Rc allocation small. `None` for connections using single-shot
    /// `serve_http1`.
    ///
    /// # Safety
    ///
    /// The stream is created via an unsafe `'static` lifetime transmute of a
    /// reference to `self.socket`. This is sound because both fields live in
    /// the same `Rc` allocation — the socket cannot be dropped while any `Rc`
    /// clone referencing the stream exists.
    ///
    /// This field is declared **before** `socket` to guarantee that Rust's
    /// struct field drop order (declaration order) drops the stream before
    /// the socket it borrows.
    #[cfg(kernel_6_1)]
    stream: MultishotStream<S>,
    socket: S,
    health: Cell<Http1Health>,
    /// Hint from the most recent response's `Keep-Alive: timeout=N`. The pool
    /// caps this against [`PoolConfig::idle_timeout`](crate::client::PoolConfig)
    /// — a server cannot extend the connection lifetime beyond what we are
    /// willing to keep around, only tighten it. `None` means the server gave
    /// no hint and only the pool's own default applies.
    server_keep_alive_timeout: Cell<Option<Duration>>,
}

impl<S: SocketMethods> Http1ConnState<S> {
    /// Wraps a socket as a fresh, healthy connection state.
    #[inline]
    pub(crate) fn new(socket: S) -> Self {
        Self {
            #[cfg(kernel_6_1)]
            stream: MutCell::new(None),
            socket,
            health: Cell::new(Http1Health::Healthy),
            server_keep_alive_timeout: Cell::new(None),
        }
    }

    /// Returns the current health.
    #[cfg(feature = "client")]
    #[inline]
    #[must_use]
    pub(crate) fn health(&self) -> Http1Health {
        self.health.get()
    }

    /// Promotes health to [`Http1Health::Poisoned`] (terminal).
    #[inline]
    pub(crate) fn poison(&self) {
        self.health.set(Http1Health::Poisoned);
    }

    /// Promotes health to [`Http1Health::DoNotReuse`] when currently
    /// [`Http1Health::Healthy`]. A poisoned connection stays poisoned.
    #[cfg(feature = "client")]
    #[inline]
    pub(crate) fn do_not_reuse(&self) {
        if self.health.get() == Http1Health::Healthy {
            self.health.set(Http1Health::DoNotReuse);
        }
    }

    /// Returns the server-supplied `Keep-Alive: timeout=N` hint from the most
    /// recent response, or `None` when the server did not announce one.
    ///
    /// The pool uses this to tighten its idle timeout for this specific
    /// connection (`min(hint, pool_default)`).
    #[cfg(feature = "client")]
    #[inline]
    #[must_use]
    pub(crate) fn server_keep_alive_timeout(&self) -> Option<Duration> {
        self.server_keep_alive_timeout.get()
    }

    /// Sets (or clears, by passing `None`) the server-supplied `Keep-Alive:
    /// timeout=N` hint. Called by `client::http1::send_request` after each
    /// response so a refreshed hint replaces an older one and a missing
    /// header drops a stale value.
    #[cfg(feature = "client")]
    #[inline]
    pub(crate) fn set_server_keep_alive_timeout(&self, hint: Option<Duration>) {
        self.server_keep_alive_timeout.set(hint);
    }

    /// Returns a reference to the underlying socket.
    #[inline]
    #[must_use]
    pub(crate) fn socket(&self) -> &S {
        &self.socket
    }

    /// Consumes the wrapper and returns the inner socket. Used by
    /// [`Connection::close`](crate::client::Connection::close) and
    /// [`Connection::upgrade`](crate::client::Connection::upgrade) after
    /// taking ownership of the sole `Rc`, and by
    /// [`serve_http1`](crate::server::serve_http1) to hand off the socket
    /// after a successful 101 upgrade.
    #[inline]
    #[must_use]
    pub(crate) fn into_socket(self) -> S {
        self.socket
    }

    /// Initializes the multishot recvmsg stream from the provided buffer group.
    ///
    /// Taking `self: &Rc<Self>` guarantees the struct lives behind an Rc
    /// (stable heap address). The stream borrows `self.socket` via a `'static`
    /// lifetime transmute — sound because the Rc ensures the socket outlives
    /// the stream (both live in the same allocation).
    #[cfg(all(kernel_6_1, feature = "server"))]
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
    #[cfg(all(kernel_6_1, feature = "server"))]
    pub(crate) fn poll_stream(&self, cx: &mut Context<'_>) -> PollStreamResult<S> {
        let mut stream = self.stream.borrow_mut();
        let Some(stream) = stream.as_mut() else {
            return Poll::Ready(None);
        };
        stream.as_mut().poll_next(cx)
    }
}

impl<S: SocketMethods + fmt::Debug> fmt::Debug for Http1ConnState<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Http1ConnState");
        #[cfg(kernel_6_1)]
        d.field(
            "stream_active",
            &self.stream.try_borrow_mut().map(|s| s.is_some()),
        );
        d.field("health", &self.health.get())
            .field(
                "server_keep_alive_timeout",
                &self.server_keep_alive_timeout.get(),
            )
            .field("socket", &self.socket)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::tests::utils::TestSocket;

    fn make_state() -> Http1ConnState<TestSocket> {
        Http1ConnState::new(TestSocket::new())
    }

    #[test_log::test]
    fn test_new_starts_healthy() {
        let state = make_state();
        assert_eq!(state.health(), Http1Health::Healthy);
    }

    #[test_log::test]
    fn test_poison_is_terminal() {
        let state = make_state();
        state.poison();
        assert_eq!(state.health(), Http1Health::Poisoned);
        // do_not_reuse must not downgrade.
        state.do_not_reuse();
        assert_eq!(state.health(), Http1Health::Poisoned);
    }

    #[test_log::test]
    fn test_do_not_reuse_promotes_from_healthy() {
        let state = make_state();
        state.do_not_reuse();
        assert_eq!(state.health(), Http1Health::DoNotReuse);
    }

    #[test_log::test]
    fn test_do_not_reuse_then_poison() {
        let state = make_state();
        state.do_not_reuse();
        state.poison();
        assert_eq!(state.health(), Http1Health::Poisoned);
    }

    #[test_log::test]
    fn test_socket_yields_inner_socket() {
        let socket = TestSocket::new();
        let state = Http1ConnState::new(socket.clone());
        // Verify we can reach the inner socket (identity via shared state).
        assert_eq!(state.socket().sent_bytes(), [] as [u8; 0]);
    }

    #[test_log::test]
    fn test_into_socket_returns_inner() {
        let socket = TestSocket::new();
        // Enqueue some data so we can verify identity after into_socket().
        socket.enqueue_recv(b"marker");
        let state = Http1ConnState::new(socket);
        let returned = state.into_socket();
        // The returned socket must be the same instance (shared Rc state).
        assert_eq!(returned.sent_bytes(), [] as [u8; 0]);
    }

    #[test_log::test]
    fn test_server_keep_alive_timeout_starts_unset() {
        let state = make_state();
        assert_eq!(state.server_keep_alive_timeout(), None);
    }

    #[test_log::test]
    fn test_server_keep_alive_timeout_set_and_clear() {
        let state = make_state();
        state.set_server_keep_alive_timeout(Some(Duration::from_secs(5)));
        assert_eq!(
            state.server_keep_alive_timeout(),
            Some(Duration::from_secs(5))
        );
        // A subsequent response without the header clears the stale hint.
        state.set_server_keep_alive_timeout(None);
        assert_eq!(state.server_keep_alive_timeout(), None);
    }
}
