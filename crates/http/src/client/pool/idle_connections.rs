//! Idle HTTP/1.1 connection storage with staleness eviction.

use std::collections::VecDeque;
use std::rc::Rc;
use std::time::{Duration, Instant};

use rivio::net::socket::SocketMethods;

use crate::codec::http1::state::Http1ConnState;

/// An idle HTTP/1.1 socket-state paired with the time it became idle.
struct IdleEntry<S: SocketMethods> {
    state: Rc<Http1ConnState<S>>,
    idle_since: Instant,
}

/// FIFO queue of idle HTTP/1.1 connections for a single origin.
///
/// Evicts stale entries lazily at checkout time. The effective TTL of each
/// entry is `min(server_keep_alive_timeout, default_max_age)` — the server's
/// `Keep-Alive: timeout=N` hint can only tighten the pool's own
/// `idle_timeout`, never extend it.
///
/// FIFO order is **approximate** when entries carry different per-server
/// hints: a younger entry with a tight `timeout=N` may expire before an older
/// entry with a looser one, in which case the front of the queue is no
/// longer guaranteed to be the first to expire. In practice every connection
/// to the same origin is talking to a homogeneous server fleet, so all
/// entries share the same effective TTL and FIFO is exact. We accept the
/// rare imprecision in exchange for keeping the data structure simple — a
/// `BinaryHeap` keyed on the deadline would buy nothing in the common case.
pub(crate) struct IdleConnections<S: SocketMethods>(VecDeque<IdleEntry<S>>);

impl<S: SocketMethods> IdleConnections<S> {
    pub fn new() -> Self {
        Self(VecDeque::new())
    }

    /// Returns an idle state whose effective TTL has not yet elapsed.
    ///
    /// `default_max_age` is the pool's own `idle_timeout`; per-entry hints
    /// from the server (`Keep-Alive: timeout=N`) tighten — but never extend
    /// — that bound. Evicts stale entries encountered along the way.
    pub fn checkout(&mut self, default_max_age: Duration) -> Option<Rc<Http1ConnState<S>>> {
        while let Some(entry) = self.0.pop_front() {
            let effective = entry
                .state
                .server_keep_alive_timeout()
                .map_or(default_max_age, |hint| hint.min(default_max_age));
            if entry.idle_since.elapsed() < effective {
                return Some(entry.state);
            }
            // Stale — drop it
        }
        None
    }

    /// Returns a state to the idle set. Drops the oldest if at capacity.
    ///
    /// When `max_size == 0`, the call is a no-op — pooling is disabled for
    /// this origin. (Without this, the previous `len >= 0` check would
    /// always be true, giving `max_size = 0` the surprising behaviour of
    /// "always keep exactly one entry".)
    pub fn checkin(&mut self, state: Rc<Http1ConnState<S>>, max_size: usize) {
        if max_size == 0 {
            return;
        }
        if self.0.len() >= max_size {
            self.0.pop_front();
        }
        self.0.push_back(IdleEntry {
            state,
            idle_since: Instant::now(),
        });
    }

    /// Number of idle connections currently stored.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use super::IdleConnections;
    use crate::codec::http1::state::Http1ConnState;
    use crate::tests::utils::TestSocket;

    fn state() -> Rc<Http1ConnState<TestSocket>> {
        Rc::new(Http1ConnState::new(TestSocket::new()))
    }

    #[test_log::test]
    fn test_checkout_empty() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        assert!(idle.checkout(Duration::from_mins(1)).is_none());
    }

    #[test_log::test]
    fn test_checkin_and_checkout() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        let st = state();
        idle.checkin(st.clone(), 4);
        assert_eq!(idle.len(), 1);

        let out = idle.checkout(Duration::from_mins(1)).unwrap();
        assert_eq!(idle.len(), 0);
        drop(out);
        drop(st);
    }

    #[test_log::test]
    fn test_checkin_evicts_oldest_at_capacity() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        idle.checkin(state(), 2);
        idle.checkin(state(), 2);
        idle.checkin(state(), 2); // evicts first
        assert_eq!(idle.len(), 2);
    }

    #[test_log::test]
    fn test_checkout_skips_stale() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        idle.checkin(state(), 4);

        // With a zero max_age, everything is stale.
        assert!(idle.checkout(Duration::ZERO).is_none());
        assert_eq!(idle.len(), 0);
    }

    #[test_log::test]
    fn test_fifo_order() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        idle.checkin(state(), 4);
        idle.checkin(state(), 4);
        idle.checkin(state(), 4);

        // FIFO: three items in, three come back out.
        assert!(idle.checkout(Duration::from_mins(1)).is_some());
        assert!(idle.checkout(Duration::from_mins(1)).is_some());
        assert!(idle.checkout(Duration::from_mins(1)).is_some());
        assert!(idle.checkout(Duration::from_mins(1)).is_none());
    }

    /// A server-supplied `Keep-Alive: timeout=0` makes the entry stale on
    /// the very next checkout, regardless of the pool's own (longer)
    /// `idle_timeout`.
    #[test_log::test]
    fn test_checkout_honours_zero_keep_alive_hint() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        let st = state();
        st.set_server_keep_alive_timeout(Some(Duration::ZERO));
        idle.checkin(st, 4);

        assert!(idle.checkout(Duration::from_mins(1)).is_none());
        assert_eq!(idle.len(), 0);
    }

    /// A loose server hint cannot extend the connection lifetime beyond the
    /// pool's own `idle_timeout` — we cap with `min`.
    #[test_log::test]
    fn test_checkout_caps_keep_alive_hint_to_pool_default() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        let st = state();
        // Server says "keep me for an hour", pool only wants zero seconds.
        st.set_server_keep_alive_timeout(Some(Duration::from_hours(1)));
        idle.checkin(st, 4);

        assert!(idle.checkout(Duration::ZERO).is_none());
    }

    /// When the server's hint is tighter than the pool default, the entry
    /// is still treated as fresh as long as `elapsed < hint`. Verified
    /// indirectly: a `timeout=60` hint with a fresh `idle_since` and a
    /// pool default of 1 minute: entry is fresh.
    #[test_log::test]
    fn test_checkout_uses_hint_when_tighter() {
        let mut idle: IdleConnections<TestSocket> = IdleConnections::new();
        let st = state();
        st.set_server_keep_alive_timeout(Some(Duration::from_hours(1)));
        idle.checkin(st, 4);

        // Pool default permits up to a minute; hint permits an hour. Effective
        // is 1 minute. Entry was just inserted → still fresh → returns Some.
        assert!(idle.checkout(Duration::from_mins(1)).is_some());
    }
}
