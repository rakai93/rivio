//! RFC 9218 priority-aware write scheduler for HTTP/2.
//!
//! [`WriteScheduler`] provides 9 tiers of write priority:
//! - Tier 0: control frames (`HEADERS`, `GOAWAY`, `RST_STREAM`, `WINDOW_UPDATE`, etc.)
//! - Tiers 1–8: DATA frames at urgency levels 0–7 (lower = higher priority)
//!
//! Within each DATA tier, streams round-robin at frame boundaries (FIFO).

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use rivio::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

use super::stream_table::StreamPriority;

/// RFC 9218 priority-aware write scheduler for HTTP/2.
///
/// Replaces `Mutex<()>` with a multi-tier scheduling queue:
/// - Tier 0: control frames (`HEADERS`, `GOAWAY`, `RST_STREAM`, etc.)
/// - Tiers 1–8: DATA frames at urgency levels 0–7
///
/// Within each DATA tier, all streams round-robin at frame boundaries (FIFO).
///
/// # Incremental flag
///
/// The `incremental` parameter from RFC 9218 is accepted and stored in
/// [`StreamPriority`](super::stream_table::StreamPriority) but **not yet used
/// for scheduling**. True exclusive-sequential semantics for non-incremental
/// streams require per-stream waker identification (so the scheduler can keep
/// waking the same stream until it finishes). This is deferred to a future
/// iteration.
// TODO: implement incremental vs non-incremental distinction within urgency tiers.
// Non-incremental streams at the same urgency should get exclusive sequential
// access (one completes before the next starts). Incremental streams should
// round-robin. Requires per-waiter stream-id annotation or per-stream Notify.
pub(crate) struct WriteScheduler {
    locked: Cell<bool>,
    /// Control frames always go first.
    control: WaiterList,
    /// One waiter list per urgency level (0–7).
    levels: [WaiterList; 8],
}

assert_not_impl_any!(WriteScheduler: Send, Sync);

impl fmt::Debug for WriteScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteScheduler")
            .field("locked", &self.locked.get())
            .finish_non_exhaustive()
    }
}

impl WriteScheduler {
    /// Creates a new, unlocked write scheduler.
    pub(crate) fn new() -> Self {
        Self {
            locked: Cell::new(false),
            control: WaiterList::new(),
            levels: std::array::from_fn(|_| WaiterList::new()),
        }
    }

    /// Try to lock without waiting. Returns `None` if already locked.
    pub(crate) fn try_lock(&self) -> Option<WriteGuard<'_>> {
        if self.locked.get() {
            None
        } else {
            self.locked.set(true);
            Some(WriteGuard { scheduler: self })
        }
    }

    /// Acquire for a control frame (highest priority tier).
    ///
    /// Registers at the front of the control list (LIFO among control waiters),
    /// ensuring that the most recently submitted control frame is sent first.
    pub(crate) fn acquire_control(&self) -> AcquireControl<'_> {
        AcquireControl {
            scheduler: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquire for a DATA frame at the given urgency level (0–7).
    ///
    /// Registers at the back of the urgency-level list (FIFO within tier).
    /// Urgency values above 7 are clamped to 7.
    pub(crate) fn acquire_data(&self, urgency: u8) -> AcquireData<'_> {
        AcquireData {
            scheduler: self,
            urgency: urgency.min(7),
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Releases the lock and wakes the highest-priority waiting task.
    ///
    /// Control waiters are woken before any DATA waiter. Among DATA waiters,
    /// urgency 0 is woken before urgency 1, and so on.
    fn unlock(&self) {
        self.locked.set(false);

        // 1. Control frames always first.
        if self.control.wake_one() {
            self.locked.set(true);
            return;
        }

        // 2. Scan urgency levels 0→7 (lower number = higher priority).
        for level in &self.levels {
            if level.wake_one() {
                self.locked.set(true);
                return;
            }
        }
    }
}

/// RAII guard — dropping it triggers the scheduler to pick the next waiter.
pub(crate) struct WriteGuard<'a> {
    scheduler: &'a WriteScheduler,
}

impl fmt::Debug for WriteGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WriteGuard").finish_non_exhaustive()
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.scheduler.unlock();
    }
}

/// Future returned by [`WriteScheduler::acquire_control`].
///
/// Resolves to a [`WriteGuard`] once the scheduler grants access for a
/// control frame. Registers at the **front** of the control queue (LIFO).
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub(crate) struct AcquireControl<'a> {
    scheduler: &'a WriteScheduler,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

impl fmt::Debug for AcquireControl<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcquireControl").finish_non_exhaustive()
    }
}

impl<'a> Future for AcquireControl<'a> {
    type Output = WriteGuard<'a>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();

        match this.scheduler.control.poll_node(&this.node, cx) {
            WaiterPoll::Notified => {
                *this.terminated = true;
                Poll::Ready(WriteGuard {
                    scheduler: this.scheduler,
                })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                if let Some(guard) = this.scheduler.try_lock() {
                    *this.terminated = true;
                    Poll::Ready(guard)
                } else {
                    this.scheduler.control.register_front(&this.node, cx);
                    Poll::Pending
                }
            }
        }
    }
}

impl FusedFuture for AcquireControl<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for AcquireControl<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.scheduler.control.cancel(&this.node) {
            this.scheduler.unlock();
        }
    }
}

/// Future returned by [`WriteScheduler::acquire_data`].
///
/// Resolves to a [`WriteGuard`] once the scheduler grants access for a
/// DATA frame at the configured urgency level. Registers at the **back**
/// of the urgency queue (FIFO within tier).
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub(crate) struct AcquireData<'a> {
    scheduler: &'a WriteScheduler,
    /// Urgency level in `0..=7`, already clamped.
    urgency: u8,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

impl fmt::Debug for AcquireData<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AcquireData")
            .field("urgency", &self.urgency)
            .finish_non_exhaustive()
    }
}

impl<'a> Future for AcquireData<'a> {
    type Output = WriteGuard<'a>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let level = &this.scheduler.levels[*this.urgency as usize];

        match level.poll_node(&this.node, cx) {
            WaiterPoll::Notified => {
                *this.terminated = true;
                Poll::Ready(WriteGuard {
                    scheduler: this.scheduler,
                })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                if let Some(guard) = this.scheduler.try_lock() {
                    *this.terminated = true;
                    Poll::Ready(guard)
                } else {
                    level.register(&this.node, cx);
                    Poll::Pending
                }
            }
        }
    }
}

impl FusedFuture for AcquireData<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for AcquireData<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated {
            let level = &this.scheduler.levels[*this.urgency as usize];
            if level.cancel(&this.node) {
                this.scheduler.unlock();
            }
        }
    }
}

/// Parses an RFC 9218 Priority Field Value.
///
/// The field value is a Structured Fields Dictionary (RFC 8941) containing:
/// - `u=N` — urgency (0–7, default 3)
/// - `i` or `i=?1` — incremental (boolean, default false)
///
/// Examples: `u=2, i`, `u=5, i=?0`, `u=0`, empty string.
///
/// This is a lightweight parser that handles the common cases without a full
/// RFC 8941 implementation. Malformed values fall back to defaults.
pub(crate) fn parse_priority_field_value(value: &[u8]) -> StreamPriority {
    let mut priority = StreamPriority::default();

    // Convert to str for simpler parsing; non-ASCII is invalid anyway.
    let Ok(s) = std::str::from_utf8(value) else {
        return priority;
    };

    for param in s.split(',') {
        let param = param.trim();
        if let Some(val) = param.strip_prefix("u=") {
            if let Ok(u) = val.trim().parse::<u8>()
                && u <= 7
            {
                priority.urgency = u;
            }
        } else if param == "i" || param == "i=?1" {
            priority.incremental = true;
        } else if param == "i=?0" {
            priority.incremental = false;
        }
    }

    priority
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::{Pin, pin};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;

    struct TestWaker {
        woken: AtomicBool,
    }

    impl TestWaker {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                woken: AtomicBool::new(false),
            })
        }

        fn waker(self: &Arc<Self>) -> Waker {
            Waker::from(self.clone())
        }

        fn was_woken(&self) -> bool {
            self.woken.swap(false, Ordering::Relaxed)
        }
    }

    impl Wake for TestWaker {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }
    }

    fn assert_pending<F: Future>(fut: Pin<&mut F>, waker: &Waker) {
        let mut cx = Context::from_waker(waker);
        assert!(fut.poll(&mut cx).is_pending(), "expected Pending");
    }

    fn assert_ready<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> F::Output {
        let mut cx = Context::from_waker(waker);
        match fut.poll(&mut cx) {
            Poll::Ready(val) => val,
            Poll::Pending => panic!("expected Ready, got Pending"),
        }
    }

    #[test_log::test]
    fn test_try_lock_uncontested() {
        let scheduler = WriteScheduler::new();

        // Fresh scheduler: try_lock succeeds.
        let guard = scheduler
            .try_lock()
            .expect("should succeed on new scheduler");

        // While locked: try_lock fails.
        assert!(scheduler.try_lock().is_none());

        // After guard dropped: try_lock succeeds again.
        drop(guard);
        assert!(scheduler.try_lock().is_some());
    }

    #[test_log::test]
    fn test_control_beats_data() {
        let scheduler = WriteScheduler::new();
        let guard = scheduler.try_lock().expect("initial lock");

        let data_waker = TestWaker::new();
        let dw = data_waker.waker();
        let ctrl_waker = TestWaker::new();
        let cw = ctrl_waker.waker();

        // Register data waiter first, then control waiter.
        let mut data_fut = pin!(scheduler.acquire_data(3));
        assert_pending(data_fut.as_mut(), &dw);

        let mut ctrl_fut = pin!(scheduler.acquire_control());
        assert_pending(ctrl_fut.as_mut(), &cw);

        // Release the lock — control should wake first.
        drop(guard);
        assert!(ctrl_waker.was_woken(), "control waker should fire first");
        assert!(!data_waker.was_woken(), "data waker should not fire yet");

        // Poll control future to completion.
        let ctrl_guard = assert_ready(ctrl_fut.as_mut(), &cw);

        // After control guard dropped, data waker fires.
        drop(ctrl_guard);
        assert!(
            data_waker.was_woken(),
            "data waker should fire after control releases"
        );

        // Clean up by polling data to ready.
        let _data_guard = assert_ready(data_fut.as_mut(), &dw);
    }

    #[test_log::test]
    fn test_urgency_ordering() {
        let scheduler = WriteScheduler::new();
        let guard = scheduler.try_lock().expect("initial lock");

        let w7 = TestWaker::new();
        let w0 = TestWaker::new();
        let w3 = TestWaker::new();

        // Register urgency 7 first, then 0, then 3.
        let mut fut7 = pin!(scheduler.acquire_data(7));
        assert_pending(fut7.as_mut(), &w7.waker());

        let mut fut0 = pin!(scheduler.acquire_data(0));
        assert_pending(fut0.as_mut(), &w0.waker());

        let mut fut3 = pin!(scheduler.acquire_data(3));
        assert_pending(fut3.as_mut(), &w3.waker());

        // Release lock — urgency 0 wakes first.
        drop(guard);
        assert!(w0.was_woken(), "urgency 0 should wake first");
        assert!(!w3.was_woken());
        assert!(!w7.was_woken());

        // Poll urgency 0 to ready, then drop — urgency 3 wakes next.
        let g0 = assert_ready(fut0.as_mut(), &w0.waker());
        drop(g0);
        assert!(w3.was_woken(), "urgency 3 should wake second");
        assert!(!w7.was_woken());

        // Poll urgency 3 to ready, then drop — urgency 7 wakes last.
        let g3 = assert_ready(fut3.as_mut(), &w3.waker());
        drop(g3);
        assert!(w7.was_woken(), "urgency 7 should wake last");

        let _g7 = assert_ready(fut7.as_mut(), &w7.waker());
    }

    #[test_log::test]
    fn test_same_urgency_fifo() {
        let scheduler = WriteScheduler::new();
        let guard = scheduler.try_lock().expect("initial lock");

        let wa = TestWaker::new();
        let wb = TestWaker::new();

        // Register A first, B second — both at urgency 3.
        let mut fut_a = pin!(scheduler.acquire_data(3));
        assert_pending(fut_a.as_mut(), &wa.waker());

        let mut fut_b = pin!(scheduler.acquire_data(3));
        assert_pending(fut_b.as_mut(), &wb.waker());

        // Release lock — A should wake first (FIFO).
        drop(guard);
        assert!(wa.was_woken(), "waiter A should wake first (FIFO)");
        assert!(!wb.was_woken(), "waiter B should not wake yet");

        // Poll A to ready, drop guard — B should now wake.
        let ga = assert_ready(fut_a.as_mut(), &wa.waker());
        drop(ga);
        assert!(wb.was_woken(), "waiter B should wake after A releases");

        let _gb = assert_ready(fut_b.as_mut(), &wb.waker());
    }

    #[test_log::test]
    fn test_cancellation_passes_lock() {
        let scheduler = WriteScheduler::new();
        let guard = scheduler.try_lock().expect("initial lock");

        let wa = TestWaker::new();
        let wb = TestWaker::new();

        // Register A and B at the same urgency.
        let mut fut_b = pin!(scheduler.acquire_data(3));
        {
            let mut fut_a = pin!(scheduler.acquire_data(3));
            assert_pending(fut_a.as_mut(), &wa.waker());
            assert_pending(fut_b.as_mut(), &wb.waker());

            // Release lock — A wakes first (registered first, FIFO).
            drop(guard);
            assert!(wa.was_woken());
            // Drop A without polling to Ready — PinnedDrop calls unlock(),
            // which should pass the lock to B.
        }
        assert!(wb.was_woken(), "B should be woken after A is cancelled");

        // B should now be ready.
        let _gb = assert_ready(fut_b.as_mut(), &wb.waker());
    }

    #[test_log::test]
    fn test_acquire_data_clamps_urgency() {
        let scheduler = WriteScheduler::new();

        // urgency 255 should be clamped to 7 — no panic.
        let waker = TestWaker::new();
        let w = waker.waker();
        let mut fut = pin!(scheduler.acquire_data(255));

        // Scheduler is unlocked, so it should resolve immediately.
        let _guard = assert_ready(fut.as_mut(), &w);
    }

    #[test_log::test]
    fn test_parse_priority_default() {
        let p = parse_priority_field_value(b"");
        assert_eq!(p.urgency, 3);
        assert!(!p.incremental);
    }

    #[test_log::test]
    fn test_parse_priority_urgency_only() {
        let p = parse_priority_field_value(b"u=0");
        assert_eq!(p.urgency, 0);
        assert!(!p.incremental);
    }

    #[test_log::test]
    fn test_parse_priority_incremental() {
        let p = parse_priority_field_value(b"u=2, i");
        assert_eq!(p.urgency, 2);
        assert!(p.incremental);
    }

    #[test_log::test]
    fn test_parse_priority_full() {
        let p = parse_priority_field_value(b"u=5, i=?1");
        assert_eq!(p.urgency, 5);
        assert!(p.incremental);
    }

    #[test_log::test]
    fn test_parse_priority_invalid_urgency() {
        // u=9 is out of range — should fall back to default urgency 3.
        let p = parse_priority_field_value(b"u=9");
        assert_eq!(p.urgency, 3);
        assert!(!p.incremental);
    }

    #[test_log::test]
    fn test_parse_priority_incremental_false() {
        let p = parse_priority_field_value(b"i=?0");
        assert_eq!(p.urgency, 3);
        assert!(!p.incremental);
    }
}
