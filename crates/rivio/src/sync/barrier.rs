//! Async barrier for synchronizing multiple tasks at a rendezvous point.
//!
//! A [`Barrier`] enables a fixed number of tasks to wait for each other before
//! proceeding. All participants must reach the barrier before any can continue,
//! making it useful for phased execution patterns.
//!
//! # Examples
//!
//! Synchronize three tasks at a barrier before proceeding:
//!
//! ```
//! use std::cell::Cell;
//! use std::rc::Rc;
//!
//! use rivio::sync::Barrier;
//!
//! #[rivio::main]
//! async fn main() {
//!     let barrier = Rc::new(Barrier::new(3));
//!     let count = Rc::new(Cell::new(0));
//!
//!     for _ in 0..3 {
//!         let barrier = barrier.clone();
//!         let count = count.clone();
//!         rivio::spawn(async move {
//!             // Phase 1: each task increments the counter
//!             count.set(count.get() + 1);
//!             // Wait for all tasks to finish phase 1
//!             barrier.wait().await;
//!         });
//!     }
//! }
//! ```

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use crate::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

/// An async barrier that synchronizes `n` tasks at a rendezvous point.
///
/// All `n` participants must call [`wait`](Barrier::wait) before any of them
/// can proceed past it. The barrier is reusable — after all tasks pass through,
/// it resets for the next generation.
///
/// Exactly one task per generation is designated the "leader" via
/// [`BarrierWaitResult::is_leader`]. The leader can perform one-time work such
/// as resetting shared state between phases.
///
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed for
/// single-threaded async code.
///
/// # Examples
///
/// ```
/// use std::rc::Rc;
///
/// use rivio::sync::Barrier;
///
/// #[rivio::main]
/// async fn main() {
///     let barrier = Rc::new(Barrier::new(2));
///     let barrier2 = barrier.clone();
///
///     let handle = rivio::spawn(async move {
///         barrier2.wait().await
///     });
///
///     let result = barrier.wait().await;
///     let other_result = handle.await;
///
///     // Exactly one is the leader
///     assert!(result.is_leader() ^ other_result.is_leader());
/// }
/// ```
pub struct Barrier {
    waiters: WaiterList,
    n: usize,
    arrived: Cell<usize>,
    generation: Cell<u64>,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(Barrier: Send, Sync);

impl Barrier {
    /// Creates a new barrier that synchronizes `n` tasks.
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero.
    pub fn new(n: usize) -> Self {
        assert!(n > 0, "barrier participant count must be at least 1");
        Self {
            waiters: WaiterList::new(),
            n,
            arrived: Cell::new(0),
            generation: Cell::new(0),
            _marker: PhantomData,
        }
    }

    /// Returns a future that completes when all `n` tasks have arrived at the barrier.
    ///
    /// The returned [`BarrierWaitResult`] indicates whether this task is the
    /// designated leader for this generation.
    pub fn wait(&self) -> BarrierWait<'_> {
        BarrierWait {
            barrier: self,
            node: WaiterNode::new(),
            terminated: false,
            generation_at_entry: self.generation.get(),
        }
    }
}

impl fmt::Debug for Barrier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Barrier")
            .field("n", &self.n)
            .field("arrived", &self.arrived.get())
            .field("generation", &self.generation.get())
            .finish_non_exhaustive()
    }
}

/// Result returned by [`Barrier::wait`].
///
/// Indicates whether the current task is the leader for this barrier generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BarrierWaitResult {
    is_leader: bool,
}

impl BarrierWaitResult {
    /// Returns `true` for exactly one task per barrier generation.
    ///
    /// The leader can perform one-time work such as resetting shared state
    /// between phases.
    pub fn is_leader(&self) -> bool {
        self.is_leader
    }
}

/// Future returned by [`Barrier::wait`].
///
/// Completes when all participants have arrived at the barrier.
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct BarrierWait<'a> {
    barrier: &'a Barrier,
    #[pin]
    node: WaiterNode,
    terminated: bool,
    generation_at_entry: u64,
}

assert_not_impl_any!(BarrierWait<'_>: Send, Sync);

impl Future for BarrierWait<'_> {
    type Output = BarrierWaitResult;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<BarrierWaitResult> {
        let this = self.project();

        // Generation advanced means we were released by another task.
        if this.barrier.generation.get() > *this.generation_at_entry {
            // Clean up our node from the list if still present.
            this.barrier.waiters.cancel(&this.node);
            *this.terminated = true;
            return Poll::Ready(BarrierWaitResult { is_leader: false });
        }

        match this.barrier.waiters.poll_node(&this.node, cx) {
            WaiterPoll::Notified => {
                *this.terminated = true;
                Poll::Ready(BarrierWaitResult { is_leader: false })
            }
            WaiterPoll::Pending => Poll::Pending,
            WaiterPoll::Unregistered => {
                let arrived = this.barrier.arrived.get() + 1;
                this.barrier.arrived.set(arrived);

                if arrived == this.barrier.n {
                    // We are the last to arrive — release everyone.
                    this.barrier.arrived.set(0);
                    this.barrier
                        .generation
                        .set(this.barrier.generation.get() + 1);
                    this.barrier.waiters.wake_all();
                    *this.terminated = true;
                    Poll::Ready(BarrierWaitResult { is_leader: true })
                } else {
                    // Not enough participants yet — park.
                    this.barrier.waiters.register(&this.node, cx);
                    Poll::Pending
                }
            }
        }
    }
}

impl FusedFuture for BarrierWait<'_> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl PinnedDrop for BarrierWait<'_> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if *this.terminated {
            return;
        }
        let was_registered = this.node.is_linked();
        let was_notified = this.barrier.waiters.cancel(&this.node);
        if was_registered
            && !was_notified
            && this.barrier.generation.get() == *this.generation_at_entry
        {
            // We were registered (incremented arrived) but the barrier hasn't
            // released yet. Decrement the count so remaining tasks can still
            // reach the threshold.
            this.barrier.arrived.set(this.barrier.arrived.get() - 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::{Pin, pin};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use futures_util::future::FusedFuture;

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

    fn poll_once<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
        let mut cx = Context::from_waker(waker);
        fut.poll(&mut cx)
    }

    #[test_log::test]
    fn test_single_task_barrier() {
        let barrier = Barrier::new(1);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(barrier.wait());
        let result = poll_once(fut.as_mut(), &w);
        assert_eq!(result, Poll::Ready(BarrierWaitResult { is_leader: true }));
    }

    #[test_log::test]
    fn test_two_tasks_basic() {
        let barrier = Barrier::new(2);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // First task arrives — should be pending
        let mut fut1 = pin!(barrier.wait());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        // Second task arrives — both should complete
        let mut fut2 = pin!(barrier.wait());
        let result2 = poll_once(fut2.as_mut(), &w2);
        assert_eq!(
            result2,
            Poll::Ready(BarrierWaitResult { is_leader: true }),
            "the last arrival should be the leader"
        );

        // First task is woken and completes as non-leader
        assert!(waker1.was_woken(), "first waiter should have been woken");
        let result1 = poll_once(fut1.as_mut(), &w1);
        assert_eq!(result1, Poll::Ready(BarrierWaitResult { is_leader: false }));
    }

    #[test_log::test]
    fn test_three_tasks() {
        let barrier = Barrier::new(3);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();
        let waker3 = TestWaker::new();
        let w3 = waker3.waker();

        let mut fut1 = pin!(barrier.wait());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        let mut fut2 = pin!(barrier.wait());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        // Third task arrives — releases all
        let mut fut3 = pin!(barrier.wait());
        let result3 = poll_once(fut3.as_mut(), &w3);
        assert_eq!(result3, Poll::Ready(BarrierWaitResult { is_leader: true }));

        assert!(waker1.was_woken());
        assert!(waker2.was_woken());

        let result1 = poll_once(fut1.as_mut(), &w1);
        assert_eq!(result1, Poll::Ready(BarrierWaitResult { is_leader: false }));
        let result2 = poll_once(fut2.as_mut(), &w2);
        assert_eq!(result2, Poll::Ready(BarrierWaitResult { is_leader: false }));
    }

    #[test_log::test]
    fn test_multi_generation() {
        let barrier = Barrier::new(2);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        // Generation 0
        {
            let mut fut1 = pin!(barrier.wait());
            assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

            let mut fut2 = pin!(barrier.wait());
            assert_eq!(
                poll_once(fut2.as_mut(), &w2),
                Poll::Ready(BarrierWaitResult { is_leader: true })
            );

            let result1 = poll_once(fut1.as_mut(), &w1);
            assert_eq!(result1, Poll::Ready(BarrierWaitResult { is_leader: false }));
        }

        // Generation 1 — barrier is reusable
        {
            let mut fut1 = pin!(barrier.wait());
            assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

            let mut fut2 = pin!(barrier.wait());
            assert_eq!(
                poll_once(fut2.as_mut(), &w2),
                Poll::Ready(BarrierWaitResult { is_leader: true })
            );

            let result1 = poll_once(fut1.as_mut(), &w1);
            assert_eq!(result1, Poll::Ready(BarrierWaitResult { is_leader: false }));
        }

        assert_eq!(
            barrier.generation.get(),
            2,
            "two generations should have completed"
        );
    }

    #[test_log::test]
    fn test_cancelled_waiter() {
        let barrier = Barrier::new(3);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();
        let waker3 = TestWaker::new();
        let w3 = waker3.waker();

        // Two tasks arrive
        let mut fut1 = pin!(barrier.wait());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        // Second arrives then cancels
        {
            let mut fut_cancel = pin!(barrier.wait());
            assert_eq!(poll_once(fut_cancel.as_mut(), &w2), Poll::Pending);
            // Dropped here — arrived should be decremented
        }

        // Now only 1 is effectively arrived. Two more needed.
        let mut fut2 = pin!(barrier.wait());
        assert_eq!(poll_once(fut2.as_mut(), &w2), Poll::Pending);

        // Third arrival completes the barrier
        let mut fut3 = pin!(barrier.wait());
        assert_eq!(
            poll_once(fut3.as_mut(), &w3),
            Poll::Ready(BarrierWaitResult { is_leader: true })
        );

        assert!(waker1.was_woken());
        let result1 = poll_once(fut1.as_mut(), &w1);
        assert_eq!(result1, Poll::Ready(BarrierWaitResult { is_leader: false }));
    }

    #[test_log::test]
    fn test_fused_future() {
        let barrier = Barrier::new(1);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(barrier.wait());
        assert!(!fut.is_terminated());

        assert_eq!(
            poll_once(fut.as_mut(), &w),
            Poll::Ready(BarrierWaitResult { is_leader: true })
        );
        assert!(fut.is_terminated());
    }

    #[test_log::test]
    fn test_leader_is_last_arrival() {
        let barrier = Barrier::new(2);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let mut fut1 = pin!(barrier.wait());
        assert_eq!(poll_once(fut1.as_mut(), &w1), Poll::Pending);

        let mut fut2 = pin!(barrier.wait());
        let result2 = poll_once(fut2.as_mut(), &w2);

        // The task that completes the count is always the leader
        assert_eq!(result2, Poll::Ready(BarrierWaitResult { is_leader: true }));
    }

    #[test_log::test]
    #[should_panic(expected = "barrier participant count must be at least 1")]
    fn test_zero_participants_panics() {
        Barrier::new(0);
    }

    #[test_log::test]
    fn test_debug_impl() {
        let barrier = Barrier::new(3);
        let debug = format!("{barrier:?}");
        assert!(
            debug.contains("Barrier"),
            "Debug output should contain type name"
        );
        assert!(
            debug.contains("n: 3"),
            "Debug output should contain participant count"
        );
        assert!(
            debug.contains(".."),
            "Debug output should use non-exhaustive format"
        );
    }
}
