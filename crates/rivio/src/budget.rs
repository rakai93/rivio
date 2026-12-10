//! Cooperative preemption budget for task starvation prevention.
//!
//! Tracks how many I/O operations a task may complete per poll cycle before
//! being forced to yield. This prevents a single task from monopolizing the
//! executor by draining buffered multishot streams without yielding.
//!
//! The budget is set before each task poll and cleared afterward. Operations
//! ([`OpFuture`](crate::op_future::OpFuture) and [`OpStream`](crate::op_stream::OpStream))
//! consume one unit each time they return a ready result. When the budget
//! reaches zero, they return [`Poll::Pending`] and
//! wake themselves, deferring the result to the next poll cycle.
//!
//! Use [`unconstrained`] to opt out of budget enforcement for latency-critical paths.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::pin_project;

/// Default number of I/O operations a task may perform per poll cycle.
pub const DEFAULT_PREEMPTION_BUDGET: u32 = 128;

thread_local! {
    static BUDGET: Cell<Option<u32>> = const { Cell::new(None) };
}

/// Sets the budget for the current task poll cycle.
#[allow(clippy::inline_always)] // profiled hot path: called on every task poll cycle
#[inline(always)]
pub(crate) fn set(budget: u32) {
    BUDGET.set(Some(budget));
}

/// Clears the budget (no enforcement active).
#[allow(clippy::inline_always)] // profiled hot path: called on every task poll cycle
#[inline(always)]
pub(crate) fn clear() {
    BUDGET.set(None);
}

/// Saves the current budget and clears it, returning the saved state.
#[inline]
fn save_and_clear() -> Option<u32> {
    BUDGET.with(|b| b.replace(None))
}

/// Restores a previously saved budget state.
#[inline]
fn restore(saved: Option<u32>) {
    BUDGET.set(saved);
}

/// Attempts to consume one unit of budget.
///
/// Returns `true` if the operation may proceed (budget available or no budget active).
/// Returns `false` if the budget is exhausted and the caller must yield.
#[inline]
#[cfg(not(feature = "testing"))]
pub(crate) fn consume() -> bool {
    consume_impl()
}

/// Attempts to consume one unit of budget.
///
/// Returns `true` if the operation may proceed (budget available or no budget active).
/// Returns `false` if the budget is exhausted and the caller must yield.
// doc(hidden) because this is only public for benchmarks (which are external to the crate)
#[doc(hidden)]
#[inline]
#[cfg(feature = "testing")]
pub fn consume() -> bool {
    consume_impl()
}

#[inline]
fn consume_impl() -> bool {
    BUDGET.with(|b| match b.get() {
        None => true,
        Some(0) => false,
        Some(n) => {
            b.set(Some(n - 1));
            true
        }
    })
}

/// Runs a future without cooperative preemption budget enforcement.
///
/// Use this for latency-critical paths where yielding would add
/// unacceptable overhead (e.g., processing a batch of pre-validated
/// items that must complete atomically).
///
/// # Examples
///
/// ```
/// # #[rivio::main]
/// # async fn main() {
/// use rivio::unconstrained;
///
/// // This future will not be preempted regardless of how many
/// // I/O operations it performs.
/// let result = unconstrained(async {
///     // ... latency-critical work ...
///     42
/// }).await;
/// assert_eq!(result, 42);
/// # }
/// ```
#[inline]
pub fn unconstrained<F: Future>(future: F) -> Unconstrained<F> {
    Unconstrained { future }
}

/// Future wrapper that disables cooperative preemption budget enforcement.
///
/// Created by [`unconstrained`].
#[derive(Debug)]
#[must_use = "futures do nothing unless you `.await` or poll them"]
#[pin_project]
pub struct Unconstrained<F> {
    #[pin]
    future: F,
}

impl<F: Future> Future for Unconstrained<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let saved = save_and_clear();
        let result = self.project().future.poll(cx);
        restore(saved);
        result
    }
}

impl<F: FusedFuture> FusedFuture for Unconstrained<F> {
    fn is_terminated(&self) -> bool {
        self.future.is_terminated()
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

    use super::*;

    fn noop_raw_waker() -> RawWaker {
        fn noop(_: *const ()) {}
        fn clone(p: *const ()) -> RawWaker {
            RawWaker::new(p, &VTABLE)
        }
        const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        RawWaker::new(std::ptr::null(), &VTABLE)
    }

    #[test_log::test]
    fn test_no_budget_active_always_succeeds() {
        clear();
        assert!(consume(), "consume should succeed when no budget is active");
        assert!(
            consume(),
            "consume should succeed repeatedly without budget"
        );
    }

    #[test_log::test]
    fn test_budget_decrements() {
        set(3);
        assert!(consume(), "first consume should succeed");
        assert!(consume(), "second consume should succeed");
        assert!(consume(), "third consume should succeed");
        assert!(!consume(), "fourth consume should fail (budget exhausted)");
        assert!(!consume(), "fifth consume should still fail");
        clear();
    }

    #[test_log::test]
    fn test_clear_removes_budget() {
        set(1);
        assert!(consume(), "consume should succeed with budget=1");
        assert!(!consume(), "consume should fail with budget=0");
        clear();
        assert!(consume(), "consume should succeed after clear");
    }

    #[test_log::test]
    fn test_set_resets_budget() {
        set(1);
        assert!(consume(), "consume should succeed");
        assert!(!consume(), "budget should be exhausted");
        set(2);
        assert!(consume(), "consume should succeed after reset");
        assert!(consume(), "second consume should succeed");
        assert!(!consume(), "third consume should fail");
        clear();
    }

    #[test_log::test]
    fn test_unconstrained_saves_and_restores_budget() {
        set(2);
        assert!(consume(), "first consume should succeed");
        // Budget is now 1

        // SAFETY: noop_raw_waker returns a valid RawWaker with correct vtable
        let waker = unsafe { Waker::from_raw(noop_raw_waker()) };
        let mut cx = Context::from_waker(&waker);

        let future = unconstrained(std::future::ready(42));
        let mut pinned = pin!(future);
        let result = pinned.as_mut().poll(&mut cx);

        assert_eq!(result, Poll::Ready(42));
        // Budget should be restored to 1 (not cleared)
        assert!(consume(), "budget should be restored after unconstrained");
        assert!(!consume(), "budget should be exhausted after final consume");
    }
}
