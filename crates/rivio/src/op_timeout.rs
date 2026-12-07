//! Per-operation timeout for any [`Chainable`] future.
//!
//! This module provides [`OpTimeout`], a wrapper that attaches a kernel-level
//! deadline to any single I/O operation. If the operation does not complete
//! within the specified duration, it is automatically cancelled and the future
//! resolves with [`std::io::ErrorKind::TimedOut`].
//!
//! Use the [`.timeout()`](Chainable::timeout) method on any [`Chainable`] future:
//!
//! ```
//! use std::time::Duration;
//! use rivio::prelude::*;
//! use rivio::op_future::NopFuture;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let ex = Executor::current().unwrap();
//!     NopFuture::new(ex, ())
//!         .timeout(Duration::from_secs(5))
//!         .await
//! })??;
//! # Ok(())
//! # }
//! ```
//!
//! The timeout is enforced entirely within the kernel, requiring no userspace
//! timers or polling.
//!
//! If the operation completes before the deadline, the result is returned
//! normally. If the timeout fires first, the operation is cancelled and
//! the future resolves with `std::io::ErrorKind::TimedOut`.

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use error_stack::IntoReport;
use pin_project::pin_project;
use rivio_uring::op::{LinkTimeout, TimeoutFlags};

use crate::{
    Error, Result,
    op_chain::{Chainable, ChainableOps, OpPtrs},
    op_future::OpFuture,
};

/// A future that applies a kernel-level timeout to the wrapped operation.
///
/// Created by calling [`.timeout()`](Chainable::timeout) on any [`Chainable`] future.
/// On first poll, both the inner operation and a linked timeout are submitted
/// atomically. If the inner operation completes in time, the timeout is
/// automatically cancelled by the kernel and the result is returned. If the
/// timeout fires first, the inner operation is cancelled and an error with
/// [`std::io::ErrorKind::TimedOut`] is returned.
///
/// This type intentionally does **not** implement [`Chainable`] — a timeout
/// is a terminal combinator and cannot be chained further.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct OpTimeout<F: Chainable> {
    #[pin]
    inner: F,
    #[pin]
    timeout: OpFuture<LinkTimeout>,
    state: OpTimeoutState,
    inner_result: Option<F::Ok>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpTimeoutState {
    /// Not yet submitted.
    New,
    /// Both ops submitted; awaiting inner completion.
    Submitted,
    /// Inner completed; draining the timeout CQE.
    DrainingTimeout,
}

impl<F: Chainable> OpTimeout<F> {
    /// Creates a new timeout wrapper around the given chainable future.
    ///
    /// When the `testing` feature is enabled and a [`TimerMockMode`](crate::time::TimerMockMode)
    /// is active, the duration is overridden:
    /// - [`Instant`](crate::time::TimerMockMode::Instant) — duration is set to zero
    ///   so the kernel fires the timeout immediately.
    /// - [`Never`](crate::time::TimerMockMode::Never) — duration is set to a very
    ///   large value so the timeout never fires in practice.
    pub fn new(inner: F, duration: Duration) -> Self {
        let effective = Self::effective_duration(duration);
        let executor = inner.executor().clone();
        Self {
            inner,
            timeout: OpFuture::new(executor, LinkTimeout::new(effective, TimeoutFlags::empty())),
            state: OpTimeoutState::New,
            inner_result: None,
        }
    }

    #[inline]
    fn effective_duration(duration: Duration) -> Duration {
        #[cfg(feature = "testing")]
        match crate::time::timer_mock_mode() {
            Some(crate::time::TimerMockMode::Instant) => return Duration::ZERO,
            Some(crate::time::TimerMockMode::Never) => {
                // ~292 billion years — effectively infinite without overflowing
                // the i64 seconds field in __kernel_timespec.
                return Duration::from_secs((i64::MAX - 1) as u64);
            }
            None => {}
        }
        duration
    }
}

impl<F: Chainable> Future for OpTimeout<F> {
    type Output = Result<F::Ok>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        // On first poll, submit both operations as a linked pair.
        // Note: enqueue_linked calls Op::prepare on each operation, transitioning
        // them from New → Submitted. Subsequent polls of inner/timeout see state
        // Submitted and only update their waker via set_waker (no double-enqueue).
        if *this.state == OpTimeoutState::New {
            let mut ptrs = OpPtrs::new();
            // SAFETY: self is pinned via pin_project. Pointers remain valid.
            unsafe {
                this.inner
                    .as_mut()
                    .collect_op_ptrs_and_mark_submitted(&mut ptrs);
                this.timeout
                    .as_mut()
                    .collect_op_ptrs_and_mark_submitted(&mut ptrs);
            }
            let executor = this.inner.as_ref().get_ref().executor();
            // SAFETY: All pointers come from pinned inline ops.
            let indices = unsafe { executor.enqueue_linked(ptrs.as_slice(), cx.waker())? };
            // Store op keys back into each future
            let mut iter = indices.iter();
            this.inner.as_mut().store_op_keys(&mut iter);
            this.timeout.as_mut().store_op_keys(&mut iter);
            *this.state = OpTimeoutState::Submitted;
        }

        // Drive the inner operation.
        if *this.state == OpTimeoutState::Submitted {
            match this.inner.as_mut().poll(cx) {
                Poll::Ready(Ok(result)) => {
                    *this.inner_result = Some(result);
                    *this.state = OpTimeoutState::DrainingTimeout;
                }
                Poll::Ready(Err(err)) => {
                    // Check if this is a cancellation caused by our timeout firing.
                    let is_cancelled = err
                        .downcast_ref::<io::Error>()
                        .is_some_and(|e| e.raw_os_error() == Some(libc::ECANCELED));

                    if is_cancelled {
                        // The timeout fired and cancelled the inner op.
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "operation timed out",
                        )
                        .into_report()
                        .change_context(Error::IO)));
                    }

                    // Some other error — propagate as-is.
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => {
                    // Also poll the timeout so its waker is registered.
                    // If the timeout fires, it cancels the inner op which wakes us.
                    let _ = this.timeout.as_mut().poll(cx);
                    return Poll::Pending;
                }
            }
        }

        // Inner succeeded — drain the timeout CQE (it gets -ECANCELED → Ok(())).
        debug_assert_eq!(*this.state, OpTimeoutState::DrainingTimeout);
        match this.timeout.as_mut().poll(cx) {
            Poll::Ready(Ok(()) | Err(_)) => {
                // Timeout completed (cancelled by kernel since inner finished first).
                let result = this
                    .inner_result
                    .take()
                    .expect("inner_result was set above");
                Poll::Ready(Ok(result))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rivio_uring::probe::UringOperation;

    use super::*;
    use crate::{
        executor::Executor,
        op_future::NopFuture,
        time::{TimerMockMode, mock_timers},
        utils::tests::{cqe_with_result, make_executor},
    };

    #[test_log::test]
    fn test_op_completes_before_timeout() {
        let executor = make_executor();
        // Inner Nop succeeds, timeout gets -ECANCELED (cancelled because inner finished first)
        executor.expect_op(UringOperation::Nop, rivio_uring::Cqe::ZEROED);
        executor.expect_op(
            UringOperation::LinkTimeout,
            cqe_with_result(-libc::ECANCELED),
        );

        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex, 42u32)
                    .timeout(Duration::from_secs(5))
                    .await
            })
            .unwrap();

        assert_eq!(
            result.unwrap(),
            42,
            "should return the inner operation's result when it completes in time"
        );
    }

    #[test_log::test]
    fn test_timeout_fires_returns_timed_out_error() {
        let executor = make_executor();
        // Timeout fires: inner gets -ECANCELED, timeout gets -ETIME
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::ECANCELED));
        executor.expect_op(UringOperation::LinkTimeout, cqe_with_result(-libc::ETIME));

        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex, ())
                    .timeout(Duration::from_millis(1))
                    .await
            })
            .unwrap();

        let err = result.expect_err("should return an error when timeout fires");
        let io_err = err
            .downcast_ref::<io::Error>()
            .expect("should be an I/O error");
        assert_eq!(
            io_err.kind(),
            io::ErrorKind::TimedOut,
            "error kind should be TimedOut"
        );
    }

    #[test_log::test]
    fn test_real_error_propagates_not_as_timeout() {
        let executor = make_executor();
        // Inner fails with EIO, timeout gets -ECANCELED (kernel cancels it on link failure)
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::EIO));
        executor.expect_op(
            UringOperation::LinkTimeout,
            cqe_with_result(-libc::ECANCELED),
        );

        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex, ()).timeout(Duration::from_secs(5)).await
            })
            .unwrap();

        let err = result.expect_err("should return an error");
        let io_err = err
            .downcast_ref::<io::Error>()
            .expect("should be an I/O error");
        assert_ne!(
            io_err.kind(),
            io::ErrorKind::TimedOut,
            "a real I/O error should NOT be converted to TimedOut"
        );
    }

    #[test_log::test]
    fn test_mock_instant_submits_zero_duration() {
        let executor = make_executor();
        // In Instant mode, the LinkTimeout has duration=0 so the kernel fires
        // it immediately. Mock expects: inner cancelled, timeout fires.
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::ECANCELED));
        executor.expect_op(UringOperation::LinkTimeout, cqe_with_result(-libc::ETIME));

        let result = executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Instant);
                let ex = Executor::current().unwrap();
                NopFuture::new(ex, ())
                    .timeout(Duration::from_secs(30))
                    .await
            })
            .unwrap();

        let err = result.expect_err("should return timeout error in Instant mode");
        let io_err = err
            .downcast_ref::<io::Error>()
            .expect("should be an I/O error");
        assert_eq!(
            io_err.kind(),
            io::ErrorKind::TimedOut,
            "should be TimedOut in Instant mode"
        );
    }

    #[test_log::test]
    fn test_mock_never_inner_op_succeeds() {
        let executor = make_executor();
        // In Never mode, the LinkTimeout has a huge duration so it never fires.
        // Mock expects: inner succeeds, timeout gets cancelled.
        executor.expect_op(UringOperation::Nop, rivio_uring::Cqe::ZEROED);
        executor.expect_op(
            UringOperation::LinkTimeout,
            cqe_with_result(-libc::ECANCELED),
        );

        let result = executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let ex = Executor::current().unwrap();
                NopFuture::new(ex, 99u32)
                    .timeout(Duration::from_millis(1))
                    .await
            })
            .unwrap();

        assert_eq!(
            result.unwrap(),
            99,
            "inner op should succeed when timeout never fires"
        );
    }

    #[test_log::test]
    fn test_mock_none_uses_original_duration() {
        let executor = make_executor();
        // No mock mode — production path. Inner succeeds, timeout cancelled.
        executor.expect_op(UringOperation::Nop, rivio_uring::Cqe::ZEROED);
        executor.expect_op(
            UringOperation::LinkTimeout,
            cqe_with_result(-libc::ECANCELED),
        );

        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex, 7u32)
                    .timeout(Duration::from_secs(5))
                    .await
            })
            .unwrap();

        assert_eq!(
            result.unwrap(),
            7,
            "inner op should succeed with production duration"
        );
    }

    #[test_log::test]
    fn test_effective_duration_instant_is_zero() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let d = OpTimeout::<NopFuture<()>>::effective_duration(Duration::from_mins(1));
        assert_eq!(d, Duration::ZERO, "Instant mode should yield zero duration");
    }

    #[test_log::test]
    fn test_effective_duration_never_is_huge() {
        let _guard = mock_timers(TimerMockMode::Never);
        let d = OpTimeout::<NopFuture<()>>::effective_duration(Duration::from_secs(1));
        assert!(
            d.as_secs() > 1_000_000_000,
            "Never mode should yield a very large duration, got {d:?}"
        );
    }

    #[test_log::test]
    fn test_effective_duration_none_unchanged() {
        // No mock guard — should return the input unchanged.
        let d = OpTimeout::<NopFuture<()>>::effective_duration(Duration::from_secs(42));
        assert_eq!(
            d,
            Duration::from_secs(42),
            "no mock mode should leave duration unchanged"
        );
    }
}
