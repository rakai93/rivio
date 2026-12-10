//! Timer primitives built on top of `io_uring`.
//!
//! This module provides:
//! - [`Timer`] — a future that resolves after a specified duration.
//! - [`Interval`] — a stream that yields at fixed time intervals.
//! - [`timeout()`] — races an arbitrary future against a deadline.
//!
//! All types are implemented using `io_uring` timeout operations and participate
//! in the normal completion flow rather than relying on a separate timer wheel.
//!
//! # Usage
//!
//! ```no_run
//! use std::pin::pin;
//! use std::time::Duration;
//! use rivio::prelude::*;
//! use rivio::time::{Timer, Interval, interval, timeout, TimedOut};
//! use futures_util::StreamExt;
//!
//! # fn example(executor: Executor) {
//! executor.block_on(async {
//!     // One-shot sleep
//!     Timer::new(Duration::from_millis(100)).await.unwrap();
//!
//!     // Race a future against a deadline
//!     let result = timeout(Duration::from_secs(5), async { 42 }).await;
//!     assert_eq!(result, Ok(42));
//!
//!     // Periodic interval
//!     let mut ticker = pin!(interval(Duration::from_secs(1)));
//!     ticker.as_mut().tick().await.unwrap();
//! }).unwrap();
//! # }
//! ```
//!
//! All types must be created inside an executor context; calling their constructors
//! outside one will panic.
//!
//! # Testing Support
//!
//! When the `testing` feature is enabled, timer behavior can be controlled via
//! [`mock_timers`]. This allows unit tests to run without wall-clock delays:
//!
//! - [`TimerMockMode::Instant`] — timers resolve immediately, intervals yield
//!   on every poll, and per-operation timeouts ([`.timeout()`](crate::op_chain::Chainable::timeout))
//!   fire immediately (cancelling the inner operation).
//! - [`TimerMockMode::Never`] — timers and intervals stay pending forever,
//!   and per-operation timeouts never fire (the inner operation runs freely).
//!
//! Mock mode is **off by default** — all timers use the real `io_uring` path
//! until explicitly enabled. See [`mock_timers`] for usage.

use std::{
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};

use error_stack::IntoReport;
use futures_util::Stream;
use futures_util::future::FusedFuture;
use futures_util::stream::FusedStream;
use pin_project::{pin_project, pinned_drop};
use rivio_uring::OpKey;
use rivio_uring::op::{
    CheckedOpState, CheckedOpWrapper, Op, Timeout as UringTimeout, TimeoutFlags,
};

#[cfg(not(kernel_6_0))]
use futures_util::StreamExt;

use crate::{Result, budget, executor::Executor, op_future::OpFuture};

/// Controls how timer primitives behave during tests.
///
/// When enabled via [`mock_timers`], this mode overrides the normal `io_uring`
/// timeout path for [`Timer`], [`Interval`], and per-operation timeouts
/// ([`.timeout()`](crate::op_chain::Chainable::timeout)):
///
/// | Mode | `Timer` | `Interval` | `.timeout(dur)` |
/// |------|---------|------------|-----------------|
/// | [`Instant`](Self::Instant) | Resolves immediately | Yields on every poll | Fires immediately (cancels inner op) |
/// | [`Never`](Self::Never) | Stays pending forever | Stays pending forever | Never fires (inner runs freely) |
///
/// See [`mock_timers`] for how to activate a mode.
#[cfg(feature = "testing")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerMockMode {
    /// Timers resolve immediately, intervals yield on every poll,
    /// and per-operation timeouts fire at once (cancelling the inner operation).
    Instant,
    /// Timers and intervals never resolve (always [`Poll::Pending`]),
    /// and per-operation timeouts never fire (the inner operation runs freely).
    Never,
}

#[cfg(feature = "testing")]
thread_local! {
    static TIMER_MOCK_MODE: std::cell::Cell<Option<TimerMockMode>> = const { std::cell::Cell::new(None) };
}

/// Returns the active timer mock mode for the current thread, if any.
///
/// When `None`, all timer primitives follow the production path.
#[cfg(feature = "testing")]
#[inline]
pub fn timer_mock_mode() -> Option<TimerMockMode> {
    TIMER_MOCK_MODE.with(std::cell::Cell::get)
}

/// Enables a timer mock mode for the current thread.
///
/// Returns a [`TimerMockGuard`] that restores the previous mode on drop.
/// While the guard is alive:
///
/// - [`TimerMockMode::Instant`] — [`Timer`] resolves immediately, [`Interval`]
///   yields on every poll, and [`.timeout()`](crate::op_chain::Chainable::timeout)
///   fires immediately (cancelling the inner operation).
/// - [`TimerMockMode::Never`] — [`Timer`] and [`Interval`] return
///   [`Poll::Pending`] forever, and per-operation timeouts never fire.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use rivio::prelude::*;
/// use rivio::time::{Timer, TimerMockMode, mock_timers};
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let _guard = mock_timers(TimerMockMode::Instant);
///     // This completes immediately — no 10 s wall-clock wait.
///     Timer::new(Duration::from_secs(10)).await?;
///     Ok(())
/// }
/// ```
#[cfg(feature = "testing")]
pub fn mock_timers(mode: TimerMockMode) -> TimerMockGuard {
    let previous = TIMER_MOCK_MODE.with(|cell| cell.replace(Some(mode)));
    TimerMockGuard { previous }
}

/// Guard returned by [`mock_timers`] that restores the previous mock mode on drop.
///
/// Supports nesting: an inner guard restores the outer guard's mode.
#[cfg(feature = "testing")]
#[must_use = "the mock mode is cleared when the guard is dropped"]
pub struct TimerMockGuard {
    previous: Option<TimerMockMode>,
}

#[cfg(feature = "testing")]
impl Drop for TimerMockGuard {
    fn drop(&mut self) {
        TIMER_MOCK_MODE.with(|cell| cell.set(self.previous));
    }
}

/// Error returned when a [`Timeout`] future expires before the inner future
/// completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("operation timed out")]
pub struct TimedOut;

/// Races `future` against a [`Timer`] of the given `duration`.
///
/// On each poll the inner future is polled first (biased). If it completes
/// before the timer, its output is returned as `Ok(T)`. If the timer fires
/// first, [`Err(TimedOut)`](TimedOut) is returned.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use rivio::prelude::*;
/// use rivio::time::{timeout, TimedOut};
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let result = timeout(Duration::from_millis(10), std::future::pending::<()>()).await;
///     assert_eq!(result, Err(TimedOut));
///     Ok(())
/// }
/// ```
///
/// # Panics
///
/// Panics if called outside of an executor (because [`Timer::new`] panics).
pub fn timeout<F: Future>(duration: Duration, future: F) -> Timeout<F> {
    Timeout {
        future,
        timer: Timer::new(duration),
        terminated: false,
    }
}

/// Future returned by [`timeout()`].
///
/// Polls the inner future first (biased toward completion), then the timer.
/// Resolves to `Ok(T)` if the future wins, or `Err(TimedOut)` if the timer
/// fires.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct Timeout<F> {
    #[pin]
    future: F,
    #[pin]
    timer: Timer,
    terminated: bool,
}

impl<F: Future> Future for Timeout<F> {
    type Output = std::result::Result<F::Output, TimedOut>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();

        if let Poll::Ready(output) = this.future.poll(cx) {
            *this.terminated = true;
            return Poll::Ready(Ok(output));
        }

        if this.timer.poll(cx).is_ready() {
            *this.terminated = true;
            return Poll::Ready(Err(TimedOut));
        }

        Poll::Pending
    }
}

impl<F: Future> FusedFuture for Timeout<F> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

/// A timer future that resolves after a given duration, with optional deadline
/// reset support.
///
/// Created via [`Timer::new`] or the [`sleep`] convenience function. The timer
/// can be [`reset`](Self::reset) to a new duration while pinned — on kernel
/// 5.11+ this uses an atomic `IORING_TIMEOUT_UPDATE`; on older kernels it falls
/// back to cancel-and-resubmit.
///
/// # Lazy deadline validation
///
/// When [`reset`](Self::reset) extends the deadline past the current in-flight
/// kernel timeout, the update is performed entirely in userspace — no SQE is
/// submitted. When the kernel timeout fires at the old (earlier) deadline,
/// [`poll`](Future::poll) checks the userspace deadline and either resubmits
/// for the remaining duration or reports genuine expiry. This eliminates
/// virtually all kernel overhead for the common "reset on every recv" pattern
/// used by HTTP read timeouts.
///
/// When [`reset`](Self::reset) shortens the deadline, the kernel timeout is
/// updated via `IORING_TIMEOUT_UPDATE` (5.11+) or cancel-and-resubmit as
/// before — the lazy path cannot be used because the kernel would fire too late.
///
/// # Examples
///
/// ```no_run
/// use std::pin::pin;
/// use std::time::Duration;
/// use rivio::prelude::*;
/// use rivio::time::Timer;
///
/// # fn example(executor: Executor) {
/// executor.block_on(async {
///     let mut timer = pin!(Timer::new(Duration::from_secs(5)));
///     // Reset the deadline before the timer fires.
///     timer.as_mut().reset(Duration::from_secs(10));
///     timer.await.unwrap();
/// }).unwrap();
/// # }
/// ```
#[pin_project(PinnedDrop)]
#[must_use = "futures do nothing unless polled"]
pub struct Timer {
    #[pin]
    timeout_op: CheckedOpWrapper<UringTimeout>,
    #[cfg(not(test))]
    executor: Executor,
    #[cfg(test)]
    pub(crate) executor: Executor,
    timeout_key: Option<OpKey>,
    /// Duration of the currently configured timeout operation. Stored because
    /// [`UringTimeout`] does not expose its duration after construction.
    duration: Duration,
    /// Absolute instant at which the in-flight kernel timeout will fire.
    /// Set when the timeout is first submitted to the ring (or resubmitted
    /// after a lazy resubmit). `None` when no timeout is in-flight.
    kernel_deadline: Option<Instant>,
    /// The user's true desired deadline, set by lazy resets that extend the
    /// deadline past [`kernel_deadline`](Self::kernel_deadline). When `Some`
    /// and the kernel timeout fires, [`poll`](Future::poll) checks whether
    /// the deadline truly passed before returning `Ready`.
    desired_deadline: Option<Instant>,
}

/// Creates a new [`Timer`] that resolves after `duration`.
///
/// This is a convenience function equivalent to [`Timer::new`].
///
/// # Panics
///
/// Panics if called outside of an executor.
#[inline]
pub fn sleep(duration: Duration) -> Timer {
    Timer::new(duration)
}

impl Timer {
    /// Creates a new timer that sleeps for a given duration.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn new(duration: Duration) -> Self {
        let executor = Executor::current().expect("`Timer::new` called outside of an executor");
        Self {
            timeout_op: CheckedOpWrapper::new(UringTimeout::new(
                duration,
                0,
                TimeoutFlags::ETIME_SUCCESS,
            )),
            executor,
            timeout_key: None,
            duration,
            kernel_deadline: None,
            desired_deadline: None,
        }
    }

    /// Resets the timer to fire after a new `duration` from now.
    ///
    /// If the timer has not yet been polled (not submitted to the kernel), the
    /// duration is replaced in-place. If the timer is already in-flight, the
    /// deadline is updated atomically via `IORING_TIMEOUT_UPDATE` on kernel 5.11+
    /// or via cancel-and-resubmit on older kernels. If the timer has already
    /// fired, it is restarted as if newly created.
    ///
    /// # Panics
    ///
    /// Panics if the timer is in an inconsistent state (should not happen under
    /// normal usage).
    pub fn reset(self: Pin<&mut Self>, duration: Duration) {
        #[cfg(feature = "testing")]
        if timer_mock_mode().is_some() {
            return;
        }

        let mut this = self.project();

        match this.timeout_op.as_ref().state() {
            CheckedOpState::New => {
                let new_timeout = UringTimeout::new(duration, 0, TimeoutFlags::ETIME_SUCCESS);
                this.timeout_op
                    .as_mut()
                    .try_reset(new_timeout)
                    .expect("try_reset must succeed in New state");
                *this.duration = duration;
                *this.kernel_deadline = None;
                *this.desired_deadline = None;
            }
            CheckedOpState::Submitted => {
                let key = this
                    .timeout_key
                    .expect("Submitted state implies OpKey is set");
                let new_deadline = Instant::now() + duration;
                if this.kernel_deadline.is_some_and(|kd| new_deadline >= kd) {
                    // Extending — pure userspace, no kernel interaction.
                    *this.desired_deadline = Some(new_deadline);
                } else {
                    // Shortening (or no kernel_deadline) — must update the kernel.
                    *this.desired_deadline = None;
                    *this.kernel_deadline = Some(new_deadline);
                    Self::reset_submitted(this.executor, key, duration);
                }
                *this.duration = duration;
            }
            CheckedOpState::Completed => {
                // Drop the result, then reset.
                this.timeout_op.as_mut().take_result().ok();
                let new_timeout = UringTimeout::new(duration, 0, TimeoutFlags::ETIME_SUCCESS);
                this.timeout_op
                    .as_mut()
                    .try_reset(new_timeout)
                    .expect("try_reset must succeed after take_result");
                *this.timeout_key = None;
                *this.duration = duration;
                *this.kernel_deadline = None;
                *this.desired_deadline = None;
            }
            CheckedOpState::ResultTaken => {
                let new_timeout = UringTimeout::new(duration, 0, TimeoutFlags::ETIME_SUCCESS);
                this.timeout_op
                    .as_mut()
                    .try_reset(new_timeout)
                    .expect("try_reset must succeed in ResultTaken state");
                *this.timeout_key = None;
                *this.duration = duration;
                *this.kernel_deadline = None;
                *this.desired_deadline = None;
            }
        }
    }

    /// Submits a fire-and-forget `TimeoutUpdate` operation on kernel 5.11+, or
    /// falls back to cancel+resubmit on older kernels.
    #[cfg(kernel_5_11)]
    fn reset_submitted(executor: &Executor, key: OpKey, duration: Duration) {
        use rivio_uring::op::TimeoutUpdate;

        let update = TimeoutUpdate::new(key, duration, TimeoutFlags::ETIME_SUCCESS);
        let fut = OpFuture::new(executor.clone(), update);
        // Fire-and-forget: the update CQE is informational. If detach
        // fails (SQ full), the timer keeps its old deadline — best-effort.
        let _ = Box::pin(fut).detach();
    }

    #[cfg(not(kernel_5_11))]
    fn reset_submitted(executor: &Executor, key: OpKey, _duration: Duration) {
        // Cancel the slab slot. The Timeout op has no kernel residual.
        executor.cancel_slot(key, None);
        // The CheckedOpWrapper is still in Submitted state; the cancelled CQE
        // will arrive and transition it to Completed. The next poll() will
        // see the Completed state and return the error, but since the caller
        // already called reset(), this path is best-effort on old kernels.
    }
}

impl Future for Timer {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        #[cfg(feature = "testing")]
        match timer_mock_mode() {
            Some(TimerMockMode::Instant) => return Poll::Ready(Ok(())),
            Some(TimerMockMode::Never) => return Poll::Pending,
            None => {}
        }

        let mut this = self.project();

        // Handle completed operation
        if this.timeout_op.as_ref().state() == CheckedOpState::Completed {
            if let Some(deadline) = *this.desired_deadline {
                // A lazy reset was performed. Check if the timer truly expired.
                let result = this.timeout_op.as_mut().take_result();
                if result.is_ok() {
                    let now = Instant::now();
                    if now < deadline {
                        // Deadline was extended — resubmit for remaining time.
                        let remaining = deadline - now;
                        *this.desired_deadline = None;
                        *this.kernel_deadline = None;
                        *this.timeout_key = None;
                        *this.duration = remaining;
                        let new_op = UringTimeout::new(remaining, 0, TimeoutFlags::ETIME_SUCCESS);
                        this.timeout_op
                            .as_mut()
                            .try_reset(new_op)
                            .expect("try_reset must succeed in ResultTaken state");
                        // Fall through to the New-state enqueue path below.
                    } else {
                        // Timer genuinely expired.
                        *this.desired_deadline = None;
                        *this.kernel_deadline = None;
                        if !budget::consume() {
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        return Poll::Ready(Ok(()));
                    }
                } else {
                    // Actual error (e.g., cancel) — propagate regardless of lazy deadline.
                    *this.desired_deadline = None;
                    *this.kernel_deadline = None;
                    if !budget::consume() {
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    return Poll::Ready(
                        result.map_err(|e| e.into_error().change_context(crate::Error::IO)),
                    );
                }
            } else {
                // No lazy deadline — normal completion.
                if !budget::consume() {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                return Poll::Ready(
                    this.timeout_op
                        .as_mut()
                        .take_result()
                        .map_err(|e| e.into_error().change_context(crate::Error::IO)),
                );
            }
        }

        // Check kernel support
        let op_code = this.timeout_op.as_ref().op_code();
        if let Some(mut probe) = this.executor.probe_mut()
            && !probe.opcode_supported(op_code)
        {
            return Poll::Ready(Err(std::io::Error::from(std::io::ErrorKind::Unsupported)
                .into_report()
                .change_context(crate::Error::OperationNotSupported(op_code))));
        }

        // Enqueue or update waker
        if this.timeout_op.as_ref().state() == CheckedOpState::New {
            let op_ptr: *mut dyn Op = unsafe {
                // SAFETY: timeout_op is pinned via pin_project. The pointer is
                // valid as long as self is pinned (guaranteed by PinnedDrop).
                let raw: *mut CheckedOpWrapper<UringTimeout> = this.timeout_op.get_unchecked_mut();
                raw as *mut dyn Op
            };
            // SAFETY: The operation is pinned inline in this future. It remains
            // valid until either the CQE is processed or we cancel in PinnedDrop.
            match unsafe { this.executor.enqueue_op(op_ptr, cx.waker()) } {
                Ok(key) => {
                    *this.timeout_key = Some(key);
                    *this.kernel_deadline = Some(Instant::now() + *this.duration);
                }
                Err(err) if is_busy(&err) => {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Err(err) => return Poll::Ready(Err(err)),
            }
        } else if let Some(key) = *this.timeout_key {
            this.executor.set_waker(key, cx.waker());
        }

        Poll::Pending
    }
}

/// Returns `true` if the error signals a temporarily full submission queue.
#[inline]
fn is_busy(err: &error_stack::Report<crate::Error>) -> bool {
    if let Some(err) = err.downcast_ref::<std::io::Error>()
        && err.kind() == std::io::ErrorKind::ResourceBusy
    {
        return true;
    }
    false
}

impl FusedFuture for Timer {
    fn is_terminated(&self) -> bool {
        self.timeout_op.state() == CheckedOpState::ResultTaken
    }
}

#[pinned_drop]
impl PinnedDrop for Timer {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if this.timeout_op.as_ref().state() == CheckedOpState::Submitted
            && let Some(key) = *this.timeout_key
        {
            let residual = this.timeout_op.take_kernel_residual();
            this.executor.cancel_slot(key, residual);
        }
    }
}

cfg_if::cfg_if! {
    if #[cfg(kernel_6_0)] {
        use crate::op_stream::OpStream;
        use futures_util::StreamExt;
        use rivio_uring::op::MultishotTimeout;

        /// A stream that yields `()` at fixed time intervals.
        ///
        /// On kernel 6.0+, this uses a multishot timeout operation — the kernel
        /// rearms the timer automatically after each tick, requiring only a single
        /// SQE submission for all future ticks.
        ///
        /// On older kernels, this falls back to resubmitting single-shot timeouts
        /// after each tick.
        ///
        /// # Usage
        ///
        /// ```no_run
        /// use std::time::Duration;
        /// use rivio::prelude::*;
        /// use rivio::time::interval;
        /// use futures_util::StreamExt;
        ///
        /// # fn example(executor: Executor) {
        /// executor.block_on(async {
        ///     let mut ticker = std::pin::pin!(interval(Duration::from_secs(1)));
        ///     loop {
        ///         ticker.as_mut().tick().await.unwrap();
        ///         // do periodic work...
        ///     }
        /// }).unwrap();
        /// # }
        /// ```
        #[pin_project]
        #[must_use = "streams do nothing unless polled"]
        pub struct Interval {
            #[pin]
            stream: OpStream<MultishotTimeout>,
        }

        impl Interval {
            /// Creates a new interval that fires every `period`.
            ///
            /// The first tick fires after `period` elapses.
            ///
            /// # Panics
            ///
            /// Panics if called outside of an executor.
            #[inline]
            pub fn new(period: Duration) -> Self {
                let executor =
                    Executor::current().expect("`Interval::new` called outside of an executor");
                Self {
                    stream: OpStream::new(executor, MultishotTimeout::from_period(period)),
                }
            }

            /// Waits for the next tick.
            ///
            /// This is a convenience method equivalent to calling
            /// `StreamExt::next()` and unwrapping the `Option`.
            ///
            /// # Errors
            ///
            /// Returns an error if the underlying timeout operation fails.
            ///
            /// # Panics
            ///
            /// Panics if the multishot stream terminates unexpectedly (should not
            /// happen under normal operation).
            #[inline]
            pub async fn tick(mut self: Pin<&mut Self>) -> Result<()> {
                self.as_mut().next()
                    .await
                    .expect("multishot interval stream should not terminate spontaneously")
            }
        }

        impl Stream for Interval {
            type Item = Result<()>;

            #[inline]
            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                #[cfg(feature = "testing")]
                match timer_mock_mode() {
                    Some(TimerMockMode::Instant) => return Poll::Ready(Some(Ok(()))),
                    Some(TimerMockMode::Never) => return Poll::Pending,
                    None => {}
                }
                self.project().stream.poll_next(cx)
            }
        }

        impl FusedStream for Interval {
            #[inline]
            fn is_terminated(&self) -> bool {
                self.stream.is_terminated()
            }
        }
    } else {
        /// A stream that yields `()` at fixed time intervals.
        ///
        /// On kernels older than 6.0, this resubmits single-shot timeouts
        /// after each tick. On kernel 6.0+, multishot timeout is used instead
        /// (zero-overhead periodic delivery with a single SQE submission).
        ///
        /// # Usage
        ///
        /// ```no_run
        /// use std::time::Duration;
        /// use rivio::prelude::*;
        /// use rivio::time::interval;
        /// use futures_util::StreamExt;
        ///
        /// # fn example(executor: Executor) {
        /// executor.block_on(async {
        ///     let mut ticker = std::pin::pin!(interval(Duration::from_secs(1)));
        ///     loop {
        ///         ticker.as_mut().tick().await.unwrap();
        ///         // do periodic work...
        ///     }
        /// }).unwrap();
        /// # }
        /// ```
        #[pin_project]
        #[must_use = "streams do nothing unless polled"]
        pub struct Interval {
            #[pin]
            future: OpFuture<UringTimeout>,
            period: Duration,
        }

        impl Interval {
            /// Creates a new interval that fires every `period`.
            ///
            /// The first tick fires after `period` elapses.
            ///
            /// # Panics
            ///
            /// Panics if called outside of an executor.
            #[inline]
            pub fn new(period: Duration) -> Self {
                let executor =
                    Executor::current().expect("`Interval::new` called outside of an executor");
                Self {
                    future: OpFuture::new(
                        executor,
                        UringTimeout::new(period, 0, TimeoutFlags::ETIME_SUCCESS),
                    ),
                    period,
                }
            }

            /// Waits for the next tick.
            ///
            /// This is a convenience method equivalent to calling
            /// `StreamExt::next()` and unwrapping the `Option`.
            ///
            /// # Errors
            ///
            /// Returns an error if the underlying timeout operation fails.
            ///
            /// # Panics
            ///
            /// Panics if the interval stream terminates unexpectedly (should not
            /// happen under normal operation).
            #[inline]
            pub async fn tick(mut self: Pin<&mut Self>) -> Result<()> {
                self.as_mut()
                    .next()
                    .await
                    .expect("interval stream should never terminate")
            }
        }

        impl Stream for Interval {
            type Item = Result<()>;

            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                #[cfg(feature = "testing")]
                match timer_mock_mode() {
                    Some(TimerMockMode::Instant) => return Poll::Ready(Some(Ok(()))),
                    Some(TimerMockMode::Never) => return Poll::Pending,
                    None => {}
                }
                let mut this = self.project();
                match this.future.as_mut().poll(cx) {
                    Poll::Ready(result) => {
                        // Rearm the timer for the next tick by replacing the future.
                        let period = *this.period;
                        let executor = Executor::current()
                            .expect("Interval polled outside of an executor");
                        this.future.set(OpFuture::new(
                            executor,
                            UringTimeout::new(period, 0, TimeoutFlags::ETIME_SUCCESS),
                        ));
                        Poll::Ready(Some(result))
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
        }

        impl FusedStream for Interval {
            #[inline]
            fn is_terminated(&self) -> bool {
                false
            }
        }
    }
}

/// Creates a new [`Interval`] that fires every `period`.
///
/// This is a convenience function equivalent to [`Interval::new`].
///
/// # Panics
///
/// Panics if called outside of an executor.
#[inline]
pub fn interval(period: Duration) -> Interval {
    Interval::new(period)
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::time::Duration;

    use futures_util::Stream;
    use futures_util::future::FusedFuture;
    use rivio_uring::probe::UringOperation;

    use super::{Interval, Timer, interval};
    use crate::time::{TimerMockMode, mock_timers};
    use crate::utils::tests::{cqe_with_result, make_executor, wake_flag};

    #[test_log::test]
    #[should_panic(expected = "`Timer::new` called outside of an executor")]
    fn test_timer_new_panics_outside_executor() {
        drop(Timer::new(Duration::from_millis(1)));
    }

    #[test_log::test]
    fn test_timer_can_be_created_inside_executor() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _timer = Timer::new(Duration::from_millis(0));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timer_poll_via_block_on() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor
            .block_on(async {
                let timer = Timer::new(Duration::from_millis(0));
                let result = timer.await;
                assert!(
                    result.is_ok(),
                    "timer should succeed when kernel returns -ETIME"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "`Interval::new` called outside of an executor")]
    fn test_interval_new_panics_outside_executor() {
        drop(Interval::new(Duration::from_millis(1)));
    }

    #[test_log::test]
    fn test_interval_can_be_created_inside_executor() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _interval = Interval::new(Duration::from_millis(100));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_interval_convenience_function() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _ticker = interval(Duration::from_millis(100));
            })
            .unwrap();
    }

    #[cfg(kernel_6_0)]
    mod since_kernel_6_0 {
        use std::pin::pin;

        use rivio_uring::CqeFlags;

        use super::*;

        #[test_log::test]
        fn test_interval_tick_yields_on_multishot_cqe() {
            let executor = make_executor();
            // Multishot: CQE with MORE flag keeps the stream alive
            let mut cqe = cqe_with_result(-libc::ETIME);
            cqe.flags.insert(CqeFlags::MORE);
            executor.expect_op(UringOperation::Timeout, cqe);
            executor.expect_op(UringOperation::AsyncCancel, rivio_uring::Cqe::ZEROED);

            executor
                .block_on(async {
                    let mut ticker = pin!(Interval::new(Duration::from_millis(10)));
                    let result = ticker.as_mut().tick().await;
                    assert!(result.is_ok(), "tick should succeed on -ETIME");
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_interval_stream_multiple_ticks() {
            let executor = make_executor();
            // Two ticks with MORE, simulating multishot behavior
            executor.expect_sqe(|sqe| {
                if sqe.opcode != UringOperation::Timeout {
                    return None;
                }
                let mut cqe = cqe_with_result(-libc::ETIME);
                cqe.flags.insert(CqeFlags::MORE);
                Some(cqe)
            });
            executor.expect_op(UringOperation::AsyncCancel, rivio_uring::Cqe::ZEROED);

            executor
                .block_on(async {
                    let mut ticker = pin!(Interval::new(Duration::from_millis(10)));
                    let result = ticker.as_mut().tick().await;
                    assert!(result.is_ok(), "first tick should succeed");
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_interval_stream_is_not_terminated_initially() {
            let executor = make_executor();
            executor
                .block_on(async {
                    let ticker = Interval::new(Duration::from_millis(100));
                    assert!(
                        !futures_util::stream::FusedStream::is_terminated(&ticker.stream),
                        "interval stream should not be terminated initially"
                    );
                })
                .unwrap();
        }
    }

    #[cfg(not(kernel_6_0))]
    mod before_kernel_6_0 {
        use std::pin::pin;

        use futures_util::StreamExt;

        use super::*;

        #[test_log::test]
        fn test_interval_tick_fallback() {
            let executor = make_executor();
            // First tick
            executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));

            executor
                .block_on(async {
                    let mut ticker = pin!(Interval::new(Duration::from_millis(10)));
                    let result = ticker.as_mut().tick().await;
                    assert!(result.is_ok(), "first tick should succeed");
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_interval_stream_multiple_ticks_fallback() {
            let executor = make_executor();
            // Two ticks - each needs a separate Timeout op
            executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
            executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));

            executor
                .block_on(async {
                    let mut ticker = pin!(Interval::new(Duration::from_millis(10)));
                    let result1 = ticker.as_mut().tick().await;
                    assert!(result1.is_ok(), "first tick should succeed");
                    let result2 = ticker.as_mut().tick().await;
                    assert!(result2.is_ok(), "second tick should succeed");
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_interval_poll_next_returns_some() {
            let executor = make_executor();
            executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));

            executor
                .block_on(async {
                    let mut ticker = pin!(Interval::new(Duration::from_millis(10)));
                    let item = ticker.next().await;
                    assert!(item.is_some(), "interval stream should always yield Some");
                    assert!(item.unwrap().is_ok(), "tick result should be Ok");
                })
                .unwrap();
        }
    }

    #[test_log::test]
    fn test_mock_timer_instant_resolves_immediately() {
        let executor = make_executor();
        // No expectations set — timer must not touch the ring.
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Instant);
                let result = Timer::new(Duration::from_hours(1)).await;
                assert!(result.is_ok(), "timer should resolve Ok in Instant mode");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_mock_timer_never_stays_pending() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let mut timer = pin!(Timer::new(Duration::from_millis(0)));
                let (waker, _flag) = wake_flag();
                let mut cx = std::task::Context::from_waker(&waker);
                let poll = timer.as_mut().poll(&mut cx);
                assert!(poll.is_pending(), "timer should be Pending in Never mode");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_mock_timer_none_uses_production_path() {
        let executor = make_executor();
        // With no mock mode set, Timer should submit a real Timeout op.
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor
            .block_on(async {
                let result = Timer::new(Duration::from_millis(0)).await;
                assert!(result.is_ok(), "timer should succeed via production path");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_mock_interval_instant_yields_on_every_poll() {
        let executor = make_executor();
        // No expectations — interval must not touch the ring.
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Instant);
                let mut ticker = pin!(Interval::new(Duration::from_hours(1)));
                let r1 = ticker.as_mut().tick().await;
                assert!(r1.is_ok(), "first tick should be Ok in Instant mode");
                let r2 = ticker.as_mut().tick().await;
                assert!(r2.is_ok(), "second tick should be Ok in Instant mode");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_mock_interval_never_stays_pending() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let mut ticker = pin!(Interval::new(Duration::from_millis(1)));
                let (waker, _flag) = wake_flag();
                let mut cx = std::task::Context::from_waker(&waker);
                let poll = ticker.as_mut().poll_next(&mut cx);
                assert!(
                    poll.is_pending(),
                    "interval should be Pending in Never mode"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_mock_guard_restores_previous_mode() {
        let executor = make_executor();
        executor
            .block_on(async {
                assert_eq!(
                    crate::time::timer_mock_mode(),
                    None,
                    "no mock mode initially"
                );

                let guard_outer = mock_timers(TimerMockMode::Never);
                assert_eq!(
                    crate::time::timer_mock_mode(),
                    Some(TimerMockMode::Never),
                    "outer guard sets Never"
                );

                {
                    let _guard_inner = mock_timers(TimerMockMode::Instant);
                    assert_eq!(
                        crate::time::timer_mock_mode(),
                        Some(TimerMockMode::Instant),
                        "inner guard overrides to Instant"
                    );
                }
                // Inner guard dropped — should restore outer mode.
                assert_eq!(
                    crate::time::timer_mock_mode(),
                    Some(TimerMockMode::Never),
                    "inner guard drop restores Never"
                );

                drop(guard_outer);
                assert_eq!(
                    crate::time::timer_mock_mode(),
                    None,
                    "outer guard drop restores None"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timeout_future_completes_before_timer() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let result = super::timeout(Duration::from_secs(10), async { 42 }).await;
                assert_eq!(result, Ok(42));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timeout_timer_fires_before_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Instant);
                let result =
                    super::timeout(Duration::from_millis(1), std::future::pending::<()>()).await;
                assert_eq!(result, Err(super::TimedOut));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timeout_is_not_terminated_initially() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let timeout = super::timeout(Duration::from_secs(10), std::future::pending::<()>());
                assert!(
                    !timeout.is_terminated(),
                    "should not be terminated before polling"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timeout_is_terminated_after_completion() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let mut timeout = pin!(super::timeout(Duration::from_secs(10), async { 1 }));
                let _ = (&mut timeout).await;
                assert!(
                    timeout.is_terminated(),
                    "should be terminated after resolving"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "`Timer::new` called outside of an executor")]
    fn test_timeout_panics_outside_executor() {
        drop(super::timeout(Duration::from_millis(1), async {}));
    }

    #[test_log::test]
    fn test_timed_out_display() {
        assert_eq!(super::TimedOut.to_string(), "operation timed out");
    }

    #[test_log::test]
    fn test_timed_out_error_trait() {
        let err: &dyn std::error::Error = &super::TimedOut;
        assert!(err.source().is_none());
    }

    #[test_log::test]
    fn test_sleep_convenience_function() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor
            .block_on(async {
                let result = super::sleep(Duration::from_millis(0)).await;
                assert!(result.is_ok(), "sleep should succeed");
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "`Timer::new` called outside of an executor")]
    fn test_sleep_panics_outside_executor() {
        drop(super::sleep(Duration::from_millis(1)));
    }

    #[test_log::test]
    fn test_timer_is_terminated_after_completion() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_millis(0)));
                assert!(
                    !timer.is_terminated(),
                    "timer should not be terminated before polling"
                );
                timer.as_mut().await.unwrap();
                assert!(
                    timer.is_terminated(),
                    "timer should be terminated after completion"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timer_drop_while_submitted_cancels() {
        let executor = make_executor();
        executor
            .block_on(async {
                let timer = Timer::new(Duration::from_millis(100));
                let mut boxed = Box::pin(timer);
                let (waker, _flag) = wake_flag();
                let mut cx = std::task::Context::from_waker(&waker);
                // First poll submits the timeout op.
                let _ = boxed.as_mut().poll(&mut cx);
                // Drop while submitted — PinnedDrop should cancel gracefully.
                drop(boxed);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timer_reset_before_poll() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_secs(100)));
                // Reset before first poll — just replaces the duration in-place.
                timer.as_mut().reset(Duration::from_millis(0));
                let result = timer.await;
                assert!(result.is_ok(), "timer should succeed after reset");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timer_reset_after_completion() {
        let executor = make_executor();
        // First timer and then the reset timer
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_millis(0)));
                timer.as_mut().await.unwrap();

                // Reset after completion — restarts the timer.
                timer.as_mut().reset(Duration::from_millis(0));
                let result = timer.await;
                assert!(result.is_ok(), "timer should succeed after reset");
            })
            .unwrap();
    }

    #[cfg(kernel_5_11)]
    #[test_log::test]
    fn test_timer_reset_while_submitted() {
        let executor = make_executor();
        // The original Timeout op + the TimeoutUpdate (TimeoutRemove opcode)
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor.expect_op(UringOperation::TimeoutRemove, cqe_with_result(0));
        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_secs(100)));

                // Drive one poll to submit the timeout, using the executor's waker
                // (via futures_util::poll! which captures the current task context).
                assert!(
                    futures_util::poll!(&mut timer).is_pending(),
                    "first poll should submit and return Pending"
                );

                // Reset while submitted — fires a TimeoutUpdate.
                timer.as_mut().reset(Duration::from_millis(0));

                // The original timeout fires with the new deadline.
                let result = timer.await;
                assert!(result.is_ok(), "timer should succeed after reset");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timer_reset_mock_instant_is_noop() {
        let executor = make_executor();
        // No expectations — reset must not touch the ring.
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Instant);
                let mut timer = pin!(Timer::new(Duration::from_secs(100)));
                timer.as_mut().reset(Duration::from_secs(200));
                let result = timer.await;
                assert!(result.is_ok(), "timer should resolve Ok in Instant mode");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_timer_reset_mock_never_is_noop() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _guard = mock_timers(TimerMockMode::Never);
                let mut timer = pin!(Timer::new(Duration::from_secs(1)));
                timer.as_mut().reset(Duration::from_secs(2));
                let (waker, _flag) = wake_flag();
                let mut cx = std::task::Context::from_waker(&waker);
                let poll = timer.as_mut().poll(&mut cx);
                assert!(poll.is_pending(), "timer should be Pending in Never mode");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_lazy_reset_extend_no_kernel_update() {
        let executor = make_executor();
        // Only one Timeout op expected — no TimeoutUpdate for the lazy reset.
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        // The resubmitted timeout after the lazy check fires.
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));

        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_millis(10)));

                // First poll submits the timeout.
                assert!(
                    futures_util::poll!(&mut timer).is_pending(),
                    "first poll should submit and return Pending"
                );

                // Lazy reset — extends the deadline further into the future.
                // No TimeoutUpdate SQE should be issued.
                timer.as_mut().reset(Duration::from_hours(1));

                // The original kernel timeout fires (at the old 10ms deadline).
                // poll() detects the lazy deadline is still in the future and
                // resubmits for the remaining time.
                let result = timer.await;
                assert!(
                    result.is_ok(),
                    "timer should succeed after lazy reset + resubmit"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_lazy_reset_error_propagates() {
        let executor = make_executor();
        // The kernel returns -ECANCELED instead of -ETIME (e.g., external cancel).
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ECANCELED));

        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_millis(10)));

                assert!(
                    futures_util::poll!(&mut timer).is_pending(),
                    "first poll should submit and return Pending"
                );

                // Lazy reset — extends the deadline.
                timer.as_mut().reset(Duration::from_hours(1));

                // The kernel returns an error (not -ETIME). The error should
                // propagate regardless of the lazy deadline.
                let result = timer.await;
                assert!(
                    result.is_err(),
                    "cancel error should propagate despite lazy deadline"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_lazy_reset_multiple_extends() {
        let executor = make_executor();
        // Original timeout + one resubmit after lazy check.
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));

        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_millis(10)));

                assert!(
                    futures_util::poll!(&mut timer).is_pending(),
                    "first poll should submit and return Pending"
                );

                // Multiple lazy resets — only the last desired_deadline matters.
                timer.as_mut().reset(Duration::from_secs(1));
                timer.as_mut().reset(Duration::from_secs(10));
                timer.as_mut().reset(Duration::from_hours(1));

                // The original kernel timeout fires. poll() checks the last
                // desired_deadline (1 hour from last reset) and resubmits.
                let result = timer.await;
                assert!(
                    result.is_ok(),
                    "timer should succeed after multiple lazy resets"
                );
            })
            .unwrap();
    }

    #[cfg(kernel_5_11)]
    #[test_log::test]
    fn test_reset_shorten_updates_kernel() {
        let executor = make_executor();
        // Shortening: original Timeout + TimeoutUpdate (TimeoutRemove opcode).
        executor.expect_op(UringOperation::Timeout, cqe_with_result(-libc::ETIME));
        executor.expect_op(UringOperation::TimeoutRemove, cqe_with_result(0));

        executor
            .block_on(async {
                let mut timer = pin!(Timer::new(Duration::from_hours(1)));

                assert!(
                    futures_util::poll!(&mut timer).is_pending(),
                    "first poll should submit and return Pending"
                );

                // Shortening the deadline — must issue a TimeoutUpdate to the kernel
                // because the lazy path cannot fire the kernel timeout earlier.
                timer.as_mut().reset(Duration::from_millis(0));

                let result = timer.await;
                assert!(
                    result.is_ok(),
                    "timer should succeed after shortening reset"
                );
            })
            .unwrap();
    }
}
