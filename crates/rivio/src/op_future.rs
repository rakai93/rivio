//! Single-shot `io_uring` operation wrapped as a Rust [`Future`].
//!
//! Provides [`OpFuture`] which bridges the `rivio-uring` operation lifecycle with `async`/`await`.
//! The operation is stored inline (no heap allocation) and the ring's slab holds only a raw
//! pointer plus a waker. If the future is dropped while the operation is still in-flight, the
//! slab slot is transitioned to a cancelled tombstone that absorbs residual CQEs.

use std::{
    future::Future,
    pin::Pin,
    ptr, slice,
    task::{Context, Poll, Waker},
};

use error_stack::{IntoReport, Report};
use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use rivio_uring::OpKey;
use rivio_uring::op::{
    CheckedOp, CheckedOpState, CheckedOpWrapper, Op, OpError, OpResult, StoresOp,
};

use crate::{Error, Result, budget, executor::Executor};

/// A [`Future`] that enqueues and awaits a single operation, preserving
/// recoverable resources (e.g. buffers) on error.
///
/// This is the core implementation. [`OpFuture`] wraps this type and discards
/// the recoverable on error for a simpler `Result<O::Ok>` interface.
/// Use [`OpFuture::recoverable`] to obtain this type when buffer recovery is needed.
#[pin_project(PinnedDrop)]
#[derive(derive_more::Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableOpFuture<O: CheckedOp> {
    #[pin]
    op: CheckedOpWrapper<O>,
    #[debug(skip)]
    executor: Executor,
    /// Operation key assigned by the ring when the operation was enqueued.
    /// Used for waker updates and cancellation.
    op_key: Option<OpKey>,
    detached: bool,
}

impl<O: CheckedOp> RecoverableOpFuture<O> {
    /// Returns the executor used for this future.
    #[inline]
    pub fn executor(&self) -> &Executor {
        &self.executor
    }

    /// Returns the state of the underlying operation.
    #[inline]
    pub fn state(&self) -> CheckedOpState {
        self.op.state()
    }

    /// Returns `true` if the underlying operation has completed and its result has been taken.
    #[inline]
    pub fn is_terminated(&self) -> bool {
        self.op.state() == CheckedOpState::ResultTaken
    }

    /// Collects the raw operation pointer for linked submission.
    ///
    /// Used by wrapper types that implement [`Chainable`](crate::op_chain::Chainable)
    /// but store a `RecoverableOpFuture` internally.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    /// The caller must not dereference it after `self` is dropped or moved.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut crate::op_chain::OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        // The pointer is valid as long as self is pinned.
        let op_ptr: *mut dyn Op = unsafe {
            let raw: *mut CheckedOpWrapper<O> = self.project().op.get_unchecked_mut();
            raw as *mut dyn Op
        };
        out.push(op_ptr);
    }

    /// Stores an operation key assigned by linked submission.
    ///
    /// Used by wrapper types that implement [`Chainable`](crate::op_chain::Chainable)
    /// but store a `RecoverableOpFuture` internally.
    ///
    /// # Panics
    ///
    /// Panics if `keys` does not contain enough elements.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project()
            .op_key
            .replace(*keys.next().expect("not enough op keys"));
    }
}

// SAFETY: Projects through `#[pin] op: CheckedOpWrapper<O>` — the same inline
// pinned operation that `OpFuture<O>` exposes. Valid for `self`'s pinned lifetime.
unsafe impl<O: CheckedOp> StoresOp for RecoverableOpFuture<O> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().op
    }
}

impl<O: CheckedOp> crate::op_chain::ChainableOps for RecoverableOpFuture<O> {
    type Ok = O::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(
        self: Pin<&mut Self>,
        out: &mut crate::op_chain::OpPtrs,
    ) {
        // SAFETY: Delegates to the inherent method which upholds the same contract.
        unsafe { RecoverableOpFuture::collect_op_ptrs(self, out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        RecoverableOpFuture::store_op_keys(self, keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        RecoverableOpFuture::executor(self)
    }
}

impl<O: CheckedOp> Future for RecoverableOpFuture<O> {
    type Output = OpResult<O::Ok, O::Recoverable, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        // Handle completed operation (check before probe — union overwrites op)
        if this.op.as_ref().state() == CheckedOpState::Completed {
            if !budget::consume() {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            return Poll::Ready(
                this.op
                    .as_mut()
                    .take_result()
                    .map_err(|e| e.map_err(|r| r.change_context(crate::Error::IO))),
            );
        }

        // Check if the operation is supported (only valid before completion)
        let op_code = this.op.as_ref().op_code();
        if let Some(mut probe) = this.executor.probe_mut()
            && !probe.opcode_supported(op_code)
        {
            tracing::debug!(?op_code, "Operation not supported");
            let recoverable = this.op.as_mut().recover();
            return Poll::Ready(Err(OpError::new(
                Error::OperationNotSupported(op_code).into_report(),
                recoverable,
            )));
        }

        // Enqueue or update waker for in-progress operation
        if this.op.as_ref().state() == CheckedOpState::New {
            // First poll: enqueue the operation
            let op_ptr: *mut dyn Op = unsafe {
                // SAFETY: We have a Pin<&mut CheckedOpWrapper<O>> from pin_project.
                // CheckedOpWrapper<O> implements Op. The pointer is valid as long as
                // self is pinned (guaranteed by pin_project's PinnedDrop).
                let raw: *mut CheckedOpWrapper<O> = this.op.as_mut().get_unchecked_mut();
                raw as *mut dyn Op
            };
            // SAFETY: The operation is pinned inline in this future. It remains valid
            // until either the CQE is processed (completing the op) or we cancel the
            // slot in our PinnedDrop. pin_project guarantees no move.
            match unsafe { this.executor.enqueue_op(op_ptr, cx.waker()) } {
                Ok(index) => {
                    *this.op_key = Some(index);
                }
                Err(err) if executor_busy(&err) => {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Err(err) => {
                    let recoverable = this.op.as_mut().recover();
                    return Poll::Ready(Err(OpError::new(err, recoverable)));
                }
            }
        } else {
            // Re-poll while submitted: update the waker in the ring slab
            if let Some(index) = *this.op_key {
                this.executor.set_waker(index, cx.waker());
            }
        }

        Poll::Pending
    }
}

impl<O: CheckedOp> FusedFuture for RecoverableOpFuture<O> {
    fn is_terminated(&self) -> bool {
        self.is_terminated()
    }
}

#[pinned_drop]
impl<O: CheckedOp> PinnedDrop for RecoverableOpFuture<O> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if *this.detached {
            return;
        }
        if this.op.as_ref().state() == CheckedOpState::Submitted
            && let Some(index) = *this.op_key
        {
            let residual = this.op.take_kernel_residual();
            this.executor.cancel_slot(index, residual);
        }
    }
}

/// A [`Future`] that enqueues and awaits a single operation.
///
/// On error, any owned resources (such as buffers) are discarded. Use
/// [`.recoverable()`](Self::recoverable) to get a [`RecoverableOpFuture`] that
/// preserves buffers on failure.
///
/// # Drop behavior (cancel-on-drop)
///
/// If this future is dropped while the operation is in-flight, the slab slot is
/// transitioned to [`Cancelled`](rivio_uring::OpSlot::Cancelled) and an
/// `AsyncCancel` is submitted to the kernel. Any kernel-referenced data (buffers,
/// address output slots) is extracted via [`take_kernel_residual`](rivio_uring::op::Op::take_kernel_residual)
/// and stored in the slab until the CQE arrives — preventing use-after-free.
///
/// This makes `OpFuture` safe to use in `select!`, timeouts, and task cancellation
/// without special handling.
#[pin_project]
#[derive(derive_more::Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct OpFuture<O: CheckedOp> {
    #[pin]
    inner: RecoverableOpFuture<O>,
}

impl<O: CheckedOp> OpFuture<O> {
    /// Creates a new future.
    #[inline]
    pub fn new(executor: Executor, op: O) -> Self {
        Self {
            inner: RecoverableOpFuture {
                op: CheckedOpWrapper::new(op),
                executor,
                op_key: None,
                detached: false,
            },
        }
    }

    /// Returns the executor used for this future.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.inner.executor()
    }

    /// Returns the state of the inner operation.
    #[inline]
    pub fn state(&self) -> CheckedOpState {
        self.inner.state()
    }

    /// Returns `true` if the underlying operation has completed and its result has been taken.
    #[inline]
    pub fn is_terminated(&self) -> bool {
        self.inner.is_terminated()
    }

    /// Detaches the future, allowing the underlying operation to run to completion
    /// without cancellation. The operation result will be discarded.
    ///
    /// The future must be boxed (`Pin<Box<Self>>`) because the slab needs to own the
    /// operation and its buffers until the CQE arrives. The entire future is stored in
    /// the ring's slab as a `Pin<Box<dyn StoresOp>>`.
    ///
    /// If the operation was never polled (state is `New`), it is submitted to the
    /// ring before detaching so the side effect is guaranteed to execute.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full ([`std::io::ErrorKind::ResourceBusy`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::fs;
    ///
    /// #[rivio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let tmp = tempfile::NamedTempFile::new()?;
    ///     let file = fs::File::open(tmp.path()).await?;
    ///     // Fire-and-forget: close completes in the background.
    ///     let _ = Box::pin(file.close()).detach();
    ///     Ok(())
    /// }
    /// ```
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        if self.inner.op.state() == CheckedOpState::New {
            // Operation was never polled — submit it now so the side effect executes.
            let inner = self.as_mut().project().inner.project();
            let op_ptr: *mut dyn Op = unsafe {
                // SAFETY: self is Pin<Box<...>>, stable heap address. We obtain a raw
                // pointer to the pinned CheckedOpWrapper via pin_project projection.
                ptr::from_mut::<dyn Op>(inner.op.get_unchecked_mut())
            };
            let noop_waker = Waker::noop();
            // SAFETY: self is Pin<Box<...>> so the op has a stable address.
            match unsafe { self.inner.executor.enqueue_op(op_ptr, noop_waker) } {
                Ok(index) => {
                    *self.as_mut().project().inner.project().op_key = Some(index);
                }
                Err(err) => {
                    *self.as_mut().project().inner.project().detached = true;
                    return Err(err);
                }
            }
        }

        if let Some(index) = self.inner.op_key {
            let executor = self.inner.executor.clone();
            *self.as_mut().project().inner.project().detached = true;
            // Unsize coercion: Pin<Box<OpFuture<O>>> → Pin<Box<dyn StoresOp>>
            let erased: Pin<Box<dyn StoresOp>> = self;
            executor.detach_slot(index, erased);
        }
        Ok(())
    }

    /// Prepares the inner operation for detachment by a wrapper type.
    ///
    /// Enqueues the operation if it has not been submitted yet, marks the
    /// `detached` flag, and returns the slab index + executor that the caller
    /// needs to call [`Executor::detach_slot`].
    ///
    /// Returns `Ok(None)` if the operation was never submitted (and enqueue
    /// was not attempted or failed silently).
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full and the operation
    /// cannot be enqueued.
    ///
    /// # Safety
    ///
    /// The caller must hold `self` inside a `Pin<Box<_>>` with a stable heap
    /// address. The raw pointer obtained from the inner op must remain valid
    /// until the slab processes the CQE (guaranteed by the Pin<Box<dyn StoresOp>>
    /// that the caller stores via `detach_slot`).
    pub(crate) unsafe fn prepare_detach(self: Pin<&mut Self>) -> Result<Option<(OpKey, Executor)>> {
        let mut inner = self.project().inner;

        if inner.as_ref().op.state() == CheckedOpState::New {
            let projected = inner.as_mut().project();
            // SAFETY: Caller guarantees heap-stable address for the op.
            let op_ptr: *mut dyn Op =
                unsafe { ptr::from_mut::<dyn Op>(projected.op.get_unchecked_mut()) };
            let noop_waker = Waker::noop();
            // SAFETY: Caller guarantees pinned heap allocation.
            match unsafe { projected.executor.enqueue_op(op_ptr, noop_waker) } {
                Ok(index) => *projected.op_key = Some(index),
                Err(err) => {
                    *projected.detached = true;
                    return Err(err);
                }
            }
        }

        let projected = inner.project();
        if let Some(index) = *projected.op_key {
            let executor = projected.executor.clone();
            *projected.detached = true;
            Ok(Some((index, executor)))
        } else {
            Ok(None)
        }
    }

    /// Converts this future into one that preserves recoverable resources on error.
    #[inline]
    pub fn recoverable(self) -> RecoverableOpFuture<O> {
        self.inner
    }
}

impl<O: CheckedOp> Future for OpFuture<O> {
    type Output = Result<O::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project()
            .inner
            .poll(cx)
            .map(|r| r.map_err(OpError::into_error))
    }
}

impl<O: CheckedOp> FusedFuture for OpFuture<O> {
    fn is_terminated(&self) -> bool {
        self.inner.is_terminated()
    }
}

/// SAFETY: The inner `CheckedOpWrapper<O>` is pinned via `pin_project` inside
/// `RecoverableOpFuture`. `OpFuture` also uses `pin_project` to pin `inner`.
/// `op_mut` projects through both to the pinned op field.
unsafe impl<O: CheckedOp> StoresOp for OpFuture<O> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().inner.project().op
    }
}

/// Returns `true` if `err` signals that the executor's submission queue is temporarily full
/// (`EBUSY`), meaning the caller should yield and retry rather than propagate the error.
#[inline]
fn executor_busy(err: &Report<Error>) -> bool {
    if let Some(err) = err.downcast_ref::<std::io::Error>()
        && err.kind() == std::io::ErrorKind::ResourceBusy
    {
        return true;
    }
    false
}

impl<O: CheckedOp> crate::op_chain::ChainableOps for OpFuture<O> {
    type Ok = O::Ok;

    unsafe fn collect_op_ptrs_and_mark_submitted(
        self: Pin<&mut Self>,
        out: &mut crate::op_chain::OpPtrs,
    ) {
        let op_ptr: *mut dyn Op = unsafe {
            // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
            // The pointer is valid as long as self is pinned.
            let raw: *mut CheckedOpWrapper<O> =
                self.project().inner.project().op.get_unchecked_mut();
            raw as *mut dyn Op
        };
        out.push(op_ptr);
    }

    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project()
            .inner
            .project()
            .op_key
            .replace(*keys.next().expect("not enough op keys"));
    }

    fn executor(&self) -> &Executor {
        self.inner.executor()
    }
}

/// A future that runs a nop operation.
/// Mostly useful for testing.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct NopFuture<T> {
    #[pin]
    f: OpFuture<rivio_uring::op::Nop>,
    result: Option<T>,
}

impl<T> NopFuture<T> {
    /// Creates a new nop future that resolves to the given value.
    #[inline]
    pub fn new(executor: Executor, result: T) -> Self {
        Self {
            f: OpFuture::new(executor, rivio_uring::op::Nop),
            result: Some(result),
        }
    }

    /// Detaches the underlying operation. See [`OpFuture::detach`].
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full.
    #[inline]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()>
    where
        T: 'static,
    {
        // SAFETY: self is Pin<Box<...>> — heap-stable address.
        let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
        if let Some((index, executor)) = detach_info {
            let erased: Pin<Box<dyn StoresOp>> = self;
            executor.detach_slot(index, erased);
        }
        Ok(())
    }
}

/// SAFETY: Projects through the `#[pin]` field `f: OpFuture<Nop>` which implements
/// `StoresOp`. The reference is valid for `self`'s lifetime.
unsafe impl<T: 'static> StoresOp for NopFuture<T> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl<T> Future for NopFuture<T> {
    type Output = Result<T>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        this.f
            .poll(cx)
            .map_ok(|()| this.result.take().expect("future polled after completion"))
    }
}

impl<T> FusedFuture for NopFuture<T> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<T> crate::op_chain::ChainableOps for NopFuture<T> {
    type Ok = T;

    unsafe fn collect_op_ptrs_and_mark_submitted(
        self: Pin<&mut Self>,
        out: &mut crate::op_chain::OpPtrs,
    ) {
        // SAFETY: pin_project gives us Pin<&mut OpFuture<Nop>>
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use futures_util::future::FusedFuture;
    use rivio_uring::op::Nop;
    use rivio_uring::probe::UringOperation;

    use crate::{
        Error,
        executor::Executor,
        utils::tests::{TrackedOp, Tracker, cqe_with_result, make_executor},
    };

    use super::{NopFuture, OpFuture, executor_busy};

    #[test_log::test]
    fn test_nop_future_completes() {
        let executor = make_executor();
        let result = executor
            .block_on(async {
                NopFuture::new(Executor::current().unwrap(), 42u32)
                    .await
                    .expect("NopFuture should complete successfully")
            })
            .unwrap();
        assert_eq!(result, 42);
    }

    #[test_log::test]
    fn test_op_future_completes_via_block_on() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                OpFuture::new(ex, Nop)
                    .await
                    .expect("OpFuture<Nop> should complete successfully");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_op_future_is_terminated_after_completion() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let mut fut = std::pin::pin!(OpFuture::new(ex, Nop));
                assert!(
                    !fut.is_terminated(),
                    "future should not be terminated before polling"
                );
                fut.as_mut().await.unwrap();
                assert!(
                    fut.is_terminated(),
                    "future should be terminated after completion"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_executor_busy_detection() {
        let err = error_stack::Report::new(std::io::Error::from(std::io::ErrorKind::ResourceBusy))
            .change_context(Error::IO);
        assert!(
            executor_busy(&err),
            "ResourceBusy error should be detected as executor busy"
        );

        let err = error_stack::Report::new(std::io::Error::from(std::io::ErrorKind::NotFound))
            .change_context(Error::IO);
        assert!(
            !executor_busy(&err),
            "NotFound error should not be detected as executor busy"
        );
    }

    #[test_log::test]
    fn test_drop_before_submission_is_safe() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                // Creating and immediately dropping without polling should not panic.
                let _fut = OpFuture::new(ex, Nop);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_drop_while_submitted_cancels_gracefully() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let fut = OpFuture::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                // Pin on the heap so we can manually poll, then drop while submitted.
                let mut boxed = Box::pin(fut);
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                // First poll submits the op.
                let _ = boxed.as_mut().poll(&mut cx);
                assert!(tracker.prepared.get(), "op should have been prepared");
                // Drop while submitted — should NOT panic (cancel-on-drop).
                drop(boxed);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_detach_while_new_submits_op() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let fut = OpFuture::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                Box::pin(fut).detach().expect("detach should succeed");
                assert!(tracker.prepared.get(), "op should have been prepared");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_detach_while_submitted() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let fut = OpFuture::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                let mut boxed = Box::pin(fut);
                // Poll once to submit the op.
                let waker = std::task::Waker::noop();
                let _ = boxed
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(waker));
                assert!(tracker.prepared.get(), "op should have been prepared");
                // Detach transfers ownership to slab — should not panic.
                boxed.detach().expect("detach should succeed");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_op_future_is_not_terminated_before_completion() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let fut = OpFuture::new(ex, Nop);
                assert!(
                    !fut.is_terminated(),
                    "future should not be terminated before polling"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_nop_future_is_terminated_after_completion() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let mut fut = std::pin::pin!(NopFuture::new(ex, 99u32));
                assert!(
                    !fut.is_terminated(),
                    "NopFuture should not be terminated before polling"
                );
                let result = fut.as_mut().await.unwrap();
                assert_eq!(result, 99, "NopFuture should resolve to the provided value");
                assert!(
                    fut.is_terminated(),
                    "NopFuture should be terminated after completion"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_multiple_nop_futures_in_block_on() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let r1 = NopFuture::new(ex.clone(), 1u32).await.unwrap();
                let r2 = NopFuture::new(ex.clone(), 2u32).await.unwrap();
                let r3 = NopFuture::new(ex, 3u32).await.unwrap();
                assert_eq!(
                    (r1, r2, r3),
                    (1, 2, 3),
                    "sequential NopFutures should resolve in order"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_op_future_error_cqe_propagated() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::EIO));
        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                OpFuture::new(ex, Nop).await
            })
            .unwrap();
        assert!(result.is_err(), "error CQE should propagate as Err");
    }

    #[test_log::test]
    fn test_nop_future_detach() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let nop = NopFuture::new(ex, 123u32);
                Box::pin(nop)
                    .detach()
                    .expect("NopFuture::detach should succeed");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_op_future_state() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let fut = OpFuture::new(ex, Nop);
                assert_eq!(
                    fut.state(),
                    rivio_uring::op::CheckedOpState::New,
                    "OpFuture should start in New state"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_recoverable_future_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let fut = OpFuture::new(ex, Nop).recoverable();
                let mut pinned = std::pin::pin!(fut);
                assert!(
                    !pinned.is_terminated(),
                    "RecoverableOpFuture should not be terminated initially"
                );
                let result = pinned.as_mut().await;
                assert!(result.is_ok(), "Nop should complete successfully");
                assert!(
                    pinned.is_terminated(),
                    "RecoverableOpFuture should be terminated after completion"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_recoverable_future_preserves_on_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::EIO));
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let fut = OpFuture::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                )
                .recoverable();
                let result = std::pin::pin!(fut).await;
                assert!(result.is_err(), "error CQE should propagate as Err");
                // The recoverable (unit type for TrackedOp) is preserved in the error
                result.unwrap_err().into_recoverable();
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_op_future_state_transitions() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let mut fut = std::pin::pin!(OpFuture::new(ex, Nop));
                assert_eq!(fut.state(), rivio_uring::op::CheckedOpState::New);
                // Poll to completion — mock executor submits and completes synchronously
                fut.as_mut().await.unwrap();
                assert_eq!(fut.state(), rivio_uring::op::CheckedOpState::ResultTaken);
                assert!(fut.is_terminated());
            })
            .unwrap();
    }
}
