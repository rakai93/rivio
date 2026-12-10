//! Multi-shot `io_uring` operation wrapped as a Rust [`Stream`].
//!
//! Provides [`OpStream`] which bridges multishot operations (such as `accept_multishot` and
//! `recv_multishot`) with the async [`Stream`] trait. The operation is stored inline (no heap
//! allocation) and the ring's slab holds only a raw pointer plus a waker. If the stream is
//! dropped while the operation is still in-flight, the slab slot is transitioned to a cancelled
//! tombstone that absorbs residual CQEs.

use std::{
    pin::Pin,
    task::{Context, Poll, Waker},
};

use error_stack::{IntoReport, Report, ResultExt};
use futures_util::{Stream, stream::FusedStream};
use pin_project::{pin_project, pinned_drop};
use rivio_uring::OpKey;
use rivio_uring::op::{
    CheckedMultishotOp, CheckedMultishotOpWrapper, CheckedOpState, Op, StoresOp,
};

use crate::{Error, Result, budget, executor::Executor};

/// A [`Stream`] that enqueues and yields all results of a multishot operation.
///
/// # Drop behavior (cancel-on-drop)
///
/// Same as [`OpFuture`](crate::op_future::OpFuture): dropping while submitted safely
/// cancels the operation. Kernel-referenced data is extracted and kept alive in the
/// slab until the CQE confirms the operation is no longer active.
#[pin_project(PinnedDrop)]
#[derive(derive_more::Debug)]
#[must_use = "streams do nothing unless polled"]
pub struct OpStream<O: CheckedMultishotOp> {
    #[pin]
    op: CheckedMultishotOpWrapper<O>,
    #[debug(skip)]
    executor: Executor,
    /// Operation key assigned by the ring when the operation was enqueued.
    op_key: Option<OpKey>,
    detached: bool,
}

impl<O: CheckedMultishotOp> OpStream<O> {
    /// Creates a new stream.
    #[inline]
    pub fn new(executor: Executor, op: O) -> Self {
        Self {
            op: CheckedMultishotOpWrapper::new(op),
            executor,
            op_key: None,
            detached: false,
        }
    }

    /// Returns the executor used for this stream.
    #[inline]
    pub fn executor(&self) -> &Executor {
        &self.executor
    }

    /// Detaches the stream, allowing the underlying multishot operation to run to
    /// completion without cancellation. Remaining results will be discarded.
    ///
    /// See [`OpFuture::detach`](crate::op_future::OpFuture::detach) for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full.
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        if self.op.state() == CheckedOpState::New {
            let op_ptr: *mut dyn Op = unsafe {
                // SAFETY: self is Pin<Box<...>>, stable heap address.
                let raw: *mut CheckedMultishotOpWrapper<O> =
                    self.as_mut().project().op.get_unchecked_mut();
                raw as *mut dyn Op
            };
            let noop_waker = Waker::noop();
            // SAFETY: self is Pin<Box<...>> so the op has a stable address.
            match unsafe { self.executor.enqueue_op(op_ptr, noop_waker) } {
                Ok(index) => {
                    *self.as_mut().project().op_key = Some(index);
                }
                Err(err) => {
                    *self.as_mut().project().detached = true;
                    return Err(err);
                }
            }
        }

        if let Some(index) = self.op_key {
            let executor = self.executor.clone();
            *self.as_mut().project().detached = true;
            let erased: Pin<Box<dyn StoresOp>> = self;
            executor.detach_slot(index, erased);
        }
        Ok(())
    }

    /// Returns `true` if the stream has terminated (no more items will be yielded).
    #[inline]
    pub fn is_terminated(&self) -> bool {
        self.op.state() == CheckedOpState::ResultTaken
    }
}

impl<O: CheckedMultishotOp> Stream for OpStream<O> {
    type Item = Result<O::Ok>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        // Check if the operation is supported
        let op_code = this.op.as_ref().op_code();
        if let Some(mut probe) = this.executor.probe_mut()
            && !probe.opcode_supported(op_code)
        {
            return Poll::Ready(Some(Err(
                Error::OperationNotSupported(op_code).into_report()
            )));
        }

        if !budget::consume() {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        // Try to pop a result from the internal queue
        match this
            .op
            .as_mut()
            .pop_result()
            .change_context(crate::Error::IO)?
        {
            Some(result) => Poll::Ready(Some(Ok(result))),
            None if this.op.as_ref().state() == CheckedOpState::ResultTaken => Poll::Ready(None),
            None => {
                // Enqueue or update waker
                if this.op.as_ref().state() == CheckedOpState::New {
                    let op_ptr: *mut dyn Op = unsafe {
                        // SAFETY: Operation is pinned inline via pin_project. The pointer
                        // is valid until the CQE is processed or we cancel in PinnedDrop.
                        let raw: *mut CheckedMultishotOpWrapper<O> =
                            this.op.as_mut().get_unchecked_mut();
                        raw as *mut dyn Op
                    };
                    // SAFETY: Operation is pinned inline via pin_project.
                    match unsafe { this.executor.enqueue_op(op_ptr, cx.waker()) } {
                        Ok(index) => {
                            *this.op_key = Some(index);
                        }
                        Err(err) if executor_busy(&err) => {
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    }
                } else if let Some(index) = *this.op_key {
                    this.executor.set_waker(index, cx.waker());
                }
                Poll::Pending
            }
        }
    }
}

impl<O: CheckedMultishotOp> FusedStream for OpStream<O> {
    fn is_terminated(&self) -> bool {
        self.is_terminated()
    }
}

/// SAFETY: The inner `CheckedMultishotOpWrapper<O>` is pinned via `pin_project`.
/// `op_mut` projects to that field — the reference is valid for `self`'s lifetime.
unsafe impl<O: CheckedMultishotOp> StoresOp for OpStream<O> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().op
    }
}

#[pinned_drop]
impl<O: CheckedMultishotOp> PinnedDrop for OpStream<O> {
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

/// Returns `true` if `err` signals that the executor's submission queue is temporarily full.
#[inline]
fn executor_busy(err: &Report<Error>) -> bool {
    if let Some(err) = err.downcast_ref::<std::io::Error>()
        && err.kind() == std::io::ErrorKind::ResourceBusy
    {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use error_stack::Report;
    use futures_util::StreamExt;

    use crate::utils::tests::{TrackedOp, Tracker, make_executor};

    use super::*;

    #[test_log::test]
    fn test_is_not_terminated_initially() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let stream = OpStream::new(
                    ex,
                    TrackedOp {
                        tracker: Rc::default(),
                    },
                );
                assert!(
                    !stream.is_terminated(),
                    "stream should not be terminated initially"
                );
                crate::Result::Ok(())
            })
            .unwrap()
            .unwrap();
    }

    #[test_log::test]
    fn test_drop_before_submission_is_safe() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                // Creating and immediately dropping without polling should not panic.
                let _stream = OpStream::new(
                    ex,
                    TrackedOp {
                        tracker: Rc::default(),
                    },
                );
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
                let stream = OpStream::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                // Pin on the heap so we can manually poll, then drop while submitted.
                let mut boxed = Box::pin(stream);
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                // First poll submits the op.
                let _ = boxed.as_mut().poll_next(&mut cx);
                assert!(tracker.prepared.get(), "op should have been prepared");
                // Drop while submitted — should NOT panic (cancel-on-drop).
                drop(boxed);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_detach_while_new() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let stream = OpStream::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                Box::pin(stream).detach().expect("detach should succeed");
                assert!(tracker.prepared.get(), "op should have been prepared");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_executor_busy_returns_true_for_resource_busy() {
        let err = Report::new(std::io::Error::from_raw_os_error(libc::EBUSY))
            .change_context(crate::Error::IO);
        assert!(executor_busy(&err), "should detect ResourceBusy io::Error");
    }

    #[test_log::test]
    fn test_executor_busy_returns_false_for_other_errors() {
        let err = Report::new(std::io::Error::from_raw_os_error(libc::EINVAL))
            .change_context(crate::Error::IO);
        assert!(!executor_busy(&err), "should not detect non-busy errors");
    }

    #[test_log::test]
    fn test_poll_yields_item_then_terminates() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let stream = OpStream::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                let mut pinned = std::pin::pin!(stream);
                // First poll: submits op, mock executor completes it synchronously
                // with Cqe::ZEROED (no MORE flag) → one item queued, state → Completed
                let item = pinned.next().await;
                assert!(item.is_some(), "stream should yield one item");
                assert!(
                    item.unwrap().is_ok(),
                    "item should be Ok from successful CQE"
                );
                assert!(tracker.completed.get(), "op should have been completed");
                // Second poll: queue empty + state Completed → ResultTaken → None
                let none = pinned.next().await;
                assert!(none.is_none(), "stream should terminate after single CQE");
                assert!(
                    pinned.is_terminated(),
                    "FusedStream should report terminated after None"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_detach_after_submission() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let tracker = Rc::new(Tracker::default());
                let stream = OpStream::new(
                    ex,
                    TrackedOp {
                        tracker: tracker.clone(),
                    },
                );
                let mut boxed = Box::pin(stream);
                // Poll once to submit the op
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let _ = boxed.as_mut().poll_next(&mut cx);
                assert!(tracker.prepared.get(), "op should have been submitted");
                // Detach after submission — transfers ownership to slab
                boxed
                    .detach()
                    .expect("detach from Submitted state should succeed");
            })
            .unwrap();
    }
}
