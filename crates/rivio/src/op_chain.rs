//! Linked `io_uring` operation chains wrapped as a single Rust [`Future`].
//!
//! Provides [`OpChain`] which combines two or more futures backed by `io_uring` operations
//! into a single future that submits them as a linked chain. The kernel executes
//! linked operations sequentially without additional roundtrips.
//!
//! Use the [`.chain()`](ChainableOps::chain) method on any [`Chainable`] future:
//!
//! ```
//! # use std::io::Write;
//! use rivio::{prelude::*, fs::File, io::AsyncRead};
//!
//! # fn f() -> Result<(), Box<dyn std::error::Error>> {
//! # let mut file = tempfile::NamedTempFile::new()?;
//! # file.write_all(b"hello")?;
//! # let path = file.path();
//! let executor = Executor::new()?;
//! let ((), buf) = executor.block_on(async {
//!     let file = File::open(path).await?;
//!     file.fsync(Default::default(), ..)
//!         .chain(file.read(0, using_buf_mut(Cursor::new(vec![0u8; 64]))))
//!         .await
//! })??;
//! assert_eq!(buf.as_ref(), b"hello");
//! # Ok(())
//! # }
//! # f().expect("failed to run example");
//! ```
//!
//! Chains nest naturally via repeated `.chain()` calls:
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::op_future::NopFuture;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! let ((r1, r2), r3) = executor.block_on(async {
//!     let ex = Executor::current().unwrap();
//!     NopFuture::new(ex.clone(), 1)
//!         .chain(NopFuture::new(ex.clone(), 2))
//!         .chain(NopFuture::new(ex, 3))
//!         .await
//! })??;
//! assert_eq!((r1, r2, r3), (1, 2, 3));
//! # Ok(())
//! # }
//! ```
//!
//! Use [`.timeout()`](ChainableOps::timeout) to cancel an operation if it
//! doesn't complete within a deadline:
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

use std::{
    future::Future,
    pin::Pin,
    slice,
    task::{Context, Poll},
    time::Duration,
};

use pin_project::pin_project;
use rivio_uring::OpKey;
use rivio_uring::op::Op;
use smallvec::SmallVec;

use crate::{Result, executor::Executor, op_timeout::OpTimeout};

/// A collected set of raw operation pointers for linked submission.
///
/// Used by [`ChainableOps::collect_op_ptrs_and_mark_submitted`] to gather all operations
/// in a chain before submitting them as a linked batch.
#[derive(Default)]
pub struct OpPtrs(pub(crate) SmallVec<[*mut dyn Op; 3]>);

impl OpPtrs {
    /// Creates a new empty collection.
    #[inline]
    pub fn new() -> Self {
        Self(SmallVec::new())
    }

    /// Adds an operation pointer to the collection.
    ///
    /// Storing the pointer is safe — the safety obligation is on the consumer
    /// ([`crate::uring::Uring::enqueue_linked`]) which requires all pointers to remain valid
    /// and pinned until their CQEs are processed.
    #[inline]
    pub fn push(&mut self, op: *mut dyn Op) {
        self.0.push(op);
    }

    /// Returns the collected pointers as a slice.
    #[inline]
    pub fn as_slice(&self) -> &[*mut dyn Op] {
        &self.0
    }
}

/// Trait for types that store an inline `io_uring` operation and can expose it
/// for linked submission.
///
/// This is the implementor-facing trait. Types that wrap a single operation
/// (like [`OpFuture`](crate::op_future::OpFuture)) implement this directly.
/// Compound types (like `TlsRecvFuture`) implement it by delegating to an
/// inner `ChainableOps` implementor.
///
/// The [`.chain()`](ChainableOps::chain) and [`.timeout()`](ChainableOps::timeout)
/// combinators are provided methods available when `Self: Chainable`.
pub trait ChainableOps {
    /// The success type produced by this operation.
    type Ok;

    /// Collects raw pointers to the inline operations for linked submission
    /// and immediately marks the operation as submitted, if applicable.
    ///
    /// # Safety
    ///
    /// The returned pointers are only valid while `self` is pinned.
    /// The caller must not dereference them after `self` is dropped or moved.
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs);

    /// Stores operation keys assigned by `enqueue_linked` back into each future.
    ///
    /// Called after linked submission to record the key each future needs for
    /// waker updates and cancellation.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if `keys` does not contain enough elements for
    /// the number of operations in this chain link.
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>);

    /// Returns the executor this future is bound to.
    fn executor(&self) -> &Executor;

    /// Chains this future with another, creating a linked operation chain.
    ///
    /// The resulting future submits all operations as a single linked batch
    /// and drives them to completion sequentially.
    ///
    /// Chains nest naturally via repeated `.chain()` calls, producing
    /// left-associated tuple results: `((R1, R2), R3)`.
    ///
    /// If any operation fails, subsequent operations are cancelled by the
    /// kernel and the error is returned immediately.
    fn chain<F: Chainable>(self, other: F) -> OpChain<Self, F>
    where
        Self: Chainable,
    {
        OpChain {
            left: self,
            right: other,
            left_result: None,
            submitted: false,
        }
    }

    /// Attaches a kernel-level timeout to this operation.
    ///
    /// If the operation does not complete within `duration`, it is cancelled
    /// and the future resolves with [`std::io::ErrorKind::TimedOut`].
    ///
    /// The timeout is enforced entirely within the kernel with zero userspace
    /// overhead.
    ///
    /// Note: `OpTimeout` does not implement `Chainable` — a timeout is a
    /// terminal combinator and cannot be chained further.
    fn timeout(self, duration: Duration) -> OpTimeout<Self>
    where
        Self: Chainable,
    {
        OpTimeout::new(self, duration)
    }
}

/// Marker trait for futures backed by chainable `io_uring` operations.
///
/// This trait is blanket-implemented for all types that implement
/// [`ChainableOps`] and `Future<Output = Result<Self::Ok>>`. Use it as a
/// bound in generic code; the combinators ([`.chain()`](ChainableOps::chain),
/// [`.timeout()`](ChainableOps::timeout)) are on [`ChainableOps`].
pub trait Chainable: ChainableOps + Future<Output = Result<Self::Ok>> + Sized {}

impl<T> Chainable for T where T: ChainableOps + Future<Output = Result<T::Ok>> + Sized {}

/// Two futures chained for linked sequential execution.
///
/// Created by calling [`.chain()`](ChainableOps::chain) on a [`Chainable`] future.
/// All operations in the chain are submitted to the kernel as a single linked
/// batch on the first poll. The left future is driven to completion first,
/// then the right.
///
/// If the left future fails, the right is not awaited and the error is
/// returned immediately.
///
/// Chains nest via repeated `.chain()` calls, producing left-associated
/// tuple results: `((R1, R2), R3)`.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct OpChain<L, R>
where
    L: Chainable,
    R: Chainable,
{
    #[pin]
    left: L,
    #[pin]
    right: R,
    left_result: Option<L::Ok>,
    submitted: bool,
}

impl<L: Chainable, R: Chainable> ChainableOps for OpChain<L, R> {
    type Ok = (L::Ok, R::Ok);

    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        let this = self.project();
        *this.submitted = true;
        // SAFETY: Caller guarantees self remains pinned.
        unsafe {
            this.left.collect_op_ptrs_and_mark_submitted(out);
            this.right.collect_op_ptrs_and_mark_submitted(out);
        }
    }

    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        let this = self.project();
        this.left.store_op_keys(keys);
        this.right.store_op_keys(keys);
    }

    fn executor(&self) -> &Executor {
        self.left.executor()
    }

    /// Timeouts cannot be applied to operation chains.
    ///
    /// A linked timeout only guards the immediately preceding operation in the
    /// kernel submission queue. Applying it to a multi-operation chain would
    /// only timeout the last operation, not the entire chain.
    ///
    /// # Panics
    ///
    /// Always panics. Apply `.timeout()` to individual operations instead.
    fn timeout(self, _duration: Duration) -> OpTimeout<Self>
    where
        Self: Chainable,
    {
        panic!(
            "`.timeout()` cannot be applied to an operation chain — \
             it would only guard the last operation, not the entire chain. \
             Apply `.timeout()` to individual operations instead."
        );
    }
}

impl<L: Chainable, R: Chainable> Future for OpChain<L, R> {
    type Output = Result<(L::Ok, R::Ok)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        // On first poll, submit all operations as a linked batch.
        if !*this.submitted {
            *this.submitted = true;
            let mut ptrs = OpPtrs::new();
            // SAFETY: self is pinned via pin_project. The pointers remain valid
            // as long as the OpChain is alive (which it is — we're inside poll).
            unsafe {
                this.left
                    .as_mut()
                    .collect_op_ptrs_and_mark_submitted(&mut ptrs);
                this.right
                    .as_mut()
                    .collect_op_ptrs_and_mark_submitted(&mut ptrs);
            }
            // Only submit as a linked batch when operations are available.
            // Mock futures produce no op pointers and are driven by polling alone.
            if !ptrs.as_slice().is_empty() {
                let executor = this.left.as_ref().get_ref().executor();
                // SAFETY: All pointers come from pinned inline ops in the chain.
                let indices = unsafe { executor.enqueue_linked(ptrs.as_slice(), cx.waker())? };
                // Distribute op keys back to each future
                let mut iter = indices.iter();
                this.left.as_mut().store_op_keys(&mut iter);
                this.right.as_mut().store_op_keys(&mut iter);
            }
        }

        // Drive left to completion first.
        if this.left_result.is_none() {
            match this.left.poll(cx) {
                Poll::Ready(Ok(result)) => {
                    *this.left_result = Some(result);
                }
                Poll::Ready(Err(err)) => {
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => return Poll::Pending,
            }
        }

        // Then drive right.
        match this.right.poll(cx) {
            Poll::Ready(Ok(right_result)) => {
                let left_result = this.left_result.take().expect("left_result was set above");
                Poll::Ready(Ok((left_result, right_result)))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use rivio_uring::probe::UringOperation;

    use super::*;
    use crate::{
        op_future::NopFuture,
        utils::tests::{cqe_with_result, make_executor},
    };

    #[test_log::test]
    fn test_chain_two_futures() {
        let executor = make_executor();
        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex.clone(), ())
                    .chain(NopFuture::new(ex, ()))
                    .await
            })
            .unwrap();
        assert!(
            result.is_ok(),
            "chained nop futures should complete successfully"
        );
    }

    #[test_log::test]
    fn test_chain_three_futures_left_associated() {
        let executor = make_executor();
        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex.clone(), 1u32)
                    .chain(NopFuture::new(ex.clone(), 2u32))
                    .chain(NopFuture::new(ex, 3u32))
                    .await
            })
            .unwrap();
        assert!(
            result.is_ok(),
            "three-future chain should complete successfully"
        );
        let ((r1, r2), r3) = result.unwrap();
        assert_eq!(
            (r1, r2, r3),
            (1, 2, 3),
            "results should equal their input values in order"
        );
    }

    #[test_log::test]
    fn test_chain_error_in_first_propagates() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::EIO));
        executor.expect_op(UringOperation::Nop, cqe_with_result(0));

        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex.clone(), ())
                    .chain(NopFuture::new(ex, ()))
                    .await
            })
            .unwrap();
        assert!(result.is_err(), "chain should fail when first op errors");
    }

    #[test_log::test]
    fn test_chain_error_in_second_propagates() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Nop, cqe_with_result(0));
        executor.expect_op(UringOperation::Nop, cqe_with_result(-libc::EIO));

        let result = executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                NopFuture::new(ex.clone(), ())
                    .chain(NopFuture::new(ex, ()))
                    .await
            })
            .unwrap();
        assert!(result.is_err(), "chain should fail when second op errors");
    }

    #[test_log::test]
    #[should_panic(expected = "`.timeout()` cannot be applied to an operation chain")]
    #[allow(clippy::let_underscore_future)]
    fn test_timeout_on_chain_panics() {
        let executor = make_executor();
        executor
            .block_on(async {
                let ex = Executor::current().unwrap();
                let _ = NopFuture::new(ex.clone(), ())
                    .chain(NopFuture::new(ex, ()))
                    .timeout(Duration::from_secs(1));
                crate::Result::Ok(())
            })
            .unwrap()
            .unwrap();
    }
}
