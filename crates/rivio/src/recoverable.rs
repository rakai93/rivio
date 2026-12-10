//! Recovery of owned resources from failed I/O operations.
//!
//! When an I/O operation (read, write, send, recv) fails, the buffer that was
//! passed to the kernel is normally lost. The [`RecoverableFuture`] trait provides
//! a `.recoverable()` adapter that changes the error type to [`OpError`], carrying
//! the operation kind (with its buffer) back to the caller for reuse (e.g. retries).
//!
//! # Retry Pattern
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::net::TcpStream;
//! use rivio::uring::op::RecvFlags;
//!
//! async fn retry_recv(socket: &TcpStream, buf: IoBuffer) -> rivio::Result<IoBuffer> {
//!     let mut kind = buf.into_recv_kind();
//!     loop {
//!         match socket.recv(kind, RecvFlags::default()).recoverable().await {
//!             Ok(result) => return Ok(result),
//!             Err(err) => {
//!                 kind = err.into_recoverable();
//!                 // cleanup or backoff, then retry
//!             }
//!         }
//!     }
//! }
//!
//! # #[rivio::main]
//! # async fn main() -> rivio::Result<()> { Ok(()) }
//! ```
//!
//! [`OpError`]: rivio_uring::op::OpError

use std::future::Future;

use error_stack::Report;
use rivio_uring::op::OpResult;

use crate::Error;
use crate::op_chain::ChainableOps;

/// A future for an I/O operation that can preserve the operation kind on failure.
///
/// This trait is implemented by the typed I/O futures ([`ReadFuture`], [`WriteFuture`],
/// [`SendFuture`], [`RecvFuture`]) and provides the `.recoverable()` adapter method.
///
/// The adapter changes the output from `Result<Ok>` (where the kind is lost on error)
/// to [`OpResult<Ok, Recoverable>`] (where the kind is returned inside the error
/// and can be passed directly back to the I/O method for retry).
///
/// [`ReadFuture`]: crate::fs::file::ReadFuture
/// [`WriteFuture`]: crate::fs::file::WriteFuture
/// [`SendFuture`]: crate::net::socket::SendFuture
/// [`RecvFuture`]: crate::net::socket::RecvFuture
pub trait RecoverableFuture: Future<Output = crate::Result<Self::Ok>> {
    /// The success value produced by this I/O operation.
    type Ok;

    /// The operation kind recoverable on failure (e.g. the recv/send/read/write kind).
    ///
    /// Since the kind wraps the owned buffer, recovering it gives the caller
    /// both the buffer and a value that can be passed directly to the I/O method
    /// for retry without any re-wrapping.
    type Recoverable;

    /// The future type returned by [`recoverable`](Self::recoverable).
    type WithRecovery: Future<Output = OpResult<Self::Ok, Self::Recoverable, Report<Error>>>
        + ChainableOps;

    /// Converts this future into one that preserves the operation kind on error.
    ///
    /// By default, I/O futures discard the operation kind (and thus the buffer) when
    /// the operation fails. This adapter wraps the error in
    /// [`OpError`](rivio_uring::op::OpError), giving the caller access to the kind
    /// for retry or cleanup.
    fn recoverable(self) -> Self::WithRecovery;
}

/// A boxed future wrapper that implements [`RecoverableFuture`] for test mocks.
///
/// Test sockets that use `LocalBoxFuture` as their future type cannot implement
/// `RecoverableFuture` directly (foreign trait on foreign type). This wrapper
/// provides the required impl with a panicking recovery path, since test mocks
/// do not exercise the recovery code path.
#[cfg(any(test, feature = "testing"))]
pub struct MockOpFuture<Ok, Kind>(
    pub std::pin::Pin<Box<dyn Future<Output = crate::Result<Ok>>>>,
    pub std::marker::PhantomData<Kind>,
);

#[cfg(any(test, feature = "testing"))]
impl<Ok, Kind> Unpin for MockOpFuture<Ok, Kind> {}

#[cfg(any(test, feature = "testing"))]
impl<Ok, Kind> Future for MockOpFuture<Ok, Kind> {
    type Output = crate::Result<Ok>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Ok: 'static, Kind: 'static> RecoverableFuture for MockOpFuture<Ok, Kind> {
    type Ok = Ok;
    type Recoverable = Kind;
    type WithRecovery = MockRecoverableOpFuture<Ok, Kind>;

    fn recoverable(self) -> Self::WithRecovery {
        MockRecoverableOpFuture(self.0, std::marker::PhantomData)
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Ok: 'static, Kind: 'static> crate::op_chain::ChainableOps for MockOpFuture<Ok, Kind> {
    type Ok = Ok;

    unsafe fn collect_op_ptrs_and_mark_submitted(
        self: std::pin::Pin<&mut Self>,
        _out: &mut crate::op_chain::OpPtrs,
    ) {
        // Mock futures resolve immediately and don't need linked submission.
    }

    fn store_op_keys(
        self: std::pin::Pin<&mut Self>,
        _keys: &mut std::slice::Iter<'_, rivio_uring::OpKey>,
    ) {
        // No op keys to store for mock futures.
    }

    fn executor(&self) -> &crate::executor::Executor {
        unimplemented!("MockOpFuture does not support linked operation chains")
    }
}

/// The recoverable variant of [`MockOpFuture`].
#[cfg(any(test, feature = "testing"))]
pub struct MockRecoverableOpFuture<Ok, Kind>(
    std::pin::Pin<Box<dyn Future<Output = crate::Result<Ok>>>>,
    std::marker::PhantomData<Kind>,
);

#[cfg(any(test, feature = "testing"))]
impl<Ok, Kind> Unpin for MockRecoverableOpFuture<Ok, Kind> {}

#[cfg(any(test, feature = "testing"))]
impl<Ok, Kind> Future for MockRecoverableOpFuture<Ok, Kind> {
    type Output = OpResult<Ok, Kind, Report<Error>>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.0.as_mut().poll(cx).map(|r| {
            r.map_err(|_| {
                unreachable!(
                    "MockRecoverableOpFuture error path should never be reached: \
                     test mocks only produce success results"
                )
            })
        })
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Ok: 'static, Kind: 'static> crate::op_chain::ChainableOps
    for MockRecoverableOpFuture<Ok, Kind>
{
    type Ok = Ok;

    unsafe fn collect_op_ptrs_and_mark_submitted(
        self: std::pin::Pin<&mut Self>,
        _out: &mut crate::op_chain::OpPtrs,
    ) {
        // Mock futures resolve immediately and don't need linked submission.
    }

    fn store_op_keys(
        self: std::pin::Pin<&mut Self>,
        _keys: &mut std::slice::Iter<'_, rivio_uring::OpKey>,
    ) {
        // No op keys to store for mock futures.
    }

    fn executor(&self) -> &crate::executor::Executor {
        unimplemented!("MockRecoverableOpFuture does not support linked operation chains")
    }
}
