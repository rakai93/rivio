//! Traits and types for constructing and tracking ``io_uring`` operations.
//!
//! This module defines:
//!
//! - [`Op`]: the low-level trait implemented by every operation type, with unsafe [`Op::prepare`]
//!   and [`Op::complete`] methods that directly interface with the kernel.
//! - [`CheckedOp`] / [`CheckedMultishotOp`]: safer, higher-level operation traits whose
//!   implementations are wrapped by [`CheckedOpWrapper`] and [`CheckedMultishotOpWrapper`].
//! - Buffer access helpers ([`UsingBuf`], [`UsingBufMut`], [`UsingBufRegistered`],
//!   [`UsingBufMutRegistered`], [`UsingBufVectored`], [`UsingGroup`]) that encode *how* a buffer
//!   should be passed to the kernel (by pointer, as a fixed/registered buffer, via a vectored iovec
//!   array, or via a provided buffer group).
//! - Constructor functions ([`using_buf`], [`using_buf_mut`], [`using_buf_registered`],
//!   [`using_buf_mut_registered`], [`using_buf_vectored`], [`using_group`]) for creating those
//!   helpers ergonomically.
//! - Conversion traits ([`IntoWriteKind`], [`IntoReadKind`], [`IntoSendKind`], [`IntoRecvKind`],
//!   [`IntoSendMsgKind`], [`IntoRecvMsgKind`]) that allow raw buffer types to be passed directly
//!   to operations without explicit wrapping.

use std::{
    borrow::Cow,
    collections::VecDeque,
    fmt::{self, Debug},
    marker::{PhantomData, PhantomPinned},
    mem::{ManuallyDrop, MaybeUninit},
    pin::Pin,
};

use bytes::{Buf, BufMut};
use error_stack::ResultExt;
use pin_project::pin_project;

use crate::{
    AsSocketAddr, Cqe, CqeFlags, NoCmsg, NoSocketAddr, Result, Sqe, check_io_error,
    liburing::iovec,
    memory::{
        IntoStableRawSlice, SplittableRawSlice, StableBuf, StableBufMut, StableRawSlice,
        boxed_slice::BoxedRawSlice,
        cursor::Cursor,
        provided_buffer::{Group, ProvidedChunk},
        registered_slice::Registered,
    },
    probe::UringOperation,
    utils::BufferDebug,
};

/// An I/O error paired with resources recovered from the failed operation.
///
/// When an `io_uring` operation that holds owned buffers fails, the buffers are
/// extracted via [`CheckedOp::recover`] and attached to this error type. Callers
/// who need to reclaim the buffer (e.g. for retries) can access it via [`Self::recoverable`].
///
/// For operations without recoverable resources, `R` is `()` and the type behaves
/// identically to a plain error report.
///
/// # Ergonomics
///
/// `OpError` implements [`From`] conversion into the underlying error type, so the `?`
/// operator works transparently when buffer recovery is not needed.
#[derive(Debug)]
pub struct OpError<R = (), E = error_stack::Report<std::io::Error>> {
    error: E,
    recoverable: R,
}

impl<R, E> OpError<R, E> {
    /// Creates a new `OpError` from an error and recovered resources.
    #[inline]
    pub fn new(error: E, recoverable: R) -> Self {
        Self { error, recoverable }
    }

    /// Returns a reference to the error.
    #[inline]
    pub fn error(&self) -> &E {
        &self.error
    }

    /// Consumes this error, returning the underlying error and discarding
    /// the recovered resources.
    #[inline]
    pub fn into_error(self) -> E {
        self.error
    }

    /// Consumes this error, returning the recovered resources (e.g. a buffer)
    /// and discarding the error.
    #[inline]
    pub fn into_recoverable(self) -> R {
        self.recoverable
    }

    /// Consumes this error, returning both the error and the recovered resources.
    #[inline]
    pub fn into_parts(self) -> (E, R) {
        (self.error, self.recoverable)
    }

    /// Maps the error type, preserving the recovered resources.
    #[inline]
    pub fn map_err<E2>(self, f: impl FnOnce(E) -> E2) -> OpError<R, E2> {
        OpError {
            error: f(self.error),
            recoverable: self.recoverable,
        }
    }
}

impl<R> From<OpError<R, error_stack::Report<std::io::Error>>>
    for error_stack::Report<std::io::Error>
{
    #[inline]
    fn from(err: OpError<R, error_stack::Report<std::io::Error>>) -> Self {
        err.error
    }
}

impl From<error_stack::Report<std::io::Error>> for OpError {
    #[inline]
    fn from(error: error_stack::Report<std::io::Error>) -> Self {
        Self {
            error,
            recoverable: (),
        }
    }
}

impl<R, E: std::fmt::Display> std::fmt::Display for OpError<R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}

impl<R: fmt::Debug, E: std::error::Error + 'static> std::error::Error for OpError<R, E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// Result type for operations that may carry recoverable resources on failure.
///
/// This is the return type of [`CheckedOpWrapper::take_result`] and, transitively,
/// of operation futures. When `R` is `()` (the default for most operations), this
/// is equivalent to [`Result<T>`].
pub type OpResult<T, R = (), E = error_stack::Report<std::io::Error>> =
    std::result::Result<T, OpError<R, E>>;

// Re-export socket types so they remain accessible as `op::SocketDomain` / `op::SocketType`
pub use crate::socket_types::{
    SocketDomain, SocketOpt, SocketOptLevel, SocketOptValue, SocketType,
};

// Baseline operations (kernel <= 5.6) — always available
mod accept;
pub use accept::*;
mod cancel;
pub use cancel::*;
mod close;
pub use close::*;
mod connect;
pub use connect::*;
mod fallocate;
pub use fallocate::*;
mod fsync;
pub use fsync::*;
mod link_timeout;
pub use link_timeout::*;
mod madvise;
pub use madvise::*;
mod nop;
pub use nop::*;
mod open;
pub use open::*;
mod provide_buffers;
pub use provide_buffers::*;
mod read;
pub use read::*;
mod recv;
pub use recv::*;
mod recvmsg;
pub use recvmsg::*;
mod send;
pub use send::*;
mod sendmsg;
pub use sendmsg::*;
mod statx;
pub use statx::*;
mod timeout;
pub use timeout::*;
mod write;
pub use write::*;

mod limited;
pub use limited::*;

// kernel_5_7: splice
#[cfg(kernel_5_7)]
mod splice;
#[cfg(kernel_5_7)]
pub use splice::*;

// kernel_5_7: tee
#[cfg(kernel_5_7)]
mod tee;
#[cfg(kernel_5_7)]
pub use tee::*;

// kernel_5_11: filesystem manipulation (renameat, unlinkat, mkdirat, symlinkat, linkat)
#[cfg(kernel_5_11)]
mod rename_at;
#[cfg(kernel_5_11)]
pub use rename_at::*;
#[cfg(kernel_5_11)]
mod unlink_at;
#[cfg(kernel_5_11)]
pub use unlink_at::*;
#[cfg(kernel_5_11)]
mod mkdir_at;
#[cfg(kernel_5_11)]
pub use mkdir_at::*;
#[cfg(kernel_5_11)]
mod symlink_at;
#[cfg(kernel_5_11)]
pub use symlink_at::*;
#[cfg(kernel_5_11)]
mod link_at;
#[cfg(kernel_5_11)]
pub use link_at::*;
#[cfg(kernel_5_11)]
mod timeout_update;
#[cfg(kernel_5_11)]
pub use timeout_update::*;

// kernel_5_19: multishot accept/recv, socket, setsockopt
#[cfg(kernel_5_19)]
mod accept_multishot;
#[cfg(kernel_5_19)]
pub use accept_multishot::*;
#[cfg(kernel_5_19)]
mod recv_multishot;
#[cfg(kernel_5_19)]
pub use recv_multishot::*;
#[cfg(kernel_5_19)]
mod setsockopt;
#[cfg(kernel_5_19)]
pub use setsockopt::*;
#[cfg(kernel_5_19)]
mod socket;
#[cfg(kernel_5_19)]
pub use socket::*;

// kernel_6_0: multishot timeout, send_zc, sendmsg_zc
#[cfg(kernel_6_0)]
mod timeout_multishot;
#[cfg(kernel_6_0)]
pub use timeout_multishot::*;
#[cfg(kernel_6_0)]
mod send_zc;
#[cfg(kernel_6_0)]
pub use send_zc::*;
#[cfg(kernel_6_0)]
mod sendmsg_zc;
#[cfg(kernel_6_0)]
pub use sendmsg_zc::*;

// kernel_6_1: multishot read, multishot recvmsg
#[cfg(kernel_6_1)]
mod read_multishot;
#[cfg(kernel_6_1)]
pub use read_multishot::*;
#[cfg(kernel_6_1)]
mod recvmsg_multishot;
#[cfg(kernel_6_1)]
pub use recvmsg_multishot::*;

// kernel_6_9: ftruncate
#[cfg(kernel_6_9)]
mod ftruncate;
#[cfg(kernel_6_9)]
pub use ftruncate::*;

// kernel_6_11: bind, listen
#[cfg(kernel_6_11)]
mod bind;
#[cfg(kernel_6_11)]
pub use bind::*;
#[cfg(kernel_6_11)]
mod listen;
#[cfg(kernel_6_11)]
pub use listen::*;

// kernel_6_13: getsockname
#[cfg(kernel_6_13)]
mod getsockname;
#[cfg(kernel_6_13)]
pub use getsockname::*;

/// Data that must remain allocated while the kernel may still hold references to it.
///
/// Stored in the ring slab's [`OpSlot::Cancelled`](crate::OpSlot::Cancelled) variant
/// until all CQEs for the cancelled operation have been received.
pub type KernelResidual = Option<Box<dyn std::any::Any>>;

/// Trait implemented by all types that represent ``io_uring`` operations.
///
/// For most operations, [`Op::prepare`] is called once followed by a single [`Op::complete`] call
/// once the operation completes. In case of multishot operations, the latter may be called multiple times.
/// Implementations should check the [`crate::Cqe::flags`] value for [`crate::CqeFlags::MORE`] to see
/// if more calls to [`Op::complete`] are expected.
pub trait Op: fmt::Debug + 'static {
    /// Prepares a submission queue entry with data from this operation object.
    ///
    /// Note that the user data is automatically set by the submitting [`crate::Uring`] object.
    ///
    /// # Safety
    ///
    /// Since the SQE might be configured to point to members of `self`, the caller must guarantee
    /// that `self` is not moved until [`Op::complete`] is called. Failing to do so might result
    /// in unexpected results or kernel panics.
    unsafe fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe);

    /// Called by the [`crate::Uring`] object once this operation is completed.
    ///
    /// The CQE is passed so the operation can extract relevant data.
    /// Note that the entry *is not* checked for errors (e.g. negative values in [`io_uring_cqe::res`]),
    /// so this is part of the operation's [`Op::complete`] logic. For example, operations still want
    /// to mark themselves as complete even in error cases.
    ///
    /// # Safety
    ///
    /// It is the callers responsibility to ensure that all assumptions that can be made about the CQE
    /// are upheld. For example if the predecessor call to [`Op::prepare`] set a mutable pointer to some
    /// member and expects that member to be initialized once the operation completes successfully,
    /// this expectation must be fulfilled. Failing to do so might result in undefined behavior.
    unsafe fn complete(self: Pin<&mut Self>, cqe: &mut Cqe);

    /// Returns the operation's code.
    fn op_code(&self) -> UringOperation;

    /// Extracts data that the kernel may still reference after this operation is cancelled.
    ///
    /// Called during cancellation, immediately before `self` is dropped. The returned
    /// value is stored in the ring slab until the kernel's CQE confirms the operation
    /// is no longer active.
    ///
    /// # Contract
    ///
    /// The caller drops `self` immediately after this method returns. Implementations
    /// must extract all data whose memory the kernel might still be reading from or
    /// writing to. After extraction, `self` must be in a state where dropping it does
    /// not free any kernel-referenced memory.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual;
}

/// Implemented by types that own a pinned `io_uring` operation and can provide
/// access to it for CQE processing.
///
/// This trait enables the ring slab to store detached operations as
/// `Pin<Box<dyn StoresOp>>` — the slab calls [`StoresOp::op_mut`] when a CQE
/// arrives to invoke [`Op::complete`] on the underlying operation.
///
/// # Safety
///
/// [`StoresOp::op_mut`] must return a pinned reference that remains valid for
/// as long as `self` is pinned and alive. The returned reference must point to
/// the same operation that was originally submitted via [`Uring::enqueue`].
pub unsafe trait StoresOp {
    /// Returns a pinned mutable reference to the inner operation for CQE processing.
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op>;
}

/// A checked operation trait that can be implemented and used together with the [`CheckedOpWrapper`] type.
///
/// Compared to [`Op`], methods on this trait is not unsafe because the [`CheckedOpWrapper`] type ensures that all
/// safety requirements of [`Op`] are already satisfied.
#[cfg_attr(feature = "testing", mockall::automock(type Ok = (); type Recoverable = ();))]
pub trait CheckedOp: fmt::Debug + 'static {
    /// The type that is extracted out of a CQE by this checked operation.
    type Ok;

    /// The type of owned resources (typically buffers) that can be recovered from a failed operation.
    ///
    /// Operations that pass owned buffers to the kernel should set this to the buffer type,
    /// enabling callers to reclaim the unchanged buffer on error (e.g. for retries).
    /// Operations without recoverable resources use the default `()`.
    type Recoverable;

    /// Operation code used by this operation.
    fn op_code(&self) -> UringOperation;

    /// Formats a description of this operation into the given formatter.
    ///
    /// The passed format should complete a sentence, e.g. "failed to <description>".
    ///
    /// This method has the same signature as [`Debug`] and [`Display`].
    // Explicit `'p` given for mockall
    #[allow(clippy::missing_errors_doc, clippy::elidable_lifetime_names)]
    fn description<'f>(&self, f: &mut fmt::Formatter<'f>) -> fmt::Result;

    /// Prepares a submission queue entry with data from this operation object.
    ///
    /// Note that the user data is automatically set by the submitting [`crate::Uring`] object.
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe);

    /// Checks if the given CQE contains an error.
    ///
    /// By default, this call delegates to [`check_io_error`].
    ///
    /// # Errors
    ///
    /// This method returns an error if the operation can be considered as failed.
    #[inline]
    fn check_io_error(&self, cqe: &Cqe) -> Result<()> {
        check_io_error(cqe.result).attach_with(|| format!("failed to {}", FormatDescription(self)))
    }

    /// Called by the [`crate::Uring`] object once this operation is completed.
    ///
    /// The CQE is passed so the operation can extract relevant data.
    /// Note that the entry *is* already checked for errors (e.g. negative values in [`io_uring_cqe::res`]),
    /// so if this method is called the CQE contains non-error data.
    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok;

    /// Called for intermediate CQEs — those where the kernel sets [`CqeFlags::MORE`] to
    /// indicate that additional completions will follow for this submission.
    ///
    /// On success the operation remains in [`CheckedOpState::Submitted`] state.
    /// On error the wrapper transitions to [`CheckedOpState::Completed`] with the
    /// returned error, just like a failed final CQE.
    ///
    /// Override this to observe data from intermediate CQEs (e.g. to stash the number
    /// of bytes sent in a zero-copy send before the buffer-release notification arrives).
    ///
    /// The default implementation delegates to [`CheckedOp::check_io_error`].
    ///
    /// # Errors
    ///
    /// Returns an error if the intermediate CQE indicates a failure.
    #[inline]
    fn complete_intermediate(self: Pin<&mut Self>, cqe: &mut Cqe) -> Result<()> {
        self.as_ref().check_io_error(cqe)
    }

    /// Recovers owned resources from a failed operation.
    ///
    /// Called on the error path before the error is stored. Implementations should extract
    /// any owned buffers or resources that the caller might want to reclaim for reuse.
    ///
    /// Operations with `Recoverable = ()` should simply return `()`.
    fn recover(self: Pin<&mut Self>) -> Self::Recoverable;

    /// Extracts data that the kernel may still reference after this operation is cancelled.
    ///
    /// Called during cancellation, immediately before `self` is dropped. The returned
    /// value is stored in the ring slab until the kernel's CQE confirms the operation
    /// is no longer active.
    ///
    /// # Contract
    ///
    /// The caller drops `self` immediately after this method returns. Implementations
    /// must extract all data whose memory the kernel might still be reading from or
    /// writing to. After extraction, `self` must be in a state where dropping it does
    /// not free any kernel-referenced memory.
    ///
    /// Returns `None` if the kernel holds no references to data owned by this
    /// operation (the default for operations that pass no pointers or where the
    /// kernel copies data during SQE processing).
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual;
}

/// Marker trait for operations that produce multiple completion events.
///
/// Implementations of this trait are intended to be wrapped in [`CheckedMultishotOpWrapper`],
/// which queues each result internally as CQEs arrive and exposes them via
/// [`CheckedMultishotOpWrapper::pop_result`].
///
/// A multishot operation stays in the [`CheckedOpState::Submitted`] state as long as the kernel
/// sets the [`crate::CqeFlags::MORE`] flag on incoming CQEs. Only the final CQE (without that
/// flag) transitions the wrapper to [`CheckedOpState::Completed`].
pub trait CheckedMultishotOp: CheckedOp {}

/// Helper that implements [`fmt::Display`] to show a checked operation's description.
struct FormatDescription<'a, O: ?Sized>(&'a O);

impl<O: CheckedOp + ?Sized> fmt::Display for FormatDescription<'_, O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.description(f)
    }
}

/// Wrapper around a [`CheckedOp`] object that implements [`Op`].
///
/// While the [`super::Uring`] works with [`Op`] implementations and does not care how their safety invariants
/// are upheld or how the result is stored, this struct implements common functionality, including:
///
/// * Ensuring the inner operation is pinned into memory because this struct itself is `!Unpin`
/// * Keeping track of the operation's state
/// * Storing the operation's result once completed and providing a method for the user to take the result
///
/// A wrapper around a [`CheckedOp`] that overlaps the operation and its result
/// in a union to minimize per-operation memory footprint.
///
/// # State machine
///
/// | State | Active union variant |
/// |-------|---------------------|
/// | `New` / `Submitted` | `op` |
/// | `Completed` | `result` |
/// | `ResultTaken` | neither (union is dead) |
///
/// # Safety
///
/// The `op` and `result` fields share memory via a union. Accesses are guarded
/// by `state` — only the active variant is ever read/written. Pin safety is
/// maintained manually: the wrapper is `!Unpin` (via `PhantomPinned`) and the
/// `op` variant is at a stable address within the pinned allocation.
///
/// Invariants required by [`crate::Uring::enqueue`] that are *not* satisfied by this struct:
///
/// * Lifetime requirements: It is the user's responsibility to ensure an object of this struct
///   is kept alive until the operation completed.
#[repr(C)]
pub struct CheckedOpWrapper<O: CheckedOp> {
    storage: OpOrResult<O>,
    state: CheckedOpState,
    _pinned: PhantomPinned,
    _not_send: PhantomData<*const ()>,
}

/// Union overlapping the operation and its completion result.
///
/// Only one variant is valid at a time, determined by [`CheckedOpState`].
#[repr(C)]
union OpOrResult<O: CheckedOp> {
    op: ManuallyDrop<O>,
    result: ManuallyDrop<OpResult<O::Ok, O::Recoverable>>,
}

impl<O: CheckedOp + Debug> fmt::Debug for CheckedOpWrapper<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.state {
            CheckedOpState::New | CheckedOpState::Submitted => {
                // SAFETY: op is the active variant in these states
                let op = unsafe { &*self.storage.op };
                write!(f, "{op:?}")
            }
            _ => f.write_str("<completed>"),
        }
    }
}

// CheckedOpWrapper must be !Unpin regardless of the inner op type. This guarantees
// that once pinned, the operation (and its kernel-referenced buffers) cannot be
// moved — required for soundness with io_uring's raw pointer model.
static_assertions::assert_not_impl_any!(CheckedOpWrapper<Nop>: Unpin);

/// Describes the state of a [`CheckedOpWrapper`] or [`CheckedMultishotOpWrapper`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckedOpState {
    /// The operation has not yet been submitted.
    New,
    /// The operation has been submitted and is not completed yet.
    Submitted,
    /// The operation is completed.
    Completed,
    /// The result has been taken.
    ResultTaken,
}

impl<O: CheckedOp> CheckedOpWrapper<O> {
    /// Creates a new wrapper around a [`CheckedOp`] implementation.
    #[inline]
    pub fn new(op: O) -> Self {
        Self {
            storage: OpOrResult {
                op: ManuallyDrop::new(op),
            },
            state: CheckedOpState::New,
            _pinned: PhantomPinned,
            _not_send: PhantomData,
        }
    }

    /// Returns a pinned mutable reference to the inner operation.
    ///
    /// # Safety
    ///
    /// Caller must ensure state is `New` or `Submitted` (op variant is active).
    #[inline]
    unsafe fn pin_op(self: Pin<&mut Self>) -> Pin<&mut O> {
        // SAFETY: `op` is at offset 0 in the #[repr(C)] union which is the first
        // field of the #[repr(C)] struct. The wrapper is pinned so `op` is stable.
        unsafe {
            let ptr = &mut *self.get_unchecked_mut().storage.op;
            Pin::new_unchecked(ptr)
        }
    }

    /// Tries to reset this wrapper to a new operation.
    ///
    /// Resetting works in [`CheckedOpState::New`], [`CheckedOpState::Completed`], or
    /// [`CheckedOpState::ResultTaken`] states. In the `New` case the existing operation
    /// is dropped; in the `Completed` case the result is dropped silently.
    ///
    /// # Errors
    ///
    /// Returns the new operation in an [`Err`] if the state is [`CheckedOpState::Submitted`]
    /// (the kernel may still reference the operation's memory).
    pub fn try_reset(self: Pin<&mut Self>, op: O) -> std::result::Result<(), O> {
        // SAFETY: we only write to fields, no moves of self
        let this = unsafe { self.get_unchecked_mut() };
        match this.state {
            CheckedOpState::New => {
                // SAFETY: op is the active variant — drop it
                unsafe {
                    ManuallyDrop::drop(&mut this.storage.op);
                }
            }
            CheckedOpState::Completed => {
                // SAFETY: result is the active variant — drop it
                unsafe {
                    ManuallyDrop::drop(&mut this.storage.result);
                }
            }
            CheckedOpState::ResultTaken => {}
            CheckedOpState::Submitted => return Err(op),
        }
        this.storage.op = ManuallyDrop::new(op);
        this.state = CheckedOpState::New;
        Ok(())
    }

    /// Abandons a submitted operation whose slab slot was externally cancelled.
    ///
    /// Drops the operation and transitions from [`CheckedOpState::Submitted`] to
    /// [`CheckedOpState::ResultTaken`], allowing a subsequent [`try_reset`](Self::try_reset)
    /// to install a new operation. This is only valid when the caller has already
    /// cancelled the corresponding slab slot via
    /// [`cancel_slot`](crate::uring::Uring::cancel_slot).
    ///
    /// # Panics
    ///
    /// Panics if the state is not [`CheckedOpState::Submitted`].
    pub fn force_abandon(self: Pin<&mut Self>) {
        // SAFETY: we only drop the op and update state, no moves of self
        let this = unsafe { self.get_unchecked_mut() };
        assert_eq!(
            this.state,
            CheckedOpState::Submitted,
            "force_abandon() called in {:?} state, expected Submitted",
            this.state
        );
        // SAFETY: op is the active variant in Submitted state
        unsafe {
            ManuallyDrop::drop(&mut this.storage.op);
        }
        this.state = CheckedOpState::ResultTaken;
    }

    /// Returns the inner operation.
    #[inline]
    pub fn op(&self) -> &O {
        debug_assert!(
            matches!(self.state, CheckedOpState::New | CheckedOpState::Submitted),
            "op() called in invalid state {:?}",
            self.state
        );
        // SAFETY: op is active in New/Submitted states
        unsafe { &self.storage.op }
    }

    /// Returns the operation's state.
    #[inline]
    #[must_use]
    pub fn state(&self) -> CheckedOpState {
        self.state
    }

    /// Returns the result of this operation.
    ///
    /// # Errors
    ///
    /// If the request completed with an error, the result is turned into a [`std::io::Error`] and returned.
    ///
    /// # Panics
    ///
    /// This method panics if the operation is not yet completed.
    #[inline]
    pub fn take_result(self: Pin<&mut Self>) -> OpResult<O::Ok, O::Recoverable> {
        // SAFETY: we only read from storage and update state
        let this = unsafe { self.get_unchecked_mut() };
        match this.state {
            CheckedOpState::Completed => {
                this.state = CheckedOpState::ResultTaken;
                // SAFETY: result is the active variant in Completed state
                unsafe { ManuallyDrop::take(&mut this.storage.result) }
            }
            CheckedOpState::New | CheckedOpState::Submitted => {
                panic!("operation is not yet complete");
            }
            CheckedOpState::ResultTaken => panic!("result was already taken"),
        }
    }

    /// Recovers owned resources from the inner operation.
    ///
    /// This delegates to [`CheckedOp::recover`] on the inner operation, allowing callers
    /// to reclaim buffers when the operation has not yet completed (e.g. on infrastructure errors).
    #[inline]
    pub fn recover(self: Pin<&mut Self>) -> O::Recoverable {
        // SAFETY: op is active, recover() extracts resources without moving self
        unsafe { self.pin_op().recover() }
    }
}

impl<O: CheckedOp> Op for CheckedOpWrapper<O> {
    #[inline]
    unsafe fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // SAFETY: state is New → op is the active union variant. Pin invariant
        // maintained: op is at offset 0 in the pinned wrapper.
        unsafe {
            let this = self.get_unchecked_mut();
            Pin::new_unchecked(&mut *this.storage.op).prepare(sqe);
            this.state = CheckedOpState::Submitted;
        }
    }

    #[inline]
    unsafe fn complete(self: Pin<&mut Self>, cqe: &mut Cqe) {
        // SAFETY: state is Submitted → op is active. After extracting the result
        // we drop op and write result into the same union storage. Pin invariant:
        // op is no longer accessed after this (kernel is done with it).
        unsafe {
            let this = self.get_unchecked_mut();

            // Guard against stale CQEs arriving after the operation already completed
            if this.state == CheckedOpState::Completed || this.state == CheckedOpState::ResultTaken
            {
                return;
            }

            if cqe.flags.contains(CqeFlags::MORE) {
                let op = Pin::new_unchecked(&mut *this.storage.op);
                match op.complete_intermediate(cqe) {
                    Ok(()) => return,
                    Err(err) => {
                        tracing::trace!(op = ?&*this.storage.op, "Intermediate CQE completed with error: {err}");
                        let op = Pin::new_unchecked(&mut *this.storage.op);
                        let recoverable = op.recover();
                        ManuallyDrop::drop(&mut this.storage.op);
                        this.storage.result =
                            ManuallyDrop::new(Err(OpError::new(err, recoverable)));
                        this.state = CheckedOpState::Completed;
                        return;
                    }
                }
            }

            let op_ref = Pin::new_unchecked(&*this.storage.op);
            match op_ref.check_io_error(cqe) {
                Ok(()) => {
                    let op = Pin::new_unchecked(&mut *this.storage.op);
                    let ok = op.complete_ok(cqe);
                    // Drop op remnants before overwriting with result
                    ManuallyDrop::drop(&mut this.storage.op);
                    this.storage.result = ManuallyDrop::new(Ok(ok));
                }
                Err(err) => {
                    tracing::trace!(op = ?&*this.storage.op, "Operation completed with error: {err}");
                    let op = Pin::new_unchecked(&mut *this.storage.op);
                    let recoverable = op.recover();
                    // Drop op remnants before overwriting with result
                    ManuallyDrop::drop(&mut this.storage.op);
                    this.storage.result = ManuallyDrop::new(Err(OpError::new(err, recoverable)));
                }
            }
            this.state = CheckedOpState::Completed;
        }
    }

    #[inline]
    fn op_code(&self) -> UringOperation {
        // SAFETY: op_code is called before submission (state = New)
        unsafe { (*self.storage.op).op_code() }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        // SAFETY: called during cancellation, op is active
        unsafe { self.pin_op().take_kernel_residual() }
    }
}

// SAFETY: `CheckedOpWrapper<O>` implements `Op`. When pinned, its address is stable
// (PhantomPinned + !Unpin). `op_mut` returns `self` as `Pin<&mut dyn Op>` — valid
// for as long as `self` is pinned and alive.
unsafe impl<O: CheckedOp> StoresOp for CheckedOpWrapper<O> {
    #[inline]
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self
    }
}

impl<O: CheckedOp> Drop for CheckedOpWrapper<O> {
    fn drop(&mut self) {
        if self.state == CheckedOpState::Completed {
            // SAFETY: result is the active variant — drop it
            unsafe {
                ManuallyDrop::drop(&mut self.storage.result);
            }
        } else if self.state == CheckedOpState::New || self.state == CheckedOpState::Submitted {
            // SAFETY: op is the active variant — drop it
            unsafe {
                ManuallyDrop::drop(&mut self.storage.op);
            }
        }
        // ResultTaken: neither variant is live, nothing to drop
    }
}

/// Wrapper around a [`CheckedOp`] object that implements [`Op`] and collects multiple results into a queue.
///
/// This wrapper is intended for multishot operations for which multiple CQEs are generated based on incoming events.
///
/// The safety requirements that are upheld and also those that are *not* satisfied by this struct are the same as of [`CheckedOpWrapper`].
#[derive(derive_more::Debug)]
#[debug("{op:?}")]
#[pin_project]
pub struct CheckedMultishotOpWrapper<O: CheckedMultishotOp> {
    #[pin]
    op: O,
    state: CheckedOpState,
    queue: VecDeque<Result<O::Ok>>,
    #[pin]
    _pinned: PhantomPinned,
    _not_send: PhantomData<*const ()>,
}

// Same invariant as CheckedOpWrapper: must be !Unpin unconditionally.
static_assertions::assert_not_impl_any!(CheckedMultishotOpWrapper<Nop>: Unpin);

impl<O: CheckedMultishotOp> CheckedMultishotOpWrapper<O> {
    /// Creates a new wrapper around a [`CheckedMultishotOp`] implementation.
    #[inline]
    pub fn new(op: O) -> Self {
        Self {
            op,
            state: CheckedOpState::New,
            queue: VecDeque::new(),
            _pinned: PhantomPinned,
            _not_send: PhantomData,
        }
    }

    /// Tries to reset this wrapper to an new operation.
    ///
    /// Resetting only works if the current state is either [`CheckedOpState::Completed`] or [`CheckedOpState::ResultTaken`].
    /// In the former case, the result is dropped silently.
    ///
    /// # Errors
    ///
    /// If resetting fails, the new operation is returned in an [`Err`] variant.
    pub fn try_reset(self: Pin<&mut Self>, op: O) -> std::result::Result<(), O> {
        let mut this = self.project();
        match *this.state {
            CheckedOpState::Completed | CheckedOpState::ResultTaken => {}
            _ => return Err(op),
        }

        this.op.set(op);
        this.queue.clear();
        *this.state = CheckedOpState::New;
        Ok(())
    }

    /// Returns the inner operation.
    #[inline]
    pub fn op(&self) -> &O {
        &self.op
    }

    /// Returns the operation's state.
    #[inline]
    #[must_use]
    pub fn state(&self) -> CheckedOpState {
        self.state
    }

    /// Pops the next result from the internal queue, if any, or an error.
    ///
    /// If `Ok(None)` is returned, future calls to this method might still yield more items.
    /// To check if the operation is actually done, check if [`CheckedMultishotOpWrapper::state`]
    /// returns [`CheckedOpState::ResultTaken`].
    /// In contrast to [`CheckedOpWrapper::take_result`], this method does not panic.
    ///
    /// # Errors
    ///
    /// If the request completed with an error, the result is turned into a [`std::io::Error`] and returned.
    #[inline]
    pub fn pop_result(self: Pin<&mut Self>) -> Result<Option<O::Ok>> {
        let this = self.project();

        let next = this.queue.pop_front().transpose();
        if this.queue.is_empty() && *this.state == CheckedOpState::Completed {
            *this.state = CheckedOpState::ResultTaken;
        }
        next
    }
}

impl<O: CheckedMultishotOp> Op for CheckedMultishotOpWrapper<O> {
    unsafe fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        this.op.prepare(sqe);
        *this.state = CheckedOpState::Submitted;
    }

    unsafe fn complete(self: Pin<&mut Self>, cqe: &mut Cqe) {
        let this = self.project();

        match this.op.as_ref().check_io_error(cqe) {
            Ok(()) => {
                let ok = this.op.complete_ok(cqe);
                this.queue.push_back(Ok(ok));
            }
            Err(err) => {
                tracing::trace!(op = ?this.op, "Operation completed with error: {err}");
                this.queue.push_back(Err(err));
            }
        }

        if !cqe.flags.contains(CqeFlags::MORE) {
            *this.state = CheckedOpState::Completed;
        }
    }

    #[inline]
    fn op_code(&self) -> UringOperation {
        self.op.op_code()
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().op.take_kernel_residual()
    }
}

// SAFETY: `CheckedMultishotOpWrapper<O>` implements `Op` and is annotated with
// `#[pin_project]`. When pinned, its address is stable. Same reasoning as
// `CheckedOpWrapper<O>` above.
unsafe impl<O: CheckedMultishotOp> StoresOp for CheckedMultishotOpWrapper<O> {
    #[inline]
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self
    }
}

/// Wraps a [`Buf`] buffer for use in write or send operations.
///
/// Use [`using_buf_registered`] instead when the buffer has been registered with the kernel
/// and the operation supports fixed-buffer I/O.
#[inline]
pub fn using_buf<B: StableBuf>(buffer: B) -> UsingBuf<B> {
    UsingBuf(Some(BufferDebug::buf(buffer)))
}

/// Wraps a [`Buf`] buffer for use in write or send operations. Created via [`using_buf`].
///
/// This helper is the standard choice when the buffer has *not* been registered with the kernel.
/// For registered buffers see [`UsingBufRegistered`].
pub struct UsingBuf<B: StableBuf>(pub(crate) Option<BufferDebug<B>>);

impl<B: StableBuf + Clone> Clone for UsingBuf<B> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<B: StableBuf> UsingBuf<B> {
    /// Returns a shared reference to the inner buffer.
    #[inline]
    pub fn get_ref(&self) -> Option<&B> {
        self.0.as_deref()
    }

    /// Returns a mutable reference to the inner buffer.
    #[inline]
    pub fn get_mut(&mut self) -> Option<&mut B> {
        self.0.as_deref_mut()
    }

    /// Takes the buffer out, leaving `None` in its place.
    #[inline]
    pub fn take(&mut self) -> Option<B> {
        self.0.take().map(BufferDebug::into_buffer)
    }
}

impl<B: StableBuf + Debug> Debug for UsingBuf<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_tuple("UsingBuf");
        if let Some(buffer) = self.0.as_deref() {
            d.field(buffer);
        } else {
            d.field(&"<taken>");
        }
        d.finish()
    }
}

/// Wraps a [`UsingBuf`] with a single [`iovec`] for use in send-message operations.
///
/// Created via [`IntoSendMsgKind`] conversion from [`UsingBuf`]. The extra iovec
/// field is only present when the buffer is used with [`SendMsg`](super::SendMsg),
/// keeping [`UsingBuf`] itself unchanged for regular send/write operations.
pub struct UsingBufIovec<B: StableBuf> {
    pub(crate) inner: UsingBuf<B>,
    pub(crate) iovec: MaybeUninit<iovec>,
}

impl<B: StableBuf + Debug> Debug for UsingBufIovec<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UsingBufIovec")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

/// Creates a [`UsingBufIovec`] wrapping the given buffer for send-message operations.
#[inline]
pub fn using_buf_iovec<B: StableBuf>(buffer: B) -> UsingBufIovec<B> {
    UsingBufIovec {
        inner: using_buf(buffer),
        iovec: MaybeUninit::uninit(),
    }
}

/// Wraps a [`Registered`] + [`Buf`]
/// buffer for use in fixed-buffer write or send operations.
///
/// The resulting [`UsingBufRegistered`] signals to the operation that it should use the kernel
/// buffer index from the [`Registered`]
/// implementation rather than a regular pointer-based SQE field.
/// If the operation does not support fixed buffers, call
/// [`UsingBufRegistered::as_unregistered`] to fall back to the standard path.
#[inline]
pub fn using_buf_registered<B: Registered + StableBuf>(buffer: B) -> UsingBufRegistered<B> {
    UsingBufRegistered(UsingBuf(Some(BufferDebug::buf(buffer))))
}

/// Wraps a registered [`Buf`] buffer for fixed-buffer write operations.
/// Created via [`using_buf_registered`].
///
/// The buffer must implement [`Registered`]
/// to provide the kernel buffer index. Operations that do not support fixed buffers can
/// access the underlying [`UsingBuf`] via [`UsingBufRegistered::as_unregistered`].
pub struct UsingBufRegistered<B: Registered + StableBuf>(UsingBuf<B>);

impl<B: Registered + StableBuf + Clone> Clone for UsingBufRegistered<B> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<B: Registered + StableBuf> UsingBufRegistered<B> {
    /// Returns a shared reference to the inner buffer.
    #[inline]
    pub fn get_ref(&self) -> Option<&B> {
        self.0.0.as_deref()
    }

    /// Returns a mutable reference to the inner buffer.
    #[inline]
    pub fn get_mut(&mut self) -> Option<&mut B> {
        self.0.0.as_deref_mut()
    }

    /// Returns a reference to a non-registered helper backed by the same buffer.
    ///
    /// This is useful if a registered helper was created but the operation does not support
    /// registered buffers, so the fallback implementation can be acquired using this method.
    #[inline]
    pub fn as_unregistered(&self) -> &UsingBuf<B> {
        &self.0
    }

    /// Returns a mutable reference to a non-registered helper backed by the same buffer.
    ///
    /// This is useful if a registered helper was created but the operation does not support
    /// registered buffers, so the fallback implementation can be acquired using this method.
    #[inline]
    pub fn as_unregistered_mut(&mut self) -> &mut UsingBuf<B> {
        &mut self.0
    }

    /// Takes the buffer out, leaving `None` in its place.
    #[inline]
    pub fn take(&mut self) -> Option<B> {
        self.0.take()
    }
}

impl<B: Registered + StableBuf + Debug> Debug for UsingBufRegistered<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_tuple("UsingBufRegistered");
        if let Some(buffer) = self.0.0.as_deref() {
            d.field(buffer);
        } else {
            d.field(&"<taken>");
        }
        d.finish()
    }
}

/// Wraps a [`BufMut`] buffer for use in read or recv operations.
///
/// Use [`using_buf_mut_registered`] instead when the buffer has been registered with the kernel
/// and the operation supports fixed-buffer I/O.
#[inline]
pub fn using_buf_mut<B: StableBufMut>(buffer: B) -> UsingBufMut<B> {
    UsingBufMut(Some(BufferDebug::buf_mut(buffer)))
}

/// Wraps a [`BufMut`] buffer for use in read or recv operations.
/// Created via [`using_buf_mut`].
///
/// This helper is the standard choice when the buffer has *not* been registered with the kernel.
/// For registered buffers see [`UsingBufMutRegistered`].
pub struct UsingBufMut<B: StableBufMut>(Option<BufferDebug<B>>);

impl<B: StableBufMut + Buf> UsingBufMut<B> {
    /// Returns a shared reference to the inner buffer.
    #[inline]
    pub fn get_ref(&self) -> Option<&B> {
        self.0.as_deref()
    }

    /// Returns a mutable reference to the inner buffer.
    #[inline]
    pub fn get_mut(&mut self) -> Option<&mut B> {
        self.0.as_deref_mut()
    }
}

impl<B: StableBufMut> UsingBufMut<B> {
    /// Takes the buffer out, leaving `None` in its place.
    #[inline]
    pub fn take(&mut self) -> Option<B> {
        self.0.take().map(BufferDebug::into_buffer)
    }
}

impl<B: StableBufMut + Debug> Debug for UsingBufMut<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_tuple("UsingBufMut");
        if let Some(buffer) = self.0.as_deref() {
            d.field(buffer);
        } else {
            d.field(&"<taken>");
        }
        d.finish()
    }
}

/// Wraps a [`Registered`] + [`BufMut`]
/// buffer for use in fixed-buffer read or recv operations.
///
/// The resulting [`UsingBufMutRegistered`] signals to the operation that it should use the kernel
/// buffer index from the [`Registered`]
/// implementation rather than a regular pointer-based SQE field.
/// If the operation does not support fixed buffers, call
/// [`UsingBufMutRegistered::as_unregistered`] to fall back to the standard path.
#[inline]
pub fn using_buf_mut_registered<B: Registered + StableBufMut>(
    buffer: B,
) -> UsingBufMutRegistered<B> {
    UsingBufMutRegistered(UsingBufMut(Some(BufferDebug::buf_mut(buffer))))
}

/// Wraps a registered [`BufMut`] buffer for fixed-buffer read operations.
/// Created via [`using_buf_mut_registered`].
///
/// The buffer must implement [`Registered`]
/// to provide the kernel buffer index. Operations that do not support fixed buffers can
/// access the underlying [`UsingBufMut`] via [`UsingBufMutRegistered::as_unregistered`].
pub struct UsingBufMutRegistered<B: Registered + StableBufMut>(UsingBufMut<B>);

impl<B: Registered + StableBufMut> UsingBufMutRegistered<B> {
    /// Returns a shared reference to the inner buffer.
    #[inline]
    pub fn get_ref(&self) -> Option<&B> {
        self.0.0.as_deref()
    }

    /// Returns a mutable reference to the inner buffer.
    #[inline]
    pub fn get_mut(&mut self) -> Option<&mut B> {
        self.0.0.as_deref_mut()
    }

    /// Returns a reference to a non-registered helper backed by the same buffer.
    ///
    /// This is useful if a registered helper was created but the operation does not support
    /// registered buffers, so the fallback implementation can be acquired using this method.
    #[inline]
    pub fn as_unregistered(&self) -> &UsingBufMut<B> {
        &self.0
    }

    /// Returns a mutable reference to a non-registered helper backed by the same buffer.
    ///
    /// This is useful if a registered helper was created but the operation does not support
    /// registered buffers, so the fallback implementation can be acquired using this method.
    #[inline]
    pub fn as_unregistered_mut(&mut self) -> &mut UsingBufMut<B> {
        &mut self.0
    }

    /// Takes the buffer out, leaving `None` in its place.
    #[inline]
    pub fn take(&mut self) -> Option<B> {
        self.0.take()
    }
}

impl<B: Registered + StableBufMut + Debug> Debug for UsingBufMutRegistered<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_tuple("UsingBufMutRegistered");
        if let Some(buffer) = self.0.0.as_deref() {
            d.field(buffer);
        } else {
            d.field(&"<taken>");
        }
        d.finish()
    }
}

/// Wraps a [`Buf`] buffer for use in vectored write operations (`writev`).
///
/// Uses [`Buf::chunks_vectored`] to gather multiple non-contiguous chunks into an
/// inline iovec array of size `N`. The const generic `N` determines the maximum
/// number of scatter/gather segments submitted in a single operation.
///
/// On Linux, [`std::io::IoSlice`] is `#[repr(transparent)]` over [`iovec`], making
/// the cast from `&mut [MaybeUninit<iovec>]` to `&mut [IoSlice<'_>]` sound.
///
/// # Examples
///
/// ```
/// use bytes::Buf;
/// use rivio_uring::op::using_buf_vectored;
///
/// let header = &b"HTTP/1.1 200 OK\r\n\r\n"[..];
/// let body = &b"Hello, world!"[..];
/// let chained = header.chain(body);
///
/// let kind = using_buf_vectored::<2, _>(chained);
/// // Pass `kind` to a Write operation for a single writev syscall.
/// ```
#[inline]
pub fn using_buf_vectored<const N: usize, B: StableBuf>(buffer: B) -> UsingBufVectored<B, N> {
    UsingBufVectored {
        buffer: Some(BufferDebug::buf(buffer)),
        // SAFETY: MaybeUninit does not require initialization.
        iovecs: [const { MaybeUninit::uninit() }; N],
        nr_vecs: 0,
    }
}

/// Wraps a [`Buf`] for vectored write via `IORING_OP_WRITEV`.
/// Created via [`using_buf_vectored`].
///
/// The buffer's discontiguous chunks are gathered into an inline `[iovec; N]` array
/// during [`WriteKind::prepare`]. The entire struct must remain pinned between
/// `prepare()` and `complete()` so the kernel's pointer to the iovec array stays valid.
///
/// `io_uring` does not support vectored operations with fixed/registered buffers, so
/// there is no `UsingBufVectoredRegistered` variant.
pub struct UsingBufVectored<B: StableBuf, const N: usize> {
    pub(crate) buffer: Option<BufferDebug<B>>,
    pub(crate) iovecs: [MaybeUninit<iovec>; N],
    pub(crate) nr_vecs: u32,
}

impl<B: StableBuf + Debug, const N: usize> Debug for UsingBufVectored<B, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("UsingBufVectored");
        if let Some(buffer) = self.buffer.as_deref() {
            d.field("buffer", buffer);
        } else {
            d.field("buffer", &"<taken>");
        }
        d.field("N", &N);
        d.field("nr_vecs", &self.nr_vecs);
        d.finish_non_exhaustive()
    }
}

/// A collection of mutable buffers that can be scattered into for vectored read operations.
///
/// Since [`BufMut`] does not provide a `chunks_vectored_mut()` method,
/// this trait provides the equivalent functionality for read-side scatter I/O.
///
/// # Safety
///
/// Implementations must ensure that:
/// - [`fill_iovecs`](BufMutList::fill_iovecs) writes valid iovec entries pointing to genuinely
///   writable memory with accurate lengths.
/// - [`advance_mut`](BufMutList::advance_mut) correctly marks `n` bytes as initialized across the
///   buffer list without exceeding any individual buffer's capacity.
pub unsafe trait BufMutList: fmt::Debug + Unpin + 'static {
    /// Fills the iovec array with pointers to writable memory regions.
    ///
    /// Returns the number of iovecs actually filled (at most `iovecs.len()`).
    /// Buffers with zero remaining capacity are skipped.
    fn fill_iovecs(&mut self, iovecs: &mut [MaybeUninit<iovec>]) -> usize;

    /// Returns the total remaining writable capacity across all buffers.
    fn remaining_mut(&self) -> usize;

    /// Advances the write cursors across the buffer list by `n` bytes total.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `n` bytes have been written into the memory
    /// regions previously returned by [`fill_iovecs`](BufMutList::fill_iovecs).
    unsafe fn advance_mut(&mut self, n: usize);
}

// SAFETY: Each element's BufMut implementation provides valid writable memory via chunk_mut(),
// and advance_mut distributes bytes respecting each buffer's capacity.
unsafe impl<B: StableBufMut + fmt::Debug + 'static, const M: usize> BufMutList for [B; M] {
    fn fill_iovecs(&mut self, iovecs: &mut [MaybeUninit<iovec>]) -> usize {
        let mut filled = 0;
        for buf in self.iter_mut() {
            if filled >= iovecs.len() {
                break;
            }
            let chunk = buf.chunk_mut();
            if chunk.len() == 0 {
                continue;
            }
            iovecs[filled] = MaybeUninit::new(iovec {
                iov_base: chunk.as_mut_ptr().cast(),
                iov_len: chunk.len(),
            });
            filled += 1;
        }
        filled
    }

    fn remaining_mut(&self) -> usize {
        self.iter().map(BufMut::remaining_mut).sum()
    }

    unsafe fn advance_mut(&mut self, mut n: usize) {
        for buf in self.iter_mut() {
            if n == 0 {
                break;
            }
            let capacity = buf.chunk_mut().len();
            let advance = n.min(capacity);
            // SAFETY: The caller guarantees these bytes were written by the kernel.
            unsafe {
                buf.advance_mut(advance);
            }
            n -= advance;
        }
    }
}

/// Wraps a [`BufMutList`] for use in vectored read operations (`readv`).
///
/// Uses [`BufMutList::fill_iovecs`] to scatter into multiple buffers via an
/// inline iovec array of size `N`. The const generic `N` determines the maximum
/// number of scatter segments submitted in a single operation.
///
/// # Examples
///
/// ```
/// use rivio_uring::op::using_buf_mut_vectored;
/// use rivio_uring::memory::{IntoStableRawSlice, cursor::Cursor};
///
/// let buffers: [Cursor<_>; 2] = [
///     Cursor::new(vec![0u8; 1024].into_stable_raw_slice()),
///     Cursor::new(vec![0u8; 4096].into_stable_raw_slice()),
/// ];
/// let kind = using_buf_mut_vectored::<2, _>(buffers);
/// // Pass `kind` to a Read operation for a single readv syscall.
/// ```
#[inline]
pub fn using_buf_mut_vectored<const N: usize, L: BufMutList>(list: L) -> UsingBufMutVectored<L, N> {
    UsingBufMutVectored {
        list: Some(list),
        // SAFETY: MaybeUninit does not require initialization.
        iovecs: [const { MaybeUninit::uninit() }; N],
        nr_vecs: 0,
    }
}

/// Wraps a [`BufMutList`] for vectored read via `IORING_OP_READV`.
/// Created via [`using_buf_mut_vectored`].
///
/// The list's writable regions are scattered into an inline `[iovec; N]` array
/// during [`ReadKind::prepare`]. The entire struct must remain pinned between
/// `prepare()` and `complete()` so the kernel's pointer to the iovec array stays valid.
///
/// `io_uring` does not support vectored operations with fixed/registered buffers, so
/// there is no `UsingBufMutVectoredRegistered` variant.
pub struct UsingBufMutVectored<L: BufMutList, const N: usize> {
    list: Option<L>,
    iovecs: [MaybeUninit<iovec>; N],
    nr_vecs: u32,
}

impl<L: BufMutList, const N: usize> fmt::Debug for UsingBufMutVectored<L, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("UsingBufMutVectored");
        if let Some(list) = self.list.as_ref() {
            d.field("list", list);
        } else {
            d.field("list", &"<taken>");
        }
        d.field("N", &N);
        d.field("nr_vecs", &self.nr_vecs);
        d.finish_non_exhaustive()
    }
}

/// Wraps a [`UsingBufMut`] with a single [`iovec`] for use in recv-message operations.
///
/// Created via [`using_buf_mut_iovec`]. The extra iovec field is only present
/// when the buffer is used with [`RecvMsg`](super::RecvMsg), keeping
/// [`UsingBufMut`] itself unchanged for regular recv/read operations.
pub struct UsingBufMutIovec<B: StableBufMut> {
    pub(crate) inner: UsingBufMut<B>,
    pub(crate) iovec: MaybeUninit<iovec>,
}

impl<B: StableBufMut> UsingBufMutIovec<B> {
    /// Extracts the inner buffer, consuming the wrapper.
    ///
    /// # Panics
    ///
    /// Panics if the buffer has already been taken.
    pub fn into_buffer(self) -> B {
        self.inner.0.expect("buffer already taken").into_buffer()
    }
}

impl<B: StableBufMut + Debug> Debug for UsingBufMutIovec<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UsingBufMutIovec")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

/// Creates a [`UsingBufMutIovec`] wrapping the given buffer for recv-message operations.
#[inline]
pub fn using_buf_mut_iovec<B: StableBufMut>(buffer: B) -> UsingBufMutIovec<B> {
    UsingBufMutIovec {
        inner: using_buf_mut(buffer),
        iovec: MaybeUninit::uninit(),
    }
}

impl<B: StableBufMut + fmt::Debug + 'static> RecvMsgKind for UsingBufMutIovec<B> {
    type Ok = B;
    type Addr = NoSocketAddr;
    type CmsgBuffer = NoCmsg;

    fn remaining_mut(&self) -> usize {
        self.inner.0.as_ref().map_or(0, BufMut::remaining_mut)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.inner.0.as_ref() {
            write!(f, "into buffer {:p}", *buffer)
        } else {
            write!(f, "into buffer <undefined>")
        }
    }

    fn iovecs(self: Pin<&mut Self>) -> &[iovec] {
        let this = self.get_mut();
        let buffer = this
            .inner
            .0
            .as_mut()
            .expect("trying to prepare completed operation");

        let chunk = buffer.chunk_mut();
        this.iovec.write(iovec {
            iov_base: chunk.as_mut_ptr().cast(),
            iov_len: chunk.len(),
        });

        // SAFETY: iovec was just initialized above.
        unsafe { std::slice::from_ref(this.iovec.assume_init_ref()) }
    }

    fn complete(self: Pin<&mut Self>, bytes_received: u64) -> Self::Ok {
        let this = self.get_mut();
        let mut buffer = this
            .inner
            .0
            .take()
            .expect("operation completed but buffer already taken");

        #[allow(clippy::cast_possible_truncation)]
        let len = bytes_received as usize; // io_uring CQE results are bounded by i32
        // SAFETY: The kernel wrote `len` bytes into the buffer region.
        // The operation is complete so no kernel references remain.
        unsafe {
            buffer.advance_mut(len);
        }

        buffer.into_buffer()
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.get_mut();
        let buffer = this
            .inner
            .0
            .take()
            .expect("recover called but buffer already taken");
        UsingBufMutIovec {
            inner: UsingBufMut(Some(buffer)),
            iovec: MaybeUninit::uninit(),
        }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().inner.take()?;
        Some(Box::new(buf))
    }
}

impl<L: BufMutList, const N: usize> RecvMsgKind for UsingBufMutVectored<L, N> {
    type Ok = L;
    type Addr = NoSocketAddr;
    type CmsgBuffer = NoCmsg;

    fn remaining_mut(&self) -> usize {
        self.list.as_ref().map_or(0, BufMutList::remaining_mut)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.list.is_some() {
            write!(f, "into vectored buffers (N={N})")
        } else {
            write!(f, "into vectored buffers <undefined>")
        }
    }

    fn iovecs(self: Pin<&mut Self>) -> &[iovec] {
        let this = self.get_mut();
        let list = this
            .list
            .as_mut()
            .expect("trying to prepare completed operation");

        let nr_vecs = list.fill_iovecs(&mut this.iovecs);
        assert!(nr_vecs > 0, "fill_iovecs returned 0 vectors");

        #[allow(clippy::cast_possible_truncation)]
        let nr_vecs_u32 = nr_vecs as u32; // N is a small const, always fits in u32
        this.nr_vecs = nr_vecs_u32;

        // SAFETY: fill_iovecs initialized the first nr_vecs entries,
        // and MaybeUninit<iovec> has the same layout as iovec.
        unsafe { std::slice::from_raw_parts(this.iovecs.as_ptr().cast::<iovec>(), nr_vecs) }
    }

    fn complete(self: Pin<&mut Self>, bytes_received: u64) -> Self::Ok {
        let this = self.get_mut();
        let mut list = this
            .list
            .take()
            .expect("operation completed but list already taken");

        #[allow(clippy::cast_possible_truncation)]
        let len = bytes_received as usize; // io_uring CQE results are bounded by i32
        // SAFETY: The kernel wrote `len` bytes into the regions described
        // by the iovec array. The operation is complete so no kernel references remain.
        unsafe {
            list.advance_mut(len);
        }

        list
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.get_mut();
        let list = this
            .list
            .take()
            .expect("recover called but buffer list already taken");
        Self {
            list: Some(list),
            iovecs: [MaybeUninit::uninit(); N],
            nr_vecs: 0,
        }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let list = self.get_mut().list.take()?;
        Some(Box::new(list))
    }
}

/// Implemented by all splittable raw memory slices that can act as a source for provided buffers.
///
/// Specifically, this means that it is defined how a chunk is turned into a buffer after
/// it was yielded back by the kernel as the result of a multishot operation.
pub trait ProvidedBufferSource: SplittableRawSlice + Sized {
    /// The buffer type to be used.
    type Buffer: Buf + BufMut + AsRef<[u8]> + AsMut<[u8]>;

    /// Per-group metadata created during group construction.
    ///
    /// Stored inside the [`Group`] alongside chunk state. Defaults to `()` for
    /// implementations that do not need per-group metadata.
    type Metadata: Default;

    /// Converts a raw provided buffer chunk into the user-facing buffer type.
    fn chunk_into_buffer(&mut self, chunk: ProvidedChunk<Self>) -> Self::Buffer;

    /// Creates metadata for a group with the given number of chunks.
    ///
    /// Called once during [`Group::new`] / [`Group::new_registered`].
    fn create_metadata(num_chunks: usize) -> Self::Metadata {
        let _ = num_chunks;
        Self::Metadata::default()
    }
}

/// Wraps a provided buffer group for use in multishot read or recv operations.
///
/// The resulting [`UsingGroup`] signals to the operation that the kernel should select a buffer
/// from the group automatically. The kernel returns the chosen buffer's index in the CQE flags,
/// which [`UsingGroup::pop_from_cqe`] uses to retrieve and advance the filled buffer.
// `Into<Cow<Group<S>>>` accepts both references to groups as well as groups.
// This is convenient for the caller so an explicit clone can be omitted.
#[inline]
pub fn using_group<'s, S: ProvidedBufferSource + 's>(
    group: impl Into<Cow<'s, Group<S>>>,
) -> UsingGroup<S> {
    UsingGroup(group.into().into_owned())
}

/// Wraps a provided buffer group for use in multishot read/recv operations.
/// Created via [`using_group`].
///
/// The kernel selects a buffer from the group and returns its index in the CQE flags.
/// Call [`UsingGroup::pop_from_cqe`] in the operation's completion handler to retrieve
/// the populated buffer.
#[derive(derive_more::Debug, derive_more::Deref, derive_more::DerefMut)]
pub struct UsingGroup<S: ProvidedBufferSource>(Group<S>);

impl<S> UsingGroup<S>
where
    S: ProvidedBufferSource,
{
    /// Pops the chunk referenced by the CQE or creates an empty one.
    ///
    /// Returns the popped or empty chunk along with the amount of data written into it.
    pub(crate) fn pop_from_cqe(self: Pin<&mut Self>, cqe: &Cqe) -> S::Buffer {
        if let Some(index) = cqe.flags.buffer_index() {
            let chunk = self.0.pop(index as usize);
            let mut buffer = self.0.chunk_into_buffer(chunk);

            // The result has been verified and thus is non-negative
            #[allow(clippy::cast_sign_loss)]
            let len = cqe.result as usize;
            if len > 0 {
                // SAFETY: The kernel has written that many bytes into the buffer before returning it
                unsafe {
                    buffer.advance_mut(len);
                }
            }

            buffer
        } else {
            self.0.chunk_into_buffer(self.0.empty_chunk())
        }
    }
}

/// Converts a value into a [`WriteKind`] using its natural default mechanism.
///
/// This trait allows passing raw buffer types directly to write operations
/// instead of explicitly wrapping them with [`using_buf`] or similar helpers.
pub trait IntoWriteKind {
    /// The concrete [`WriteKind`] type produced by the conversion.
    type Kind: WriteKind;

    /// Converts this value into a [`WriteKind`].
    fn into_write_kind(self) -> Self::Kind;
}

/// Converts a value into a [`ReadKind`] using its natural default mechanism.
///
/// This trait allows passing raw buffer types directly to read operations
/// instead of explicitly wrapping them with [`using_buf_mut`] or similar helpers.
pub trait IntoReadKind {
    /// The concrete [`ReadKind`] type produced by the conversion.
    type Kind: ReadKind;

    /// Converts this value into a [`ReadKind`].
    fn into_read_kind(self) -> Self::Kind;
}

/// Converts a value into a [`SendKind`] using its natural default mechanism.
///
/// This trait allows passing raw buffer types directly to send operations
/// instead of explicitly wrapping them with [`using_buf`] or similar helpers.
pub trait IntoSendKind {
    /// The concrete [`SendKind`] type produced by the conversion.
    type Kind: SendKind;

    /// Converts this value into a [`SendKind`].
    fn into_send_kind(self) -> Self::Kind;
}

/// Converts a value into a [`RecvKind`] using its natural default mechanism.
///
/// This trait allows passing raw buffer types directly to recv operations
/// instead of explicitly wrapping them with [`using_buf_mut`] or similar helpers.
pub trait IntoRecvKind {
    /// The concrete [`RecvKind`] type produced by the conversion.
    type Kind: RecvKind;

    /// Converts this value into a [`RecvKind`].
    fn into_recv_kind(self) -> Self::Kind;
}

impl<T: WriteKind> IntoWriteKind for T {
    type Kind = Self;

    #[inline]
    fn into_write_kind(self) -> Self {
        self
    }
}

impl<T: SendKind> IntoSendKind for T {
    type Kind = Self;

    #[inline]
    fn into_send_kind(self) -> Self {
        self
    }
}

impl<T: ReadKind> IntoReadKind for T {
    type Kind = Self;

    #[inline]
    fn into_read_kind(self) -> Self {
        self
    }
}

impl<T: RecvKind> IntoRecvKind for T {
    type Kind = Self;

    #[inline]
    fn into_recv_kind(self) -> Self {
        self
    }
}

impl IntoWriteKind for &'static [u8] {
    type Kind = UsingBuf<Self>;

    #[inline]
    fn into_write_kind(self) -> UsingBuf<Self> {
        using_buf(self)
    }
}

impl IntoWriteKind for &'static str {
    type Kind = UsingBuf<&'static [u8]>;

    #[inline]
    fn into_write_kind(self) -> UsingBuf<&'static [u8]> {
        using_buf(self.as_bytes())
    }
}

impl IntoWriteKind for Cursor<BoxedRawSlice> {
    type Kind = UsingBuf<Self>;

    #[inline]
    fn into_write_kind(self) -> UsingBuf<Self> {
        using_buf(self)
    }
}

impl IntoSendKind for &'static [u8] {
    type Kind = UsingBuf<Self>;

    #[inline]
    fn into_send_kind(self) -> UsingBuf<Self> {
        using_buf(self)
    }
}

impl IntoSendKind for &'static str {
    type Kind = UsingBuf<&'static [u8]>;

    #[inline]
    fn into_send_kind(self) -> UsingBuf<&'static [u8]> {
        using_buf(self.as_bytes())
    }
}

impl IntoSendKind for Vec<u8> {
    type Kind = UsingBuf<Cursor<BoxedRawSlice>>;

    #[inline]
    fn into_send_kind(self) -> UsingBuf<Cursor<BoxedRawSlice>> {
        let len = self.len();
        let mut cursor = Cursor::new(self.into_stable_raw_slice());
        // SAFETY: Vec<u8> guarantees its first `len` bytes are initialized.
        unsafe { cursor.set_initialized(len) };
        using_buf(cursor)
    }
}

impl IntoSendKind for String {
    type Kind = UsingBuf<Cursor<BoxedRawSlice>>;

    #[inline]
    fn into_send_kind(self) -> UsingBuf<Cursor<BoxedRawSlice>> {
        self.into_bytes().into_send_kind()
    }
}

impl<B: StableRawSlice + Unpin + 'static> IntoReadKind for Cursor<B>
where
    Cursor<B>: Debug,
{
    type Kind = UsingBufMut<Self>;

    #[inline]
    fn into_read_kind(self) -> UsingBufMut<Self> {
        using_buf_mut(self)
    }
}

impl<B: StableRawSlice + Unpin + 'static> IntoRecvKind for Cursor<B>
where
    Cursor<B>: Debug,
{
    type Kind = UsingBufMut<Self>;

    #[inline]
    fn into_recv_kind(self) -> UsingBufMut<Self> {
        using_buf_mut(self)
    }
}

/// Conversion into a [`SendMsgKind`] implementation.
///
/// Allows callers to pass raw buffer types (e.g. `Vec<u8>`) to send-message
/// operations and have them automatically wrapped in [`UsingBufIovec`].
pub trait IntoSendMsgKind {
    /// The concrete [`SendMsgKind`] type produced by this conversion.
    type Kind: SendMsgKind;

    /// Converts `self` into the concrete [`SendMsgKind`].
    fn into_send_msg_kind(self) -> Self::Kind;

    /// Converts into a [`SendMsgKind`] and attaches a destination address.
    fn to_address<A: AsSocketAddr>(self, addr: A) -> SendMsgSpec<A, Self::Kind, NoCmsg>
    where
        Self: Sized,
    {
        SendMsgKind::to_address(self.into_send_msg_kind(), addr)
    }

    /// Converts into a [`SendMsgKind`] and attaches a control message buffer.
    fn with_cmsg<C: StableBuf>(self, cmsg: C) -> SendMsgSpec<NoSocketAddr, Self::Kind, C>
    where
        Self: Sized,
    {
        SendMsgKind::with_cmsg(self.into_send_msg_kind(), cmsg)
    }
}

impl<T: SendMsgKind> IntoSendMsgKind for T {
    type Kind = Self;

    #[inline]
    fn into_send_msg_kind(self) -> Self {
        self
    }
}

impl<B: StableBuf + Debug + 'static> IntoSendMsgKind for UsingBuf<B> {
    type Kind = UsingBufIovec<B>;

    #[inline]
    fn into_send_msg_kind(self) -> UsingBufIovec<B> {
        UsingBufIovec {
            inner: self,
            iovec: MaybeUninit::uninit(),
        }
    }
}

impl IntoSendMsgKind for &'static [u8] {
    type Kind = UsingBufIovec<Self>;

    #[inline]
    fn into_send_msg_kind(self) -> UsingBufIovec<Self> {
        using_buf_iovec(self)
    }
}

impl IntoSendMsgKind for &'static str {
    type Kind = UsingBufIovec<&'static [u8]>;

    #[inline]
    fn into_send_msg_kind(self) -> UsingBufIovec<&'static [u8]> {
        using_buf_iovec(self.as_bytes())
    }
}

impl IntoSendMsgKind for Vec<u8> {
    type Kind = UsingBufIovec<Cursor<BoxedRawSlice>>;

    #[inline]
    fn into_send_msg_kind(self) -> UsingBufIovec<Cursor<BoxedRawSlice>> {
        let len = self.len();
        let mut cursor = Cursor::new(self.into_stable_raw_slice());
        // SAFETY: Vec<u8> guarantees its first `len` bytes are initialized.
        unsafe { cursor.set_initialized(len) };
        using_buf_iovec(cursor)
    }
}

impl IntoSendMsgKind for String {
    type Kind = UsingBufIovec<Cursor<BoxedRawSlice>>;

    #[inline]
    fn into_send_msg_kind(self) -> UsingBufIovec<Cursor<BoxedRawSlice>> {
        self.into_bytes().into_send_msg_kind()
    }
}

impl<B: StableRawSlice + fmt::Pointer + Unpin + 'static> IntoSendMsgKind
    for crate::memory::cursor::Cursor<B>
{
    type Kind = UsingBufIovec<Self>;

    #[inline]
    fn into_send_msg_kind(self) -> UsingBufIovec<Self> {
        using_buf_iovec(self)
    }
}

/// Conversion into a [`RecvMsgKind`] implementation.
///
/// Allows callers to pass raw buffer types (e.g. `Cursor<Vec<u8>>`) to
/// recv-message operations and have them automatically wrapped in
/// [`UsingBufMutIovec`].
pub trait IntoRecvMsgKind {
    /// The concrete [`RecvMsgKind`] type produced by this conversion.
    type Kind: RecvMsgKind;

    /// Converts `self` into the concrete [`RecvMsgKind`].
    fn into_recv_msg_kind(self) -> Self::Kind;

    /// Converts into a [`RecvMsgKind`] and enables address capture.
    fn record_address<A: AsSocketAddr>(self) -> RecvMsgSpec<A, Self::Kind, NoCmsg>
    where
        Self: Sized,
    {
        RecvMsgKind::record_address(self.into_recv_msg_kind())
    }

    /// Converts into a [`RecvMsgKind`] and attaches a control message buffer.
    fn with_cmsg<C: StableBufMut>(self, cmsg: C) -> RecvMsgSpec<NoSocketAddr, Self::Kind, C>
    where
        Self: Sized,
    {
        RecvMsgKind::with_cmsg(self.into_recv_msg_kind(), cmsg)
    }
}

impl<T: RecvMsgKind> IntoRecvMsgKind for T {
    type Kind = Self;

    #[inline]
    fn into_recv_msg_kind(self) -> Self {
        self
    }
}

impl<B: StableBufMut + Debug + 'static> IntoRecvMsgKind for UsingBufMut<B> {
    type Kind = UsingBufMutIovec<B>;

    #[inline]
    fn into_recv_msg_kind(self) -> UsingBufMutIovec<B> {
        UsingBufMutIovec {
            inner: self,
            iovec: MaybeUninit::uninit(),
        }
    }
}

impl<B: StableRawSlice + fmt::Pointer + Unpin + 'static> IntoRecvMsgKind
    for crate::memory::cursor::Cursor<B>
{
    type Kind = UsingBufMutIovec<Self>;

    #[inline]
    fn into_recv_msg_kind(self) -> UsingBufMutIovec<Self> {
        using_buf_mut_iovec(self)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::Cell,
        mem::MaybeUninit,
        pin::{Pin, pin},
        rc::Rc,
    };

    use bytes::BufMut;

    use crate::{
        liburing::io_uring_prep_nop_context,
        memory::{boxed_slice::BoxedRawSlice, cursor::Cursor},
    };

    use super::*;

    /// Tracks drop calls via a shared counter so tests can verify resource cleanup.
    #[derive(Default, Debug, Clone)]
    struct DropTracker {
        drop_count: Rc<Cell<usize>>,
    }

    impl Drop for DropTracker {
        fn drop(&mut self) {
            self.drop_count.set(self.drop_count.get() + 1);
        }
    }

    /// Test operation that clones its `DropTracker` into the result, enabling
    /// tests to verify that results are dropped at the correct time.
    #[derive(Default, Debug)]
    struct DropTrackingOp {
        tracker: DropTracker,
    }

    impl CheckedOp for DropTrackingOp {
        type Ok = DropTracker;
        type Recoverable = ();
        fn recover(self: Pin<&mut Self>) {}

        fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "run a dummy op")
        }

        fn op_code(&self) -> UringOperation {
            UringOperation::Nop
        }

        fn prepare(self: Pin<&mut Self>, _sqe: &mut Sqe) {}

        fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
            self.tracker.clone()
        }

        fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
            None
        }
    }

    impl CheckedMultishotOp for DropTrackingOp {}

    /// Minimal dummy satisfying `Buf + BufMut + Registered` — used only to test
    /// `UsingBufRegistered` / `UsingBufMutRegistered` wrappers.
    #[derive(Debug)]
    struct RegisteredDummy(&'static [u8]);

    impl Buf for RegisteredDummy {
        fn remaining(&self) -> usize {
            0
        }

        fn chunk(&self) -> &[u8] {
            &[]
        }

        fn advance(&mut self, _cnt: usize) {}
    }

    // SAFETY: only a dummy for testing purposes
    unsafe impl BufMut for RegisteredDummy {
        fn remaining_mut(&self) -> usize {
            0
        }

        unsafe fn advance_mut(&mut self, _cnt: usize) {}

        fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
            bytes::buf::UninitSlice::new(&mut [])
        }
    }

    impl Registered for RegisteredDummy {
        fn index(&self) -> Option<i32> {
            None
        }
    }

    // SAFETY: RegisteredDummy has zero capacity; chunk() returns an empty slice.
    unsafe impl StableBuf for RegisteredDummy {}
    // SAFETY: RegisteredDummy has zero capacity; chunk_mut() returns an empty slice.
    unsafe impl StableBufMut for RegisteredDummy {}

    #[test_log::test]
    fn test_new_exposes_inner_op_and_opcode() {
        let op = CheckedOpWrapper::new(DropTrackingOp::default());
        assert_eq!(
            op.op().op_code(),
            UringOperation::Nop,
            "get_op should return the inner operation"
        );
        assert_eq!(
            op.op_code(),
            UringOperation::Nop,
            "get_op_code should delegate to the inner operation"
        );
    }

    #[test_log::test]
    fn test_single_shot_happy_path() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        assert_eq!(op.state(), CheckedOpState::New);

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "state should be Submitted after prepare"
        );

        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "state should be Completed after complete"
        );

        assert!(
            op.as_mut().take_result().is_ok(),
            "zero-result CQE should yield a success"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::ResultTaken,
            "state should be ResultTaken after take_result"
        );
    }

    #[test_log::test]
    fn test_single_shot_error_result_contains_description() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        cqe.result = -1;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        let err = op
            .as_mut()
            .take_result()
            .expect_err("negative CQE result should be an error");
        assert!(
            format!("{err:?}").contains("failed to run a dummy op"),
            "error message should include the operation description: {err:?}"
        );
        assert_eq!(op.state(), CheckedOpState::ResultTaken);
    }

    #[test_log::test]
    #[should_panic(expected = "operation is not yet complete")]
    fn test_take_result_before_prepare_panics() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        let _ = op.as_mut().take_result();
    }

    #[test_log::test]
    #[should_panic(expected = "operation is not yet complete")]
    fn test_take_result_before_complete_panics() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let _ = op.take_result();
    }

    #[test_log::test]
    #[should_panic(expected = "result was already taken")]
    fn test_take_result_twice_panics() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        let _ = op.as_mut().take_result();
        let _ = op.take_result();
    }

    #[test_log::test]
    fn test_result_is_dropped_when_op_is_dropped_without_take() {
        let tracker = DropTracker::default();
        {
            let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp {
                tracker: tracker.clone(),
            }));
            let mut sqe = Sqe::ZEROED;
            // SAFETY: `op` is not moved
            unsafe { op.as_mut().prepare(&mut sqe) };
            let mut cqe = Cqe::ZEROED;
            // SAFETY: No safety requirements in this dummy operation
            unsafe { op.as_mut().complete(&mut cqe) };
        }
        // The op held one tracker clone and the unclaimed result held another.
        // Both must be dropped when the wrapper is dropped without take_result.
        assert_eq!(
            tracker.drop_count.get(),
            2,
            "both the op's tracker and the untaken result must be dropped with the wrapper"
        );
    }

    #[test_log::test]
    fn test_result_drop_count_when_taken_explicitly() {
        let tracker = DropTracker::default();
        {
            let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp {
                tracker: tracker.clone(),
            }));
            let mut sqe = Sqe::ZEROED;
            // SAFETY: `op` is not moved
            unsafe { op.as_mut().prepare(&mut sqe) };
            let mut cqe = Cqe::ZEROED;
            // SAFETY: No safety requirements in this dummy operation
            unsafe { op.as_mut().complete(&mut cqe) };
            // complete() drops the op (count=1) and stores result containing a tracker clone.
            assert_eq!(
                tracker.drop_count.get(),
                1,
                "op's tracker clone should be dropped during complete()"
            );
            let result = op.as_mut().take_result().expect("expected a result");
            drop(result);
            // result contained a tracker clone, now dropped (count=2).
            assert_eq!(
                tracker.drop_count.get(),
                2,
                "result's tracker clone should be dropped after take_result + drop"
            );
        }
        // Wrapper drops in ResultTaken state — nothing left to drop.
        assert_eq!(
            tracker.drop_count.get(),
            2,
            "no additional drops when wrapper is dropped in ResultTaken state"
        );
    }

    #[test_log::test]
    fn test_try_reset_succeeds_in_new_state() {
        let tracker = DropTracker::default();
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp {
            tracker: tracker.clone(),
        }));

        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_ok(),
            "reset should succeed in New state"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::New,
            "state should remain New after reset from New"
        );
        assert_eq!(
            tracker.drop_count.get(),
            1,
            "original op should be dropped during reset from New"
        );
    }

    #[test_log::test]
    fn test_try_reset_fails_when_submitted() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_err(),
            "reset should fail in Submitted state"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "state must not change after a failed reset from Submitted"
        );
    }

    #[test_log::test]
    fn test_try_reset_after_complete_silently_drops_result() {
        let tracker = DropTracker::default();
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp {
            tracker: tracker.clone(),
        }));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_ok(),
            "reset should succeed when Completed"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::New,
            "state should return to New after reset"
        );
        assert_eq!(
            tracker.drop_count.get(),
            2,
            "both the previous op's tracker and the untaken result's tracker must be dropped on reset"
        );
    }

    #[test_log::test]
    fn test_try_reset_after_result_taken() {
        let tracker = DropTracker::default();
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp {
            tracker: tracker.clone(),
        }));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        let result = op.as_mut().take_result().expect("expected a result");
        drop(result);
        // op dropped in complete() (1) + result dropped here (2)
        assert_eq!(tracker.drop_count.get(), 2);
        assert_eq!(op.state(), CheckedOpState::ResultTaken);

        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_ok(),
            "reset should succeed when ResultTaken"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::New,
            "state should return to New after reset"
        );
        assert_eq!(
            tracker.drop_count.get(),
            2,
            "the op's tracker clone must be dropped on reset"
        );
    }

    #[test_log::test]
    fn test_force_abandon_from_submitted() {
        let tracker = DropTracker::default();
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp {
            tracker: tracker.clone(),
        }));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert_eq!(op.state(), CheckedOpState::Submitted);

        op.as_mut().force_abandon();
        assert_eq!(
            op.state(),
            CheckedOpState::ResultTaken,
            "force_abandon should transition to ResultTaken"
        );
        assert_eq!(
            tracker.drop_count.get(),
            1,
            "op should be dropped during force_abandon"
        );

        // After force_abandon, try_reset should succeed.
        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_ok(),
            "try_reset should succeed after force_abandon"
        );
        assert_eq!(op.state(), CheckedOpState::New);
    }

    #[test_log::test]
    #[should_panic(expected = "force_abandon() called in New state, expected Submitted")]
    fn test_force_abandon_panics_from_new() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        op.as_mut().force_abandon();
    }

    #[test_log::test]
    #[should_panic(expected = "force_abandon() called in Completed state, expected Submitted")]
    fn test_force_abandon_panics_from_completed() {
        let mut op = pin!(CheckedOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        op.as_mut().force_abandon();
    }

    /// Test operation that implements `complete_intermediate` to stash data from
    /// an intermediate CQE, then returns it combined with `complete_ok` on the
    /// final CQE. Models the `SendZc` two-phase completion.
    #[derive(Debug)]
    struct TwoPhaseOp {
        intermediate_result: u64,
    }

    impl TwoPhaseOp {
        fn new() -> Self {
            Self {
                intermediate_result: 0,
            }
        }
    }

    impl CheckedOp for TwoPhaseOp {
        type Ok = u64;
        type Recoverable = ();
        fn recover(self: Pin<&mut Self>) {}

        fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "run a two-phase op")
        }

        fn op_code(&self) -> UringOperation {
            UringOperation::SendZc
        }

        fn prepare(self: Pin<&mut Self>, _sqe: &mut Sqe) {}

        fn complete_intermediate(self: Pin<&mut Self>, cqe: &mut Cqe) -> Result<()> {
            self.as_ref().check_io_error(cqe)?;
            let this = self.get_mut();
            this.intermediate_result = u64::try_from(cqe.result).unwrap();
            Ok(())
        }

        fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
            self.intermediate_result
        }

        fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
            None
        }
    }

    #[test_log::test]
    fn test_intermediate_cqe_keeps_op_submitted() {
        let mut op = pin!(CheckedOpWrapper::new(TwoPhaseOp::new()));

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert_eq!(op.state(), CheckedOpState::Submitted);

        // Simulate first CQE with MORE flag (intermediate)
        let mut cqe = Cqe::ZEROED;
        cqe.result = 42;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "CQE with MORE flag must keep the operation in Submitted state"
        );
    }

    #[test_log::test]
    fn test_intermediate_cqe_calls_complete_intermediate() {
        let mut op = pin!(CheckedOpWrapper::new(TwoPhaseOp::new()));

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        // Intermediate CQE with data
        let mut cqe = Cqe::ZEROED;
        cqe.result = 1024;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };

        // Final CQE (NOTIF, no MORE)
        let mut cqe = Cqe::ZEROED;
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        let result = op.take_result().expect("should succeed");
        assert_eq!(
            result, 1024,
            "complete_ok should return the value stashed by complete_intermediate"
        );
    }

    #[test_log::test]
    fn test_final_cqe_without_more_completes_normally() {
        let mut op = pin!(CheckedOpWrapper::new(TwoPhaseOp::new()));

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        // Single CQE without MORE (no intermediate phase)
        let mut cqe = Cqe::ZEROED;
        cqe.result = 0;
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "CQE without MORE should complete immediately"
        );

        let result = op.take_result().expect("should succeed");
        assert_eq!(result, 0);
    }

    #[test_log::test]
    fn test_intermediate_cqe_error_completes_with_error() {
        let mut op = pin!(CheckedOpWrapper::new(TwoPhaseOp::new()));

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        // Intermediate CQE with MORE flag but negative result (error)
        let mut cqe = Cqe::ZEROED;
        cqe.result = -libc::EIO;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "error during intermediate CQE must transition to Completed"
        );

        let err = op
            .take_result()
            .expect_err("intermediate error should propagate");
        let io_err = err
            .error
            .downcast_ref::<std::io::Error>()
            .expect("expected I/O error");
        assert_eq!(io_err.raw_os_error(), Some(libc::EIO));
    }

    #[test_log::test]
    fn test_stale_cqe_after_intermediate_error_is_ignored() {
        let mut op = pin!(CheckedOpWrapper::new(TwoPhaseOp::new()));

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        // Intermediate CQE with error (MORE flag set)
        let mut cqe = Cqe::ZEROED;
        cqe.result = -libc::EIO;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        // Stale NOTIF CQE arrives after the error — must not panic
        let mut cqe = Cqe::ZEROED;
        cqe.flags.insert(CqeFlags::NOTIF);
        // SAFETY: no real kernel interaction
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "stale CQE must be silently ignored"
        );

        // The error from the intermediate CQE is still available
        let err = op.take_result().expect_err("should still be an error");
        let io_err = err
            .error
            .downcast_ref::<std::io::Error>()
            .expect("expected I/O error");
        assert_eq!(io_err.raw_os_error(), Some(libc::EIO));
    }

    #[test_log::test]
    fn test_multishot_new_exposes_inner_op_and_opcode() {
        let op = CheckedMultishotOpWrapper::new(DropTrackingOp::default());
        assert_eq!(
            op.op().op_code(),
            UringOperation::Nop,
            "get_op should return the inner operation"
        );
        assert_eq!(
            op.op_code(),
            UringOperation::Nop,
            "get_op_code should delegate to the inner operation"
        );
    }

    #[test_log::test]
    fn test_multishot_single_cqe_completes_immediately() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        assert_eq!(op.state(), CheckedOpState::New);

        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert_eq!(op.state(), CheckedOpState::Submitted);

        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "CQE without MORE flag should complete the operation immediately"
        );

        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_some(),
            "first pop should yield the result"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::ResultTaken,
            "queue exhausted after single result → ResultTaken"
        );
        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_none(),
            "second pop on exhausted queue should yield None"
        );
    }

    #[test_log::test]
    fn test_multishot_more_cqes_stay_submitted_until_final_cqe() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        let mut cqe = Cqe::ZEROED;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "MORE flag means more CQEs are incoming — state must stay Submitted"
        );

        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_some(),
            "first result should be available after first CQE"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "still Submitted after popping first result — more CQEs expected"
        );

        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "final CQE without MORE → Completed"
        );

        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_some(),
            "second result should be available"
        );
        assert_eq!(op.state(), CheckedOpState::ResultTaken);
        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_none(),
            "queue exhausted"
        );
    }

    #[test_log::test]
    fn test_multishot_results_queued_before_first_pop() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        // Two CQEs land before any pop — both should be queued.
        let mut cqe = Cqe::ZEROED;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_some(),
            "first queued result should be poppable"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "still Completed — second result is still queued"
        );
        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_some(),
            "second queued result should be poppable"
        );
        assert_eq!(op.state(), CheckedOpState::ResultTaken);
        assert!(
            op.as_mut()
                .pop_result()
                .expect("expected a non-error result")
                .is_none(),
            "queue exhausted"
        );
    }

    #[test_log::test]
    fn test_multishot_error_cqe_completes_immediately() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        let mut cqe = Cqe::ZEROED;
        cqe.result = -1;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        assert!(
            op.as_mut().pop_result().is_err(),
            "error CQE should yield an error result"
        );
        assert_eq!(op.state(), CheckedOpState::ResultTaken);
    }

    #[test_log::test]
    fn test_multishot_error_in_second_cqe_after_success() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };

        let mut cqe = Cqe::ZEROED;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        let mut cqe = Cqe::ZEROED;
        cqe.result = -1;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        assert!(
            op.as_mut()
                .pop_result()
                .expect("first result should be Ok")
                .is_some(),
            "first (successful) result should be poppable"
        );
        assert!(
            op.as_mut().pop_result().is_err(),
            "second result should be an error"
        );
        assert_eq!(op.state(), CheckedOpState::ResultTaken);
    }

    #[test_log::test]
    fn test_multishot_pop_before_prepare_returns_none() {
        let op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        assert!(
            op.pop_result()
                .expect("expected non-error result")
                .is_none(),
            "pop before prepare should return None without panicking"
        );
    }

    #[test_log::test]
    fn test_multishot_pop_before_complete_returns_none() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert!(
            op.pop_result()
                .expect("expected non-error result")
                .is_none(),
            "pop before first CQE should return None without panicking"
        );
    }

    #[test_log::test]
    fn test_multishot_result_dropped_when_popped() {
        let tracker = DropTracker::default();
        {
            let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp {
                tracker: tracker.clone(),
            }));
            let mut sqe = Sqe::ZEROED;
            // SAFETY: `op` is not moved
            unsafe { op.as_mut().prepare(&mut sqe) };
            let mut cqe = Cqe::ZEROED;
            // SAFETY: No safety requirements in this dummy operation
            unsafe { op.as_mut().complete(&mut cqe) };
            let result = op
                .as_mut()
                .pop_result()
                .expect("expected non-error result")
                .expect("expected a result");
            drop(result);
            assert_eq!(
                tracker.drop_count.get(),
                1,
                "only the result's tracker clone should be dropped after pop"
            );
        }
        // The op's own tracker clone also drops with the wrapper.
        assert_eq!(tracker.drop_count.get(), 2);
    }

    #[test_log::test]
    fn test_multishot_try_reset_fails_when_not_yet_completed() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp::default()));
        assert_eq!(op.state(), CheckedOpState::New);

        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_err(),
            "reset should fail in New state"
        );
        assert_eq!(
            op.state(),
            CheckedOpState::New,
            "state must not change after a failed reset"
        );
    }

    #[test_log::test]
    fn test_multishot_try_reset_after_complete_drops_queued_results() {
        let tracker = DropTracker::default();
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp {
            tracker: tracker.clone(),
        }));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_ok(),
            "reset should succeed when Completed"
        );
        assert_eq!(op.state(), CheckedOpState::New);
        assert_eq!(
            tracker.drop_count.get(),
            2,
            "both the previous op's tracker and the queued result's tracker must be dropped on reset"
        );
    }

    #[test_log::test]
    fn test_multishot_try_reset_after_result_taken() {
        let tracker = DropTracker::default();
        let mut op = pin!(CheckedMultishotOpWrapper::new(DropTrackingOp {
            tracker: tracker.clone(),
        }));
        let mut sqe = Sqe::ZEROED;
        // SAFETY: `op` is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        let mut cqe = Cqe::ZEROED;
        // SAFETY: No safety requirements in this dummy operation
        unsafe { op.as_mut().complete(&mut cqe) };
        let result = op
            .as_mut()
            .pop_result()
            .expect("expected non-error result")
            .expect("expected a result");
        drop(result);
        assert_eq!(tracker.drop_count.get(), 1);
        assert_eq!(op.state(), CheckedOpState::ResultTaken);

        assert!(
            op.as_mut().try_reset(DropTrackingOp::default()).is_ok(),
            "reset should succeed when ResultTaken"
        );
        assert_eq!(op.state(), CheckedOpState::New);
        assert_eq!(
            tracker.drop_count.get(),
            2,
            "the op's tracker clone must be dropped on reset"
        );
    }

    #[test_log::test]
    fn test_using_buf_get_ref_and_get_mut_return_inner_buffer() {
        let mut helper = using_buf(&b"foo"[..]);
        assert_eq!(
            helper.get_ref(),
            Some(&&b"foo"[..]),
            "get_ref should return the wrapped buffer"
        );
        assert_eq!(
            helper.get_mut(),
            Some(&mut &b"foo"[..]),
            "get_mut should return a mutable reference to the wrapped buffer"
        );
    }

    #[test_log::test]
    fn test_using_buf_debug_shows_buffer_or_taken_marker() {
        let mut helper = using_buf(&b"foo"[..]);
        assert!(
            format!("{helper:?}").contains("[102, 111, 111]"),
            "Debug should show buffer bytes when present: {helper:?}"
        );
        helper.0 = None;
        assert!(
            format!("{helper:?}").contains("<taken>"),
            "Debug should show '<taken>' when buffer has been moved out: {helper:?}"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_get_ref_and_get_mut_return_inner_cursor() {
        let vec = vec![0u8; 4];
        let addr = vec.as_ptr().cast();
        let buffer = Cursor::new(vec);
        let mut helper = using_buf_mut(buffer);
        assert_eq!(
            helper.get_ref().map(|cursor| cursor.get_ref().as_ptr()),
            Some(addr),
            "get_ref should expose the inner cursor pointing to the same allocation"
        );
        assert_eq!(
            helper.get_mut().map(|cursor| cursor.get_ref().as_ptr()),
            Some(addr),
            "get_mut should expose the inner cursor pointing to the same allocation"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_debug_shows_cursor_or_taken_marker() {
        let buffer = Cursor::new(vec![0u8; 4]);
        let mut helper = using_buf_mut(buffer);
        assert!(
            format!("{helper:?}").contains("Cursor"),
            "Debug should reference the inner cursor type when present: {helper:?}"
        );
        helper.0 = None;
        assert!(
            format!("{helper:?}").contains("<taken>"),
            "Debug should show '<taken>' when buffer has been moved out: {helper:?}"
        );
    }

    #[test_log::test]
    fn test_using_buf_registered_get_ref_and_unregistered_accessors() {
        let mut helper = using_buf_registered(RegisteredDummy(&b"foo"[..]));
        assert_eq!(
            helper.get_ref().map(|d| d.0),
            Some(&b"foo"[..]),
            "get_ref should return the wrapped registered buffer"
        );
        assert_eq!(
            helper.get_mut().map(|d| d.0),
            Some(&b"foo"[..]),
            "get_mut should return a mutable reference to the wrapped registered buffer"
        );
        assert_eq!(
            helper.as_unregistered().get_ref().map(|d| d.0),
            Some(&b"foo"[..]),
            "as_unregistered should provide the same buffer without the registered wrapper"
        );
        assert_eq!(
            helper.as_unregistered_mut().get_mut().map(|d| d.0),
            Some(&b"foo"[..]),
            "as_unregistered_mut should provide the same buffer without the registered wrapper"
        );
    }

    #[test_log::test]
    fn test_using_buf_registered_debug_shows_buffer_or_taken_marker() {
        let mut helper = using_buf_registered(RegisteredDummy(&b"foo"[..]));
        assert!(
            format!("{helper:?}").contains("RegisteredDummy"),
            "Debug should include the inner type name: {helper:?}"
        );
        helper.0.0 = None;
        assert!(
            format!("{helper:?}").contains("<taken>"),
            "Debug should show '<taken>' when buffer has been moved out: {helper:?}"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_registered_get_ref_and_unregistered_accessors() {
        let mut helper = using_buf_mut_registered(RegisteredDummy(&b"foo"[..]));
        assert_eq!(
            helper.get_ref().map(|d| d.0),
            Some(&b"foo"[..]),
            "get_ref should return the wrapped registered buffer"
        );
        assert_eq!(
            helper.get_mut().map(|d| d.0),
            Some(&b"foo"[..]),
            "get_mut should return a mutable reference"
        );
        assert_eq!(
            helper.as_unregistered().get_ref().map(|d| d.0),
            Some(&b"foo"[..]),
            "as_unregistered should provide the same buffer without the registered wrapper"
        );
        assert_eq!(
            helper.as_unregistered_mut().get_mut().map(|d| d.0),
            Some(&b"foo"[..]),
            "as_unregistered_mut should provide the same buffer without the registered wrapper"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_registered_debug_shows_buffer_or_taken_marker() {
        let mut helper = using_buf_mut_registered(RegisteredDummy(&b"foo"[..]));
        assert!(
            format!("{helper:?}").contains("RegisteredDummy"),
            "Debug should include the inner type name: {helper:?}"
        );
        helper.0.0 = None;
        assert!(
            format!("{helper:?}").contains("<taken>"),
            "Debug should show '<taken>' when buffer has been moved out: {helper:?}"
        );
    }

    #[test_log::test]
    fn test_using_group_pop_from_cqe_returns_data_written_by_kernel() {
        let mut vec = vec![0u8; 12];
        vec[0..3].copy_from_slice(b"foo");
        let group = Group::new(vec, 3, 0);
        group.mark_all_as_provided();
        let helper = pin!(using_group(group));

        let mut cqe = Cqe::ZEROED;
        cqe.result = 3;
        cqe.flags.set_buffer_index(0);
        let buffer = helper.pop_from_cqe(&cqe);
        assert_eq!(
            buffer.as_ref(),
            b"foo",
            "pop_from_cqe should expose the bytes the kernel wrote into the provided buffer"
        );
    }

    #[test_log::test]
    fn test_using_group_pop_from_cqe_zero_result_yields_empty_buffer() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.mark_all_as_provided();
        let helper = pin!(using_group(group));

        let mut cqe = Cqe::ZEROED;
        cqe.flags.set_buffer_index(0);
        let buffer = helper.pop_from_cqe(&cqe);
        assert!(
            buffer.as_ref().is_empty(),
            "zero-byte result should yield an empty but valid buffer"
        );
    }

    #[test_log::test]
    fn test_using_group_pop_from_cqe_without_buffer_flag_yields_empty_chunk() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.mark_all_as_provided();
        let helper = pin!(using_group(group));

        let cqe = Cqe::ZEROED;
        let buffer = helper.pop_from_cqe(&cqe);
        assert!(
            buffer.as_ref().is_empty(),
            "CQE without BUFFER flag should yield an empty chunk rather than popping from the group"
        );
    }

    #[test_log::test]
    fn test_checked_op_wrapper_delegates_take_kernel_residual() {
        let mut op = pin!(CheckedOpWrapper::new(Nop));
        let mut sqe = Sqe::ZEROED;

        let context = io_uring_prep_nop_context();
        context.expect().once().return_const(());

        // SAFETY: op is not moved
        unsafe { op.as_mut().prepare(&mut sqe) };
        context.checkpoint();

        assert!(
            Op::take_kernel_residual(op.as_mut()).is_none(),
            "Nop has no kernel-referenced data"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_take_kernel_residual() {
        let cursor = Cursor::new(vec![MaybeUninit::uninit(); 32]);
        let mut kind = using_buf_mut(cursor);
        let residual = ReadKind::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "UsingBufMut should extract the buffer");
    }

    #[test_log::test]
    fn test_using_buf_take_kernel_residual() {
        let mut kind = using_buf(b"hello" as &'static [u8]);
        let residual = WriteKind::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "UsingBuf should extract the buffer");
    }

    #[test_log::test]
    fn test_using_group_take_kernel_residual_returns_none() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let mut kind = using_group(group);
        let residual = ReadKind::take_kernel_residual(Pin::new(&mut kind));
        assert!(
            residual.is_none(),
            "UsingGroup should have no kernel residual (buffers are group-owned)"
        );
    }

    #[test_log::test]
    fn test_using_buf_mut_iovec_take_kernel_residual() {
        let cursor = Cursor::new(vec![MaybeUninit::uninit(); 32]);
        let mut kind = using_buf_mut_iovec(cursor);
        let residual = RecvMsgKind::take_kernel_residual(Pin::new(&mut kind));
        assert!(
            residual.is_some(),
            "UsingBufMutIovec should extract the buffer"
        );
    }

    #[test_log::test]
    fn test_using_buf_iovec_take_kernel_residual() {
        let mut kind = using_buf_iovec(b"hello" as &'static [u8]);
        let residual = SendMsgKind::take_kernel_residual(Pin::new(&mut kind));
        assert!(
            residual.is_some(),
            "UsingBufIovec should extract the buffer"
        );
    }

    #[test_log::test]
    fn test_op_error_accessors() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "gone");
        let op_err: OpError<Vec<u8>, std::io::Error> = OpError::new(io_err, vec![1, 2, 3]);

        assert_eq!(op_err.error().kind(), std::io::ErrorKind::NotFound);

        let (err, recovered) = op_err.into_parts();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(recovered, vec![1, 2, 3]);
    }

    #[test_log::test]
    fn test_op_error_into_error_and_into_recoverable() {
        let io_err = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "broken");
        let op_err: OpError<String, std::io::Error> = OpError::new(io_err, "buffer".to_string());

        let recovered = op_err.into_recoverable();
        assert_eq!(recovered, "buffer");

        let io_err2 = std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout");
        let op_err2: OpError<u32, std::io::Error> = OpError::new(io_err2, 42);

        let err = op_err2.into_error();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[test_log::test]
    fn test_op_error_map_err() {
        let io_err = std::io::Error::other("original");
        let op_err: OpError<i32, std::io::Error> = OpError::new(io_err, 99);

        let mapped = op_err.map_err(|e| e.to_string());
        assert_eq!(mapped.error(), "original");

        let (_, recovered) = mapped.into_parts();
        assert_eq!(recovered, 99);
    }

    #[test_log::test]
    fn test_op_error_from_report_discards_recoverable() {
        let report = error_stack::Report::new(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "denied",
        ));
        let op_err: OpError<Vec<u8>, error_stack::Report<std::io::Error>> =
            OpError::new(report, vec![4, 5, 6]);

        let report_back: error_stack::Report<std::io::Error> = op_err.into();
        let io_err = report_back.current_context();
        assert_eq!(io_err.kind(), std::io::ErrorKind::PermissionDenied);
    }

    #[test_log::test]
    fn test_op_error_from_report_unit_recoverable() {
        let report = error_stack::Report::new(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "blocked",
        ));
        let op_err: OpError = report.into();
        assert_eq!(
            op_err.error().current_context().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[test_log::test]
    fn test_op_error_display_and_error_trait() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file missing");
        let op_err: OpError<(), std::io::Error> = OpError::new(io_err, ());
        let display = format!("{op_err}");
        assert!(display.contains("file missing"));
        assert!(std::error::Error::source(&op_err).is_some());
    }

    #[test_log::test]
    fn test_using_buf_iovec_debug() {
        let kind = using_buf_iovec(b"hello" as &'static [u8]);
        let debug = format!("{kind:?}");
        assert!(debug.contains("UsingBufIovec"));
    }

    #[test_log::test]
    fn test_using_buf_mut_iovec_debug() {
        let buf = Cursor::from(vec![0u8; 32]);
        let kind = using_buf_mut_iovec(buf);
        let debug = format!("{kind:?}");
        assert!(debug.contains("UsingBufMutIovec"));
    }

    #[test_log::test]
    fn test_using_buf_vectored_debug() {
        let mut kind = using_buf_vectored::<1, _>(b"data" as &'static [u8]);
        let debug = format!("{kind:?}");
        assert!(debug.contains("UsingBufVectored"));
        assert!(debug.contains("nr_vecs"));
        // Test the "taken" path
        let _ = kind.buffer.take();
        let debug_taken = format!("{kind:?}");
        assert!(debug_taken.contains("<taken>"));
    }

    #[test_log::test]
    fn test_using_buf_mut_vectored_debug() {
        let buf = Cursor::from(vec![0u8; 64]);
        let mut kind = using_buf_mut_vectored::<1, _>([buf]);
        let debug = format!("{kind:?}");
        assert!(debug.contains("UsingBufMutVectored"));
        // Also test the "taken" path
        let _ = kind.list.take();
        let debug_taken = format!("{kind:?}");
        assert!(debug_taken.contains("<taken>"));
    }

    #[test_log::test]
    fn test_buf_mut_list_remaining_mut() {
        let bufs: [Cursor<BoxedRawSlice>; 2] =
            [Cursor::from(vec![0u8; 32]), Cursor::from(vec![0u8; 64])];
        assert_eq!(BufMutList::remaining_mut(&bufs), 0);

        let bufs2: [Cursor<BoxedRawSlice>; 1] = [Cursor::new(vec![0u8; 128])];
        assert_eq!(BufMutList::remaining_mut(&bufs2), 128);
    }

    #[test_log::test]
    fn test_buf_mut_list_fill_iovecs() {
        // Two buffers with uninitialized space
        let mut bufs: [Cursor<BoxedRawSlice>; 2] =
            [Cursor::new(vec![0u8; 32]), Cursor::new(vec![0u8; 64])];
        let mut iovecs = [MaybeUninit::uninit(); 4];
        let filled = BufMutList::fill_iovecs(&mut bufs, &mut iovecs);
        assert_eq!(filled, 2, "should fill 2 iovecs for 2 buffers");
    }

    #[test_log::test]
    fn test_buf_mut_list_advance_mut() {
        let mut bufs: [Cursor<BoxedRawSlice>; 2] =
            [Cursor::new(vec![0u8; 32]), Cursor::new(vec![0u8; 64])];
        assert_eq!(BufMutList::remaining_mut(&bufs), 96);
        // SAFETY: The buffers are large enough; we're just advancing metadata.
        unsafe { BufMutList::advance_mut(&mut bufs, 40) };
        // First buffer fully consumed (32), second advanced by 8.
        assert_eq!(bufs[0].remaining_mut(), 0);
        assert_eq!(bufs[1].remaining_mut(), 56);
    }
}
