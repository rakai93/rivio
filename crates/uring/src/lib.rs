//! A safe abstraction over the Linux ``io_uring`` interface.
//!
//! This crate provides a callback-oriented abstraction layer over the ``io_uring`` interface.
//! Once a [`Uring`] object is created, operations can be enqueued using [`Uring::enqueue`].
//! Eventually, those operations can be submitted and polled by calling [`Uring::poll`],
//! which should be called frequently to drive I/O operations to completion.
//!
//! This crate is designed as (but not limited to) being used as a basis for an asynchronous runtime.
//! It is still usable outside of this context, but you may find the API slightly confusing.
//!
//! # Architecture
//!
//! The crate is structured in layers, from lowest to highest level:
//!
//! ```text
//! caller (e.g. async runtime)
//!         |
//!   op wrappers (CheckedOpWrapper)   ← track state, hold buffers, issue callbacks
//!         |
//!     Uring (this crate)             ← submit SQEs, drain CQEs, dispatch callbacks
//!         |
//!   liburing (C library)             ← shared-memory ring management
//!         |
//!   io_uring (Linux kernel)          ← async I/O execution
//! ```
//!
//! Individual I/O operations are represented as types that implement [`op::Op`].
//!
//! # Operation Lifecycle
//!
//! 1. **Create** — construct a concrete operation type (e.g. [`op::Read`], [`op::Write`]).
//! 2. **Wrap** — place it in a [`op::CheckedOpWrapper`] to track its state and retrieve the
//!    result later.
//! 3. **Enqueue** — call [`Uring::enqueue`] with a mutable pointer to an [`op::Op`] impl.
//!    This writes a submission queue entry (SQE) to the ring and stores a pointer back to the
//!    operation wrapper as user data.
//! 4. **Submit** — [`Uring::poll`] (or [`Uring::submit_pending`]) flushes pending SQEs to
//!    the kernel via `io_uring_submit_and_get_events`.
//! 5. **Complete** — the kernel executes the I/O and places a completion queue entry (CQE) in
//!    the ring.  On the next [`Uring::poll`] call the CQE is consumed and [`op::Op::complete`]
//!    is called on the matching operation wrapper.
//! 6. **Retrieve result** — call [`op::CheckedOpWrapper::take_result`] to obtain the
//!    operation's output (or the error returned by the kernel).
//!
//! # Safety Model
//!
//! ``io_uring`` requires that buffers passed to the kernel remain valid and unchanged until
//! the corresponding CQE has been processed.  This crate enforces that invariant by having
//! operations *take ownership* of their buffers at construction time.  The buffer is stored
//! inside the pinned operation wrapper and is only returned to the caller via
//! [`op::CheckedOpWrapper::take_result`] after the operation completes.  Because the
//! wrapper itself is heap-allocated and pinned behind a reference count, its address is
//! stable for the lifetime of the in-flight SQE.
//!
//! Unsafe code is confined to FFI call sites and the buffer-pointer extraction paths; every
//! unsafe block carries a `// SAFETY:` comment explaining the invariant being relied upon.
//!
//! # Examples
//!
//! Basic example using ``io_uring``:
//!
//! ```
//! use std::pin::pin;
//! use std::task::Waker;
//! use rivio_uring::{prelude::*, op::{Nop, Op}};
//!
//! # fn f() -> rivio_uring::Result<()> {
//! let mut uring = Uring::new()?;
//!
//! // Create an operation inline and enqueue it.
//! let mut op = pin!(CheckedOpWrapper::new(Nop));
//! let waker = Waker::noop();
//! // SAFETY: op is pinned on the stack and lives until poll completes.
//! unsafe { uring.enqueue(op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op, &waker)? };
//! assert_eq!(op.state(), CheckedOpState::Submitted);
//!
//! // Operations are only submitted and processed once the ring is polled.
//! uring.poll()?;
//!
//! // A nop operation should complete within one cycle.
//! assert_eq!(op.state(), CheckedOpState::Completed);
//!
//! // Once completed, the result (or a potential error) can be acquired.
//! let _ = op.as_mut().take_result()?;
//! # Ok(())
//! # }
//! # f().expect("failed to run example");
//! ```
//!
//! When data transfer is involved via buffers, an operation usually takes ownership of the buffer
//! to ensure it is not mutated or dropped while the kernel reads or writes into it.
//!
//! ```
//! # use std::io::Write;
//! use std::pin::pin;
//! use std::task::Waker;
//! use rivio_uring::{prelude::*, fd::Fd, op::{Read, Op}};
//!
//! # fn f() -> rivio_uring::Result<()> {
//! # let mut file = tempfile::tempfile()?;
//! # file.write_all(b"foo")?;
//! # let fd = Fd::from_into_raw_fd(file);
//! let mut uring = Uring::new()?;
//!
//! // Create a buffer and wrap it for the read operation
//! let buffer = Cursor::new(vec![0u8; 128].into_stable_raw_slice());
//!
//! let mut op = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_buf_mut(buffer))));
//! let waker = Waker::noop();
//! // SAFETY: op is pinned on the stack and lives until poll_wait completes.
//! unsafe { uring.enqueue(op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op, &waker)? };
//! uring.poll_wait()?;
//!
//! // A read operation's result is the filled buffer.
//! assert_eq!(op.state(), CheckedOpState::Completed);
//! let buffer = op.as_mut().take_result()?;
//! assert_eq!(buffer.as_ref(), b"foo");
//! # Ok(())
//! # }
//! # f().expect("failed to run example");
//! ```

#![warn(
    clippy::pedantic,
    clippy::undocumented_unsafe_blocks,
    clippy::unnecessary_safety_comment
)]
#![deny(unsafe_op_in_unsafe_fn)]
#![allow(clippy::must_use_candidate)]

#[cfg(kernel_too_old)]
compile_error!(
    "rivio-uring requires Linux kernel >= 5.6. \
     Set RIVIO_KERNEL_VERSION=5.6 or higher, or build on a supported kernel."
);

use std::num::NonZeroU32;

use error_stack::ensure;

/// Opaque key identifying an in-flight `io_uring` operation.
///
/// Returned by [`Uring::enqueue`] and accepted by [`Uring::set_waker`] and
/// [`Uring::cancel_slot`]. `Option<OpKey>` is niche-optimized to 4 bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct OpKey(NonZeroU32);

impl OpKey {
    /// Creates an `OpKey` from a raw index.
    #[inline]
    #[allow(clippy::cast_possible_truncation)] // ring size is bounded well within u32
    pub fn from_index(index: usize) -> Self {
        // SAFETY: index + 1 is always non-zero, and slab indices are bounded
        // by the ring size (max 4096) so they always fit in u32.
        Self(unsafe { NonZeroU32::new_unchecked(index as u32 + 1) })
    }

    /// Returns the raw index.
    #[inline]
    pub fn index(self) -> usize {
        (self.0.get() - 1) as usize
    }
}

pub mod liburing;

pub mod fd;
pub mod memory;
pub mod op;
pub mod probe;
pub mod socket_addr;
pub use socket_addr::{
    AnySocketAddr, AsSocketAddr, IntoSocketAddr, Ipv4SocketAddr, Ipv6SocketAddr, NoSocketAddr,
    UnixSocketAddr,
};
pub mod socket_types;
pub use socket_types::{SocketDomain, SocketOpt, SocketOptLevel, SocketOptValue, SocketType};
mod sqpoll;
pub use sqpoll::*;
mod uring;
pub use uring::*;
pub mod utils;
mod wrappers;
pub use wrappers::*;

/// Commonly used types and functions for easy importing.
pub mod prelude {
    pub use crate::memory::{IntoStableRawSlice, StableBuf, StableBufMut, cursor::Cursor};
    pub use crate::op::{
        CheckedOpState, CheckedOpWrapper, IntoReadKind, IntoRecvKind, IntoSendKind, IntoWriteKind,
        Op, OpError, OpResult, using_buf, using_buf_mut, using_buf_mut_registered,
        using_buf_registered, using_group,
    };
    pub use crate::uring::{Uring, UringBuilder};
}

/// Crate-wide result type wrapping [`std::io::Error`] in an [`error_stack::Report`] for
/// rich, annotated error context.
pub type Result<T> = std::result::Result<T, error_stack::Report<std::io::Error>>;

/// Checks a result value that is typically returned by any `io_uring_*` call
/// or taken from the [`rivio_liburing_sys::io_uring_cqe::res`] field.
/// If the result values indicates an error, it is translated into a [`std::io::Error`]
/// object and returned as [`Err`] variant.
#[inline]
fn check_io_error(result: std::ffi::c_int) -> Result<()> {
    ensure!(result >= 0, std::io::Error::from_raw_os_error(-result));
    Ok(())
}

/// Zero-sized type representing the absence of a control message buffer.
///
/// Use this as the `CmsgBuffer` associated type for [`SendMsgKind`](crate::op::SendMsgKind) /
/// [`RecvMsgKind`](crate::op::RecvMsgKind) implementations that do not carry control messages.
/// Analogous to [`NoSocketAddr`] for the address type parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoCmsg;

impl bytes::Buf for NoCmsg {
    fn remaining(&self) -> usize {
        0
    }

    fn chunk(&self) -> &[u8] {
        &[]
    }

    fn advance(&mut self, cnt: usize) {
        assert!(cnt == 0, "cannot advance NoCmsg");
    }
}

// SAFETY: `remaining_mut()` always returns 0, so `advance_mut` will never be called
// with a non-zero value.
unsafe impl bytes::BufMut for NoCmsg {
    fn remaining_mut(&self) -> usize {
        0
    }

    fn chunk_mut(&mut self) -> &mut bytes::buf::UninitSlice {
        // SAFETY: An empty slice is always valid.
        unsafe {
            bytes::buf::UninitSlice::from_raw_parts_mut(std::ptr::NonNull::dangling().as_ptr(), 0)
        }
    }

    unsafe fn advance_mut(&mut self, cnt: usize) {
        assert!(cnt == 0, "cannot advance NoCmsg");
    }
}

// SAFETY: NoCmsg has zero capacity. chunk() returns an empty slice with no backing memory.
unsafe impl crate::memory::StableBuf for NoCmsg {}
// SAFETY: NoCmsg has zero capacity. chunk_mut() returns a dangling empty slice — no allocation.
unsafe impl crate::memory::StableBufMut for NoCmsg {}

#[cfg(test)]
mod tests {
    pub mod utils;

    use super::*;

    #[rstest::rstest]
    #[case::success_zero(0, None)]
    #[case::success_positive(42, None)]
    #[case::not_found(-libc::ENOENT, Some(std::io::ErrorKind::NotFound))]
    #[test_log::test]
    fn test_check_io_error(#[case] result: i32, #[case] expected: Option<std::io::ErrorKind>) {
        let result = check_io_error(result).err().map(|err| {
            err.downcast_ref::<std::io::Error>()
                .expect("expected I/O error")
                .kind()
        });
        assert_eq!(result, expected);
    }
}
