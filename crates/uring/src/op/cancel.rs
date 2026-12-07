use std::pin::Pin;

use error_stack::ResultExt;

use crate::{
    Cqe, OpKey, Result, Sqe, check_io_error, liburing::io_uring_prep_cancel, probe::UringOperation,
};

use super::{CheckedOp, FormatDescription, KernelResidual};

/// Operation that cancels a previously submitted `io_uring` operation.
///
/// Wraps `io_uring_prep_cancel`. The target operation is identified by its
/// slab index (stored as `user_data` in the original SQE). On success, returns
/// `()`. The result `-EALREADY` (meaning the target already completed before
/// the cancellation was processed) is also treated as success.
#[derive(Debug)]
pub struct Cancel {
    target_index: usize,
    flags: CancelFlags,
}

/// Flags for a [`Cancel`] operation, see the related [man page].
///
/// [man page]: https://www.man7.org/linux/man-pages/man3/io_uring_prep_cancel.3.html
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u32)]
pub enum CancelFlags {
    #[default]
    None = 0,
    All = rivio_liburing_sys::IORING_ASYNC_CANCEL_ALL,
    Fd = rivio_liburing_sys::IORING_ASYNC_CANCEL_FD,
    FdFixed = rivio_liburing_sys::IORING_ASYNC_CANCEL_FD_FIXED,
    Any = rivio_liburing_sys::IORING_ASYNC_CANCEL_ANY,
    UserData = rivio_liburing_sys::IORING_ASYNC_CANCEL_USERDATA,
    Op = rivio_liburing_sys::IORING_ASYNC_CANCEL_OP,
}

impl Cancel {
    /// Creates a new cancel request targeting the operation at the given slab index.
    ///
    /// The `target_index` must be the index returned by [`Uring::enqueue`] for the
    /// operation to cancel. This value was stored as `user_data` in the original SQE.
    ///
    /// [`Uring::enqueue`]: crate::uring::Uring::enqueue
    #[inline]
    pub fn new(target: OpKey, flags: CancelFlags) -> Self {
        Self {
            target_index: target.index(),
            flags,
        }
    }
}

impl CheckedOp for Cancel {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cancel operation at index {}", self.target_index)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::AsyncCancel
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let user_data = std::ptr::without_provenance_mut(self.target_index);
        let flags = self.flags as i32;

        // SAFETY: ffi — sqe is valid, user_data is the slab index encoded as a pointer
        // (matching what was stored in the target SQE during enqueue)
        unsafe {
            io_uring_prep_cancel(sqe.as_sqe_ptr(), user_data, flags);
        }
    }

    fn check_io_error(&self, cqe: &Cqe) -> Result<()> {
        if cqe.result == -libc::EALREADY {
            Ok(())
        } else {
            check_io_error(cqe.result)
                .attach_with(|| format!("failed to {}", FormatDescription(self)))
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use mockall::predicate::eq;

    use crate::{Sqe, liburing::io_uring_prep_cancel_context, tests::utils::ptr_eq};

    use super::*;

    #[test_log::test]
    fn test_cancel_with_index() {
        let mut sqe = Sqe::ZEROED;

        let target_index = OpKey::from_index(42);
        let mut cancel = Cancel::new(target_index, CancelFlags::default());
        assert_eq!(cancel.op_code(), UringOperation::AsyncCancel);
        assert_eq!(
            FormatDescription(&cancel).to_string(),
            "cancel operation at index 42"
        );

        let mut cancel = Pin::new(&mut cancel);

        let context = io_uring_prep_cancel_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                ptr_eq(std::ptr::without_provenance_mut(target_index.index())),
                eq(CancelFlags::default() as i32),
            )
            .return_const(());

        cancel.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cancel.complete_ok(&mut cqe);
    }

    #[rstest::rstest]
    #[case::success_zero(0, None)]
    #[case::success_positive(42, None)]
    #[case::success_cancelled(-libc::EALREADY, None)]
    #[case::not_found(-libc::ENOENT, Some(std::io::ErrorKind::NotFound))]
    #[test_log::test]
    fn test_check_io_error(#[case] result: i32, #[case] expected: Option<std::io::ErrorKind>) {
        let cancel = Cancel::new(OpKey::from_index(0), CancelFlags::default());
        let mut cqe = Cqe::ZEROED;
        cqe.result = result;

        let result = cancel.check_io_error(&cqe).err().map(|err| {
            err.downcast_ref::<std::io::Error>()
                .expect("expected I/O error")
                .kind()
        });
        assert_eq!(result, expected);
    }
}
