use std::{fmt::Debug, pin::Pin};

use pin_project::pin_project;

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_close, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

/// Operation that closes a file descriptor.
///
/// Wraps the `close(2)` syscall via `io_uring`. On success, returns `()`.
/// The file descriptor is consumed during `prepare` and will be closed
/// asynchronously by the kernel.
#[pin_project]
#[derive(Debug)]
pub struct Close {
    fd: Option<Fd<'static>>,
}

impl Close {
    /// Creates a new close operation.
    ///
    /// - `fd`: the file descriptor to close. Ownership is transferred to this
    ///   operation and the descriptor is closed when the operation completes.
    pub fn new(fd: Fd<'static>) -> Self {
        Self { fd: Some(fd) }
    }
}

impl CheckedOp for Close {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(fd) = self.fd.as_ref() {
            write!(f, "close fd {fd}")
        } else {
            write!(f, "close fd <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Close
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd = this
            .fd
            .take()
            .expect("trying to prepare completed operation");
        let raw = fd.sqe_fd();

        tracing::debug!(raw, "Closing file descriptor");

        // SAFETY: ffi
        unsafe {
            io_uring_prep_close(sqe.as_sqe_ptr(), raw);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_close_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_prepare_issues_close() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut close = Close::new(fd);
        assert_eq!(close.op_code(), UringOperation::Close);
        assert_eq!(FormatDescription(&close).to_string(), "close fd 5");

        let mut close = Pin::new(&mut close);

        let context = io_uring_prep_close_context();
        context
            .expect()
            .once()
            .with(ptr_eq(sqe.as_sqe_ptr()), eq(5))
            .return_const(());

        close.as_mut().prepare(&mut sqe);
        context.checkpoint();
        assert_eq!(
            FormatDescription(close.as_ref().get_ref()).to_string(),
            "close fd <undefined>",
            "description should show <undefined> after fd was taken by prepare"
        );
        let mut cqe = Cqe::ZEROED;
        close.complete_ok(&mut cqe);
    }
}
