use std::{fmt::Debug, pin::Pin};

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_ftruncate, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

/// Operation that truncates or extends a file to a specified length.
///
/// Wraps the `ftruncate(2)` syscall via `io_uring`. If the file is shorter than
/// `len`, it is extended with zero bytes. If it is longer, the excess data is
/// discarded. On success, returns `()`.
#[derive(Debug)]
pub struct Ftruncate {
    fd: Fd<'static>,
    len: u64,
}

impl Ftruncate {
    /// Creates a new ftruncate operation.
    ///
    /// - `fd`: the file descriptor to truncate.
    /// - `len`: the new file length in bytes.
    pub fn new(fd: Fd<'static>, len: u64) -> Self {
        Self { fd, len }
    }
}

impl CheckedOp for Ftruncate {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "truncate fd {} to {}", self.fd, self.len)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Ftruncate
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let fd = self.fd.sqe_fd();
        let len = self.len.try_into().expect("len out of range");

        // SAFETY: ffi
        unsafe {
            io_uring_prep_ftruncate(sqe.as_sqe_ptr(), fd, len);
        }
        if self.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        tracing::debug!(
            fd = self.fd.sqe_fd(),
            "Trucated file to length {}",
            self.len,
        );
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_ftruncate_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut ftrunc = Ftruncate::new(fd, 16);
        assert_eq!(ftrunc.op_code(), UringOperation::Ftruncate);
        assert_eq!(
            FormatDescription(&ftrunc).to_string(),
            "truncate fd 5 to 16"
        );

        let mut ftrunc = Pin::new(&mut ftrunc);

        let context = io_uring_prep_ftruncate_context();
        context
            .expect()
            .once()
            .with(ptr_eq(sqe.as_sqe_ptr()), eq(5), eq(16))
            .return_const(());

        ftrunc.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        ftrunc.complete_ok(&mut cqe);
    }
}
