use std::{fmt, pin::Pin};

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_tee, probe::UringOperation};

use super::{CheckedOp, KernelResidual, SpliceFlags};

/// Operation that duplicates data from one pipe into another without consuming
/// the source pipe's data (`tee(2)` via `io_uring`).
///
/// Both `fd_in` and `fd_out` must refer to pipes. The source pipe retains its
/// data after the operation, enabling fan-out patterns where a single data
/// stream is sent to multiple destinations.
///
/// The `Ok` result is the number of bytes actually duplicated (`u32`).
/// A short tee is not an error; the caller must retry to transfer
/// remaining data.
#[derive(Debug)]
pub struct Tee {
    fd_in: Fd<'static>,
    fd_out: Fd<'static>,
    nbytes: u32,
    flags: SpliceFlags,
}

impl Tee {
    /// Creates a new tee operation.
    ///
    /// - `fd_in`: source pipe (read end).
    /// - `fd_out`: destination pipe (write end).
    /// - `nbytes`: maximum number of bytes to duplicate.
    /// - `flags`: splice flags (e.g. [`SpliceFlags::NONBLOCK`]).
    pub fn new(fd_in: Fd<'static>, fd_out: Fd<'static>, nbytes: u32, flags: SpliceFlags) -> Self {
        Self {
            fd_in,
            fd_out,
            nbytes,
            flags,
        }
    }
}

impl CheckedOp for Tee {
    type Ok = u32;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "tee {} bytes from fd {} to fd {}",
            self.nbytes, self.fd_in, self.fd_out,
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Tee
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let fd_in = self.fd_in.sqe_fd();
        let fd_out = self.fd_out.sqe_fd();
        let nbytes = self.nbytes;
        let mut flags = self.flags;

        // If the input fd is a fixed file, communicate this via the splice flags
        // rather than the SQE flags (which only apply to the primary fd = fd_out).
        if self.fd_in.is_fixed() {
            flags |= SpliceFlags::FD_IN_FIXED;
        }

        // SAFETY: `sqe` is a valid SQE from the ring. `fd_in` and `fd_out` are
        // valid pipe file descriptors from our Fd abstraction. No buffer pointers
        // are involved — tee operates on kernel-internal pipe buffers.
        unsafe {
            io_uring_prep_tee(sqe.as_sqe_ptr(), fd_in, fd_out, nbytes, flags.bits());
        }
        if self.fd_out.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        // The result has been verified and thus is non-negative.
        #[allow(clippy::cast_sign_loss)] // verified by CheckedOpWrapper
        let bytes = cqe.result as u32;
        tracing::debug!(
            fd_in = self.fd_in.sqe_fd(),
            fd_out = self.fd_out.sqe_fd(),
            "Teed {bytes} bytes",
        );
        bytes
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{liburing::io_uring_prep_tee_context, op::FormatDescription, tests::utils::ptr_eq};

    use super::*;

    #[test_log::test]
    fn test_basic() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::from_into_raw_fd(3);
        let fd_out = Fd::from_into_raw_fd(7);
        let mut tee = Tee::new(fd_in, fd_out, 4096, SpliceFlags::default());
        assert_eq!(tee.op_code(), UringOperation::Tee);
        assert_eq!(
            FormatDescription(&tee).to_string(),
            "tee 4096 bytes from fd 3 to fd 7",
        );

        let mut tee = Pin::new(&mut tee);

        let context = io_uring_prep_tee_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(3),
                eq(7),
                eq(4096u32),
                eq(SpliceFlags::default().bits()),
            )
            .return_const(());

        tee.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4096;

        let bytes = tee.complete_ok(&mut cqe);
        assert_eq!(bytes, 4096, "should return the number of bytes teed");
    }

    #[test_log::test]
    fn test_with_flags() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::from_into_raw_fd(2);
        let fd_out = Fd::from_into_raw_fd(5);
        let flags = SpliceFlags::NONBLOCK;
        let mut tee = Tee::new(fd_in, fd_out, 8192, flags);

        let mut tee = Pin::new(&mut tee);

        let context = io_uring_prep_tee_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(2),
                eq(5),
                eq(8192u32),
                eq(flags.bits()),
            )
            .return_const(());

        tee.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 1024;

        let bytes = tee.complete_ok(&mut cqe);
        assert_eq!(bytes, 1024, "short tee returns actual bytes transferred");
    }

    #[test_log::test]
    fn test_fixed_fd_in() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::fixed(10);
        let fd_out = Fd::from_into_raw_fd(5);
        let mut tee = Tee::new(fd_in, fd_out, 512, SpliceFlags::default());

        let mut tee = Pin::new(&mut tee);

        let context = io_uring_prep_tee_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(10),
                eq(5),
                eq(512u32),
                eq(SpliceFlags::FD_IN_FIXED.bits()),
            )
            .return_const(());

        tee.as_mut().prepare(&mut sqe);
        context.checkpoint();

        assert!(
            !sqe.flags.contains(SqeFlags::FIXED_FILE),
            "FIXED_FILE flag should not be set when only fd_in is fixed"
        );
    }

    #[test_log::test]
    fn test_fixed_fd_out() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::from_into_raw_fd(3);
        let fd_out = Fd::fixed(8);
        let mut tee = Tee::new(fd_in, fd_out, 256, SpliceFlags::default());

        let mut tee = Pin::new(&mut tee);

        let context = io_uring_prep_tee_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(3),
                eq(8),
                eq(256u32),
                eq(SpliceFlags::default().bits()),
            )
            .return_const(());

        tee.as_mut().prepare(&mut sqe);
        context.checkpoint();

        assert!(
            sqe.flags.contains(SqeFlags::FIXED_FILE),
            "FIXED_FILE flag should be set when fd_out is fixed"
        );
    }
}
