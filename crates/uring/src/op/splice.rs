use std::{fmt, pin::Pin};

use bitflags::bitflags;

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_splice, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

bitflags! {
    /// Flags for a [`Splice`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/splice.2.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct SpliceFlags: u32 {
        /// Attempt to move pages instead of copying.
        const MOVE = libc::SPLICE_F_MOVE;
        /// Do not block on I/O.
        const NONBLOCK = libc::SPLICE_F_NONBLOCK;
        /// Indicate that more data will follow in a subsequent splice call.
        const MORE = libc::SPLICE_F_MORE;
        /// The input file descriptor is a fixed file registered with `io_uring`.
        const FD_IN_FIXED = 1 << 31;
    }
}

/// Operation that transfers data between two file descriptors without copying
/// between kernel and user space (`splice(2)` via `io_uring`).
///
/// At least one of `fd_in` or `fd_out` must refer to a pipe. This operation
/// is the building block for implementing zero-copy `sendfile`-style transfers:
/// splice from a file into a pipe, then from the pipe into a socket.
///
/// The `Ok` result is the number of bytes actually transferred (`u32`).
/// A short splice is not an error; the caller must retry to transfer
/// remaining data.
#[derive(Debug)]
pub struct Splice {
    fd_in: Fd<'static>,
    off_in: i64,
    fd_out: Fd<'static>,
    off_out: i64,
    nbytes: u32,
    flags: SpliceFlags,
}

impl Splice {
    /// Creates a new splice operation.
    ///
    /// - `fd_in`: source file descriptor (file or pipe read end).
    /// - `off_in`: offset in `fd_in` to read from, or `-1` to use the current
    ///   file position. Must be `-1` when `fd_in` is a pipe.
    /// - `fd_out`: destination file descriptor (socket or pipe write end).
    /// - `off_out`: offset in `fd_out` to write to, or `-1` to use the current
    ///   file position. Must be `-1` when `fd_out` is a pipe.
    /// - `nbytes`: maximum number of bytes to transfer.
    /// - `flags`: splice flags (e.g. [`SpliceFlags::MORE`]).
    pub fn new(
        fd_in: Fd<'static>,
        off_in: i64,
        fd_out: Fd<'static>,
        off_out: i64,
        nbytes: u32,
        flags: SpliceFlags,
    ) -> Self {
        Self {
            fd_in,
            off_in,
            fd_out,
            off_out,
            nbytes,
            flags,
        }
    }
}

impl CheckedOp for Splice {
    type Ok = u32;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "splice {} bytes from fd {} (off={}) to fd {} (off={})",
            self.nbytes, self.fd_in, self.off_in, self.fd_out, self.off_out,
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Splice
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let fd_in = self.fd_in.sqe_fd();
        let off_in = self.off_in;
        let fd_out = self.fd_out.sqe_fd();
        let off_out = self.off_out;
        let nbytes = self.nbytes;
        let mut flags = self.flags;

        // If the input fd is a fixed file, communicate this via the splice flags
        // rather than the SQE flags (which only apply to the primary fd = fd_out).
        if self.fd_in.is_fixed() {
            flags |= SpliceFlags::FD_IN_FIXED;
        }

        // SAFETY: `sqe` is a valid SQE from the ring. `fd_in` and `fd_out` are
        // valid file descriptors from our Fd abstraction. No buffer pointers are
        // involved — splice operates on kernel-internal pipe buffers.
        unsafe {
            io_uring_prep_splice(
                sqe.as_sqe_ptr(),
                fd_in,
                off_in,
                fd_out,
                off_out,
                nbytes,
                flags.bits(),
            );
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
            "Spliced {bytes} bytes",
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

    use crate::{
        liburing::io_uring_prep_splice_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_basic() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::from_into_raw_fd(3);
        let fd_out = Fd::from_into_raw_fd(7);
        let mut splice = Splice::new(fd_in, 0, fd_out, -1, 4096, SpliceFlags::default());
        assert_eq!(splice.op_code(), UringOperation::Splice);
        assert_eq!(
            FormatDescription(&splice).to_string(),
            "splice 4096 bytes from fd 3 (off=0) to fd 7 (off=-1)",
        );

        let mut splice = Pin::new(&mut splice);

        let context = io_uring_prep_splice_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(3),
                eq(0i64),
                eq(7),
                eq(-1i64),
                eq(4096u32),
                eq(SpliceFlags::default().bits()),
            )
            .return_const(());

        splice.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4096;

        let bytes = splice.complete_ok(&mut cqe);
        assert_eq!(bytes, 4096, "should return the number of bytes spliced");
    }

    #[test_log::test]
    fn test_with_flags() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::from_into_raw_fd(2);
        let fd_out = Fd::from_into_raw_fd(5);
        let flags = SpliceFlags::MORE | SpliceFlags::NONBLOCK;
        let mut splice = Splice::new(fd_in, 100, fd_out, -1, 8192, flags);

        let mut splice = Pin::new(&mut splice);

        let context = io_uring_prep_splice_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(2),
                eq(100i64),
                eq(5),
                eq(-1i64),
                eq(8192u32),
                eq(flags.bits()),
            )
            .return_const(());

        splice.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 1024;

        let bytes = splice.complete_ok(&mut cqe);
        assert_eq!(bytes, 1024, "short splice returns actual bytes transferred");
    }

    #[test_log::test]
    fn test_fixed_fd_in() {
        let mut sqe = Sqe::ZEROED;
        let fd_in = Fd::fixed(10);
        let fd_out = Fd::from_into_raw_fd(5);
        let mut splice = Splice::new(fd_in, 0, fd_out, -1, 512, SpliceFlags::default());

        let mut splice = Pin::new(&mut splice);

        let context = io_uring_prep_splice_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(10),
                eq(0i64),
                eq(5),
                eq(-1i64),
                eq(512u32),
                eq(SpliceFlags::FD_IN_FIXED.bits()),
            )
            .return_const(());

        splice.as_mut().prepare(&mut sqe);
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
        let mut splice = Splice::new(fd_in, 0, fd_out, -1, 256, SpliceFlags::default());

        let mut splice = Pin::new(&mut splice);

        let context = io_uring_prep_splice_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(3),
                eq(0i64),
                eq(8),
                eq(-1i64),
                eq(256u32),
                eq(SpliceFlags::default().bits()),
            )
            .return_const(());

        splice.as_mut().prepare(&mut sqe);
        context.checkpoint();

        assert!(
            sqe.flags.contains(SqeFlags::FIXED_FILE),
            "FIXED_FILE flag should be set when fd_out is fixed"
        );
    }
}
