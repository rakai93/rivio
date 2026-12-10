use std::{fmt::Debug, pin::Pin};

use bitflags::bitflags;

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_fallocate, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

/// Operation that pre-allocates or manipulates disk space for a file.
///
/// Wraps the `fallocate(2)` syscall via `io_uring`. Depending on the
/// [`FallocateMode`] flags, this can allocate space, punch holes, collapse
/// ranges, or zero-fill ranges. On success, returns `()`.
#[derive(Debug)]
pub struct Fallocate {
    fd: Fd<'static>,
    mode: FallocateMode,
    offset: u64,
    len: u64,
}

bitflags! {
    /// Flags for an [`Fallocate`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/fallocate.2.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct FallocateMode: i32 {
        const KEEP_SIZE = libc::FALLOC_FL_KEEP_SIZE;
        const PUNCH_HOLE = libc::FALLOC_FL_PUNCH_HOLE;
        const COLLAPSE_RANGE = libc::FALLOC_FL_COLLAPSE_RANGE;
        const ZERO_RANGE = libc::FALLOC_FL_ZERO_RANGE;
        const INSERT_RANGE = libc::FALLOC_FL_INSERT_RANGE;
        const UNSHARE_RANGE = libc::FALLOC_FL_UNSHARE_RANGE;
    }
}

impl Fallocate {
    /// Creates a new fallocate operation.
    ///
    /// - `fd`: the file descriptor to operate on.
    /// - `mode`: allocation mode flags (e.g. [`FallocateMode::KEEP_SIZE`],
    ///   [`FallocateMode::PUNCH_HOLE`]).
    /// - `offset`: byte offset within the file at which the operation begins.
    /// - `len`: number of bytes to operate on.
    pub fn new(fd: Fd<'static>, mode: FallocateMode, offset: u64, len: u64) -> Self {
        Self {
            fd,
            mode,
            offset,
            len,
        }
    }
}

impl CheckedOp for Fallocate {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "allocate {} bytes at offset {} in fd {}",
            self.len, self.offset, self.fd
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Fallocate
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let fd = self.fd.sqe_fd();
        let mode = self.mode.bits();
        let offset = self.offset;
        let len = self.len;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_fallocate(sqe.as_sqe_ptr(), fd, mode, offset, len);
        }
        if self.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        tracing::debug!(
            fd = self.fd.sqe_fd(),
            mode = ?self.mode,
            "Allocated {} bytes at offset {}",
            self.len, self.offset,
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
        liburing::io_uring_prep_fallocate_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut falloc = Fallocate::new(fd, FallocateMode::default(), 0, 16);
        assert_eq!(falloc.op_code(), UringOperation::Fallocate);
        assert_eq!(
            FormatDescription(&falloc).to_string(),
            "allocate 16 bytes at offset 0 in fd 5"
        );

        let mut falloc = Pin::new(&mut falloc);

        let context = io_uring_prep_fallocate_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                eq(FallocateMode::default().bits()),
                eq(0),
                eq(16),
            )
            .return_const(());

        falloc.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        falloc.complete_ok(&mut cqe);
    }
}
