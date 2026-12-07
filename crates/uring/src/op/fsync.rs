use std::{
    fmt::Debug,
    ops::{Bound, RangeBounds},
    pin::Pin,
};

use bitflags::bitflags;

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_fsync, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

/// Operation that flushes file data and metadata to storage.
///
/// Wraps the `fsync(2)` / `fdatasync(2)` syscall via `io_uring`. When
/// [`FsyncFlags::DATA_SYNC`] is set, only data (and metadata needed to retrieve
/// it) is synced, equivalent to `fdatasync`. On success, returns `()`.
///
/// If start or end of `range` is set, only that byte range of the file is
/// synced. An unbounded start is treated as offset 0 (beginning of file) and
/// an unbounded end means sync until end of file.
#[derive(Debug)]
pub struct Fsync<R: RangeBounds<u64>> {
    fd: Fd<'static>,
    flags: FsyncFlags,
    range: R,
}

bitflags! {
    /// Flags for an [`Fsync`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages//man3/io_uring_prep_fsync.3.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct FsyncFlags: u32 {
        const DATA_SYNC = rivio_liburing_sys::IORING_FSYNC_DATASYNC;
    }
}

impl<R: RangeBounds<u64>> Fsync<R> {
    /// Creates a new fsync operation.
    ///
    /// - `fd`: the file descriptor to sync.
    /// - `flags`: controls whether a full fsync or datasync is performed.
    /// - `range`: the byte range to sync; use `..` to sync the entire file.
    pub fn new(fd: Fd<'static>, flags: FsyncFlags, range: R) -> Self {
        Self { fd, flags, range }
    }
}

impl<R: RangeBounds<u64> + Debug + 'static> CheckedOp for Fsync<R> {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sync fd {}", self.fd)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Fsync
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let fd = self.fd.sqe_fd();
        let flags = self.flags.bits();
        let off = match self.range.start_bound() {
            Bound::Included(x) => *x,
            Bound::Unbounded => 0,
            Bound::Excluded(x) => *x + 1,
        };
        let end = match self.range.end_bound() {
            Bound::Included(x) => *x + 1,
            Bound::Excluded(x) => *x,
            // end == off means len = 0 which tells io_uring to sync until eof
            Bound::Unbounded => off,
        };
        let len = (end - off).try_into().expect("range length too long");

        // SAFETY: ffi
        unsafe {
            io_uring_prep_fsync(sqe.as_sqe_ptr(), fd, flags);
        }
        if self.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
        sqe.off = off;
        sqe.len = len;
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
        liburing::io_uring_prep_fsync_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[derive(Debug)]
    struct RangeBothEndsExcluded(u64, u64);

    impl std::ops::RangeBounds<u64> for RangeBothEndsExcluded {
        fn start_bound(&self) -> Bound<&u64> {
            Bound::Excluded(&self.0)
        }

        fn end_bound(&self) -> Bound<&u64> {
            Bound::Excluded(&self.1)
        }
    }

    #[rstest::rstest]
    #[case::full(.., 0, 0)]
    #[case::range_to(..10, 0, 10)]
    #[case::range_to_inclusive(..=10, 0, 11)]
    #[case::range_from(20.., 20, 0)]
    #[case::range_from_exclusive(RangeBothEndsExcluded(10, 20), 11, 9)]
    #[case::bounded(20..30, 20, 10)]
    #[case::bounded_inclusive(20..=30, 20, 11)]
    #[test_log::test]
    fn test<R: RangeBounds<u64> + Debug + Unpin + 'static>(
        #[case] range: R,
        #[case] off: u64,
        #[case] len: u32,
    ) {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut fsync = Fsync::new(fd, FsyncFlags::default(), range);
        assert_eq!(fsync.op_code(), UringOperation::Fsync);
        assert_eq!(FormatDescription(&fsync).to_string(), "sync fd 5");

        let mut fsync = Pin::new(&mut fsync);

        let context = io_uring_prep_fsync_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                eq(FsyncFlags::default().bits()),
            )
            .return_const(());

        fsync.as_mut().prepare(&mut sqe);
        context.checkpoint();
        assert_eq!(sqe.off, off);
        assert_eq!(sqe.len, len);

        let mut cqe = Cqe::ZEROED;
        fsync.complete_ok(&mut cqe);
    }
}
