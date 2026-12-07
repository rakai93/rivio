use std::{fmt::Debug, pin::Pin, time::Duration};

use bitflags::bitflags;
use error_stack::ResultExt;

use crate::{
    Cqe, Result, Sqe, check_io_error,
    liburing::{__kernel_timespec, io_uring_prep_timeout},
    probe::UringOperation,
};

use super::{CheckedOp, FormatDescription, KernelResidual};

/// Operation that fires a timeout after a given duration or completion count.
///
/// Wraps `io_uring_prep_timeout`. The operation completes with `()` either
/// when the specified duration elapses (`-ETIME` is treated as success) or
/// when `count` other completions have occurred, whichever comes first.
///
/// Use [`TimeoutFlags`] to control absolute vs. relative time and the clock
/// source used.
#[derive(Debug)]
pub struct Timeout {
    count: u32,
    flags: TimeoutFlags,
    ts: __kernel_timespec,
}

impl Timeout {
    /// Creates a new timeout operation.
    ///
    /// - `duration`: how long to wait before the timeout fires.
    /// - `count`: number of completions to wait for before firing; pass `0`
    ///   to fire purely on the timer.
    /// - `flags`: controls the clock source and whether the time is absolute
    ///   (see [`TimeoutFlags`]).
    ///
    /// # Panics
    ///
    /// This method panics if the timeout's seconds portion cannot be represented
    /// as a signed 64-bit value.
    #[inline]
    pub fn new(duration: Duration, count: u32, flags: TimeoutFlags) -> Self {
        Self {
            count,
            flags,
            ts: __kernel_timespec {
                tv_sec: duration.as_secs().try_into().expect("timeout too long"),
                tv_nsec: duration.subsec_nanos().into(),
            },
        }
    }
}

bitflags! {
    /// Flags for timeout operations, see the related [man page].
    ///
    /// Multiple flags can be combined with `|`. For example, to use the boottime
    /// clock and treat `-ETIME` as success:
    ///
    /// ```
    /// use rivio_uring::op::TimeoutFlags;
    ///
    /// let flags = TimeoutFlags::BOOTTIME | TimeoutFlags::ETIME_SUCCESS;
    /// ```
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man3/io_uring_prep_timeout.3.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct TimeoutFlags: u32 {
        /// Interpret the timeout as an absolute value (a deadline) rather than
        /// a relative duration.
        const ABS = rivio_liburing_sys::IORING_TIMEOUT_ABS;
        /// Use `CLOCK_BOOTTIME` instead of `CLOCK_MONOTONIC`.
        const BOOTTIME = rivio_liburing_sys::IORING_TIMEOUT_BOOTTIME;
        /// Use `CLOCK_REALTIME` instead of `CLOCK_MONOTONIC`.
        const REALTIME = rivio_liburing_sys::IORING_TIMEOUT_REALTIME;
        /// Treat an `-ETIME` completion as success rather than an error.
        const ETIME_SUCCESS = rivio_liburing_sys::IORING_TIMEOUT_ETIME_SUCCESS;
        /// Make the timeout multishot — the kernel rearms the timer
        /// automatically after each completion. Requires kernel 6.0+.
        const MULTISHOT = rivio_liburing_sys::IORING_TIMEOUT_MULTISHOT;
        /// Update an existing timeout's deadline instead of removing it.
        /// Used by [`TimeoutUpdate`](super::TimeoutUpdate). Requires kernel 5.11+.
        const UPDATE = rivio_liburing_sys::IORING_TIMEOUT_UPDATE;
    }
}

impl CheckedOp for Timeout {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "issue a timeout")
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Timeout
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe) {
        let count = self.count;
        let flags = self.flags.bits();
        let ts = &mut self.ts;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_timeout(sqe.as_sqe_ptr(), ts, count, flags);
        }
    }

    fn check_io_error(&self, cqe: &Cqe) -> Result<()> {
        if cqe.result == -libc::ETIME {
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
    use std::ptr::addr_of_mut;

    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_timeout_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test() {
        let mut sqe = Sqe::ZEROED;
        let mut timeout =
            Timeout::new(Duration::from_secs_f32(3.5), 0, TimeoutFlags::ETIME_SUCCESS);
        assert_eq!(timeout.op_code(), UringOperation::Timeout);
        assert_eq!(timeout.ts.tv_sec, 3);
        assert_eq!(timeout.ts.tv_nsec, 500_000_000);
        assert_eq!(FormatDescription(&timeout).to_string(), "issue a timeout");

        let mut timeout = Pin::new(&mut timeout);
        let op_ptr = std::ptr::from_mut(&mut *timeout);

        let context = io_uring_prep_timeout_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                // SAFETY: op_ptr is derived from a live pinned reference, so addr_of_mut! safely computes field addresses
                ptr_eq(unsafe { addr_of_mut!((*op_ptr).ts) }),
                eq(0),
                eq(TimeoutFlags::ETIME_SUCCESS.bits()),
            )
            .return_const(());

        timeout.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        timeout.complete_ok(&mut cqe);
    }

    #[rstest::rstest]
    #[case::success_zero(0, None)]
    #[case::success_positive(42, None)]
    #[case::success_timeout(-libc::ETIME, None)]
    #[case::not_found(-libc::ENOENT, Some(std::io::ErrorKind::NotFound))]
    #[test_log::test]
    fn test_check_io_error(#[case] result: i32, #[case] expected: Option<std::io::ErrorKind>) {
        let timeout = Timeout::new(Duration::from_secs_f32(3.5), 0, TimeoutFlags::ETIME_SUCCESS);
        let mut cqe = Cqe::ZEROED;
        cqe.result = result;

        let result = timeout.check_io_error(&cqe).err().map(|err| {
            err.downcast_ref::<std::io::Error>()
                .expect("expected I/O error")
                .kind()
        });
        assert_eq!(result, expected);
    }
}
