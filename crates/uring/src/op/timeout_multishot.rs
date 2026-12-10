use std::{fmt::Debug, pin::Pin, time::Duration};

use error_stack::ResultExt;

use crate::{
    Cqe, Result, Sqe, check_io_error,
    liburing::{__kernel_timespec, io_uring_prep_timeout},
    probe::UringOperation,
};

use super::{CheckedMultishotOp, CheckedOp, FormatDescription, KernelResidual, TimeoutFlags};

/// Required flags that are always OR'd in by [`MultishotTimeout::prepare`].
const REQUIRED_FLAGS: TimeoutFlags = TimeoutFlags::ETIME_SUCCESS.union(TimeoutFlags::MULTISHOT);

/// A multishot timeout operation that fires repeatedly at a fixed interval.
///
/// Wraps `io_uring_prep_timeout` with at least
/// `IORING_TIMEOUT_MULTISHOT | IORING_TIMEOUT_ETIME_SUCCESS` flags. Unlike
/// [`Timeout`](super::Timeout), this operation remains active after each
/// completion, producing one CQE per interval tick without requiring a new SQE
/// submission.
///
/// Additional flags (e.g. [`TimeoutFlags::BOOTTIME`] or [`TimeoutFlags::ABS`])
/// and a completion count can be specified through the constructor.
///
/// Requires kernel 6.0+. On each completion, returns `()`.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use rivio_uring::op::{MultishotTimeout, TimeoutFlags};
///
/// // Simple periodic timer using the default monotonic clock.
/// let _timer = MultishotTimeout::from_period(Duration::from_secs(1));
///
/// // Timer using CLOCK_BOOTTIME (survives suspend/resume).
/// let _timer = MultishotTimeout::new(
///     Duration::from_secs(5),
///     0,
///     TimeoutFlags::BOOTTIME,
/// );
/// ```
#[derive(Debug)]
pub struct MultishotTimeout {
    count: u32,
    flags: TimeoutFlags,
    ts: __kernel_timespec,
}

impl MultishotTimeout {
    /// Creates a new multishot timeout with full control over flags and
    /// completion count.
    ///
    /// The `MULTISHOT` and `ETIME_SUCCESS` flags are always applied
    /// automatically — you do not need to include them in `flags`.
    ///
    /// - `period`: how long to wait between each tick (or an absolute deadline
    ///   if [`TimeoutFlags::ABS`] is set).
    /// - `count`: number of completions to wait for before each tick fires;
    ///   pass `0` to fire purely on the timer.
    /// - `flags`: additional flags (e.g. [`TimeoutFlags::BOOTTIME`],
    ///   [`TimeoutFlags::ABS`]).
    ///
    /// # Panics
    ///
    /// Panics if the duration's seconds portion cannot be represented as a signed 64-bit value.
    #[inline]
    pub fn new(period: Duration, count: u32, flags: TimeoutFlags) -> Self {
        Self {
            count,
            flags,
            ts: __kernel_timespec {
                tv_sec: period.as_secs().try_into().expect("timeout too long"),
                tv_nsec: period.subsec_nanos().into(),
            },
        }
    }

    /// Creates a new multishot timeout that fires every `period`.
    ///
    /// Uses the default monotonic clock, relative time, and a completion count
    /// of 0 (fire purely on the timer).
    ///
    /// # Panics
    ///
    /// Panics if the duration's seconds portion cannot be represented as a signed 64-bit value.
    #[inline]
    pub fn from_period(period: Duration) -> Self {
        Self::new(period, 0, TimeoutFlags::empty())
    }
}

impl CheckedOp for MultishotTimeout {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "issue a multishot timeout")
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Timeout
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe) {
        let count = self.count;
        let flags = (self.flags | REQUIRED_FLAGS).bits();
        let ts = &mut self.ts;

        // SAFETY: `sqe` is a valid SQE. `ts` points to a valid `__kernel_timespec`
        // that remains pinned for the operation's lifetime. Flags always include
        // ETIME_SUCCESS and MULTISHOT for periodic delivery.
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

impl CheckedMultishotOp for MultishotTimeout {}

#[cfg(test)]
mod tests {
    use std::{pin::pin, ptr::addr_of_mut};

    use mockall::predicate::eq;

    use crate::{
        Cqe, CqeFlags,
        liburing::io_uring_prep_timeout_context,
        op::{CheckedMultishotOpWrapper, CheckedOpState, FormatDescription, Op, TimeoutFlags},
        probe::UringOperation,
    };

    use super::*;

    #[test_log::test]
    fn test_from_period_stores_period() {
        let timeout = MultishotTimeout::from_period(Duration::from_secs_f32(2.5));
        assert_eq!(timeout.ts.tv_sec, 2, "seconds should be 2");
        assert_eq!(
            timeout.ts.tv_nsec, 500_000_000,
            "nanoseconds should be 500_000_000"
        );
        assert_eq!(timeout.count, 0, "default count should be 0");
        assert_eq!(
            timeout.flags,
            TimeoutFlags::empty(),
            "default flags should be empty"
        );
    }

    #[test_log::test]
    fn test_new_stores_all_fields() {
        let timeout = MultishotTimeout::new(Duration::from_millis(500), 3, TimeoutFlags::BOOTTIME);
        assert_eq!(timeout.ts.tv_sec, 0, "seconds should be 0");
        assert_eq!(
            timeout.ts.tv_nsec, 500_000_000,
            "nanoseconds should be 500_000_000"
        );
        assert_eq!(timeout.count, 3, "count should be stored");
        assert_eq!(
            timeout.flags,
            TimeoutFlags::BOOTTIME,
            "flags should be stored"
        );
    }

    #[test_log::test]
    fn test_op_code_is_timeout() {
        let timeout = MultishotTimeout::from_period(Duration::from_millis(100));
        assert_eq!(
            timeout.op_code(),
            UringOperation::Timeout,
            "op_code should be Timeout"
        );
    }

    #[test_log::test]
    fn test_description() {
        let timeout = MultishotTimeout::from_period(Duration::from_millis(100));
        assert_eq!(
            FormatDescription(&timeout).to_string(),
            "issue a multishot timeout"
        );
    }

    #[test_log::test]
    fn test_prepare_passes_required_flags() {
        let mut sqe = Sqe::ZEROED;
        let mut timeout = pin!(MultishotTimeout::from_period(Duration::from_secs(1)));
        let op_ptr = std::ptr::from_mut(&mut *timeout);

        let context = io_uring_prep_timeout_context();
        context
            .expect()
            .once()
            .with(
                crate::tests::utils::ptr_eq(sqe.as_sqe_ptr()),
                // SAFETY: op_ptr is derived from a live pinned reference
                crate::tests::utils::ptr_eq(unsafe { addr_of_mut!((*op_ptr).ts) }),
                eq(0),
                eq(REQUIRED_FLAGS.bits()),
            )
            .return_const(());

        timeout.as_mut().prepare(&mut sqe);
        context.checkpoint();
    }

    #[test_log::test]
    fn test_prepare_merges_user_flags() {
        let mut sqe = Sqe::ZEROED;
        let mut timeout = pin!(MultishotTimeout::new(
            Duration::from_secs(1),
            5,
            TimeoutFlags::BOOTTIME
        ));
        let op_ptr = std::ptr::from_mut(&mut *timeout);

        let expected_flags = (TimeoutFlags::BOOTTIME | REQUIRED_FLAGS).bits();

        let context = io_uring_prep_timeout_context();
        context
            .expect()
            .once()
            .with(
                crate::tests::utils::ptr_eq(sqe.as_sqe_ptr()),
                // SAFETY: op_ptr is derived from a live pinned reference
                crate::tests::utils::ptr_eq(unsafe { addr_of_mut!((*op_ptr).ts) }),
                eq(5),
                eq(expected_flags),
            )
            .return_const(());

        timeout.as_mut().prepare(&mut sqe);
        context.checkpoint();
    }

    #[rstest::rstest]
    #[case::success_timeout(-libc::ETIME, None)]
    #[case::success_zero(0, None)]
    #[case::error_not_found(-libc::ENOENT, Some(std::io::ErrorKind::NotFound))]
    #[test_log::test]
    fn test_check_io_error(#[case] result: i32, #[case] expected: Option<std::io::ErrorKind>) {
        let timeout = MultishotTimeout::from_period(Duration::from_millis(100));
        let mut cqe = Cqe::ZEROED;
        cqe.result = result;

        let result = timeout.check_io_error(&cqe).err().map(|err| {
            err.downcast_ref::<std::io::Error>()
                .expect("expected I/O error")
                .kind()
        });
        assert_eq!(result, expected);
    }

    #[test_log::test]
    fn test_complete_ok_returns_unit() {
        let mut timeout = pin!(MultishotTimeout::from_period(Duration::from_millis(100)));
        let mut cqe = Cqe::ZEROED;
        timeout.as_mut().complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_multishot_wrapper_stays_submitted_with_more_flag() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(
            MultishotTimeout::from_period(Duration::from_secs(1))
        ));
        let mut sqe = Sqe::ZEROED;

        let context = io_uring_prep_timeout_context();
        context.expect().once().return_const(());

        // SAFETY: no kernel access in mock
        unsafe { op.as_mut().prepare(&mut sqe) };
        assert_eq!(op.state(), CheckedOpState::Submitted);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = -libc::ETIME;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: no kernel access in mock
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "MORE flag means the operation stays active"
        );

        // Pop the result
        let result = op.as_mut().pop_result();
        assert!(
            result.unwrap().is_some(),
            "should have a queued result from the CQE"
        );
    }

    #[test_log::test]
    fn test_multishot_wrapper_completes_without_more_flag() {
        let mut op = pin!(CheckedMultishotOpWrapper::new(
            MultishotTimeout::from_period(Duration::from_secs(1))
        ));
        let mut sqe = Sqe::ZEROED;

        let context = io_uring_prep_timeout_context();
        context.expect().once().return_const(());

        // SAFETY: no kernel access in mock
        unsafe { op.as_mut().prepare(&mut sqe) };
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = -libc::ETIME;
        // No MORE flag — final CQE
        // SAFETY: no kernel access in mock
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Completed,
            "without MORE flag the operation should complete"
        );
    }
}
