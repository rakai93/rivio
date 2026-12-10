use std::{fmt::Debug, pin::Pin, time::Duration};

use error_stack::ResultExt;

use crate::{
    Cqe, OpKey, Result, Sqe, check_io_error,
    liburing::{__kernel_timespec, io_uring_prep_timeout_update},
    probe::UringOperation,
};

use super::{CheckedOp, FormatDescription, KernelResidual, timeout::TimeoutFlags};

/// Operation that atomically updates the deadline of an in-flight timeout.
///
/// Wraps `io_uring_prep_timeout_update`. The target timeout is identified by its
/// slab index (stored as `user_data` in the original SQE). On success the target
/// timeout's deadline is replaced with the new duration; on failure (e.g. the
/// target already fired) the CQE carries a negative errno.
///
/// Requires kernel 5.11+. Uses [`UringOperation::TimeoutRemove`] with the
/// [`TimeoutFlags::UPDATE`] flag to distinguish from a plain timeout removal.
#[derive(Debug)]
pub struct TimeoutUpdate {
    target_index: usize,
    flags: TimeoutFlags,
    ts: __kernel_timespec,
}

impl TimeoutUpdate {
    /// Creates a new timeout-update request targeting the timeout at the given
    /// slab index.
    ///
    /// - `target`: the [`OpKey`] returned when the original timeout was enqueued.
    /// - `duration`: the new relative duration for the timeout.
    /// - `flags`: additional [`TimeoutFlags`]; [`TimeoutFlags::UPDATE`] is always
    ///   OR'd in automatically.
    ///
    /// # Panics
    ///
    /// Panics if the duration's seconds portion cannot be represented as a signed
    /// 64-bit value.
    #[inline]
    pub fn new(target: OpKey, duration: Duration, flags: TimeoutFlags) -> Self {
        Self {
            target_index: target.index(),
            flags: flags | TimeoutFlags::UPDATE,
            ts: __kernel_timespec {
                tv_sec: duration.as_secs().try_into().expect("timeout too long"),
                tv_nsec: duration.subsec_nanos().into(),
            },
        }
    }
}

impl CheckedOp for TimeoutUpdate {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "update timeout at index {}", self.target_index)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::TimeoutRemove
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe) {
        let target_user_data = self.target_index as u64;
        let flags = self.flags.bits();
        let ts = &mut self.ts;

        // SAFETY: ffi — sqe is valid, ts points to our pinned timespec, and
        // target_user_data is the slab index that was stored as user_data in
        // the original timeout SQE.
        unsafe {
            io_uring_prep_timeout_update(sqe.as_sqe_ptr(), ts, target_user_data, flags);
        }
    }

    fn check_io_error(&self, cqe: &Cqe) -> Result<()> {
        check_io_error(cqe.result).attach_with(|| format!("failed to {}", FormatDescription(self)))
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
        liburing::io_uring_prep_timeout_update_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_prepare() {
        let mut sqe = Sqe::ZEROED;
        let target = OpKey::from_index(7);
        let mut update = TimeoutUpdate::new(
            target,
            Duration::from_millis(500),
            TimeoutFlags::ETIME_SUCCESS,
        );
        assert_eq!(update.op_code(), UringOperation::TimeoutRemove);
        assert_eq!(update.ts.tv_sec, 0);
        assert_eq!(update.ts.tv_nsec, 500_000_000);
        assert_eq!(
            FormatDescription(&update).to_string(),
            "update timeout at index 7"
        );

        let mut update = Pin::new(&mut update);
        let op_ptr = std::ptr::from_mut(&mut *update);

        let context = io_uring_prep_timeout_update_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                // SAFETY: op_ptr is derived from a live pinned reference
                ptr_eq(unsafe { addr_of_mut!((*op_ptr).ts) }),
                eq(target.index() as u64),
                eq((TimeoutFlags::ETIME_SUCCESS | TimeoutFlags::UPDATE).bits()),
            )
            .return_const(());

        update.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        update.complete_ok(&mut cqe);
    }

    #[rstest::rstest]
    #[case::success_zero(0, None)]
    #[case::success_positive(1, None)]
    #[case::not_found(-libc::ENOENT, Some(std::io::ErrorKind::NotFound))]
    #[case::busy(-libc::EBUSY, Some(std::io::ErrorKind::ResourceBusy))]
    #[test_log::test]
    fn test_check_io_error(#[case] result: i32, #[case] expected: Option<std::io::ErrorKind>) {
        let update = TimeoutUpdate::new(
            OpKey::from_index(0),
            Duration::from_secs(1),
            TimeoutFlags::ETIME_SUCCESS,
        );
        let mut cqe = Cqe::ZEROED;
        cqe.result = result;

        let result = update.check_io_error(&cqe).err().map(|err| {
            err.downcast_ref::<std::io::Error>()
                .expect("expected I/O error")
                .kind()
        });
        assert_eq!(result, expected);
    }
}
