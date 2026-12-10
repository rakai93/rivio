use std::{fmt::Debug, pin::Pin, time::Duration};

use error_stack::ResultExt;

use crate::{
    Cqe, Result, Sqe, check_io_error,
    liburing::{__kernel_timespec, io_uring_prep_link_timeout},
    probe::UringOperation,
};

use super::{CheckedOp, FormatDescription, KernelResidual, TimeoutFlags};

/// A linked timeout that cancels the preceding operation in a chain if it
/// does not complete within the given duration.
///
/// Wraps `io_uring_prep_link_timeout`. This operation must be submitted as
/// the second entry in a linked pair (after the operation it guards).
///
/// Completion semantics:
/// - If the preceding op completes first, this op receives `-ECANCELED`.
/// - If the timeout fires first, this op receives `-ETIME` and the preceding
///   op is cancelled by the kernel.
///
/// Both `-ECANCELED` and `-ETIME` are treated as success by [`CheckedOp::check_io_error`]
/// because they represent normal control flow rather than failures.
#[derive(Debug)]
pub struct LinkTimeout {
    flags: TimeoutFlags,
    ts: __kernel_timespec,
}

impl LinkTimeout {
    /// Creates a new linked timeout operation.
    ///
    /// - `duration`: how long to wait before cancelling the preceding operation.
    /// - `flags`: controls the clock source and whether the time is absolute
    ///   (see [`TimeoutFlags`]).
    ///
    /// # Panics
    ///
    /// This method panics if the timeout's seconds portion cannot be represented
    /// as a signed 64-bit value.
    #[inline]
    pub fn new(duration: Duration, flags: TimeoutFlags) -> Self {
        Self {
            flags,
            ts: __kernel_timespec {
                tv_sec: duration.as_secs().try_into().expect("timeout too long"),
                tv_nsec: duration.subsec_nanos().into(),
            },
        }
    }
}

impl CheckedOp for LinkTimeout {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "issue a linked timeout")
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::LinkTimeout
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe) {
        let flags = self.flags.bits();
        let ts = &mut self.ts;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_link_timeout(sqe.as_sqe_ptr(), ts, flags);
        }
    }

    fn check_io_error(&self, cqe: &Cqe) -> Result<()> {
        if cqe.result == -libc::ETIME || cqe.result == -libc::ECANCELED {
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
        liburing::io_uring_prep_link_timeout_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_prepare() {
        let mut sqe = Sqe::ZEROED;
        let mut op = LinkTimeout::new(Duration::from_secs_f32(2.5), TimeoutFlags::empty());
        assert_eq!(op.op_code(), UringOperation::LinkTimeout);
        assert_eq!(op.ts.tv_sec, 2);
        assert_eq!(op.ts.tv_nsec, 500_000_000);
        assert_eq!(FormatDescription(&op).to_string(), "issue a linked timeout");

        let mut op = Pin::new(&mut op);
        let op_ptr = std::ptr::from_mut(&mut *op);

        let context = io_uring_prep_link_timeout_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                // SAFETY: op_ptr is derived from a live pinned reference
                ptr_eq(unsafe { addr_of_mut!((*op_ptr).ts) }),
                eq(TimeoutFlags::empty().bits()),
            )
            .return_const(());

        op.as_mut().prepare(&mut sqe);
        context.checkpoint();
    }

    #[rstest::rstest]
    #[case::success_zero(0, None)]
    #[case::success_positive(42, None)]
    #[case::success_etime(-libc::ETIME, None)]
    #[case::success_ecanceled(-libc::ECANCELED, None)]
    #[case::not_found(-libc::ENOENT, Some(std::io::ErrorKind::NotFound))]
    #[test_log::test]
    fn test_check_io_error(#[case] result: i32, #[case] expected: Option<std::io::ErrorKind>) {
        let op = LinkTimeout::new(Duration::from_secs(1), TimeoutFlags::empty());
        let mut cqe = Cqe::ZEROED;
        cqe.result = result;

        let result = op.check_io_error(&cqe).err().map(|err| {
            err.downcast_ref::<std::io::Error>()
                .expect("expected I/O error")
                .kind()
        });
        assert_eq!(result, expected);
    }
}
