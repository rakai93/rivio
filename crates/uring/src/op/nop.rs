use std::pin::Pin;

use crate::{Cqe, Sqe, liburing::io_uring_prep_nop, op::CheckedMultishotOp, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

/// No-op operation that does nothing.
///
/// Submits an `IORING_OP_NOP` SQE that completes immediately with `()`.
/// Useful for testing, flushing the submission ring, or as a synchronization
/// point between other operations.
#[derive(Default, Debug)]
pub struct Nop;

impl CheckedOp for Nop {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "do nothing")
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Nop
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // SAFETY: ffi
        unsafe {
            io_uring_prep_nop(sqe.as_sqe_ptr());
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

// This is not possible using `io_uring`, but there is technically no reason to not do it.
// Having this marked as multishot op allows tests to use it as such.
impl CheckedMultishotOp for Nop {}

#[cfg(test)]
mod tests {
    use crate::{liburing::io_uring_prep_nop_context, op::FormatDescription, tests::utils::ptr_eq};

    use super::*;

    #[test_log::test]
    fn test() {
        let mut sqe = Sqe::ZEROED;
        let mut nop = Nop;
        assert_eq!(nop.op_code(), UringOperation::Nop);
        assert_eq!(FormatDescription(&nop).to_string(), "do nothing");

        let mut nop = Pin::new(&mut nop);

        let context = io_uring_prep_nop_context();
        context
            .expect()
            .once()
            .with(ptr_eq(sqe.as_sqe_ptr()))
            .return_const(());

        nop.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        nop.complete_ok(&mut cqe);
    }
}
