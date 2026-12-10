use std::pin::Pin;

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_listen, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

/// Operation that puts a socket into passive listening mode.
///
/// Wraps the `listen(2)` syscall via `io_uring`. On success, returns `()`.
/// After this operation completes, the socket is ready to accept incoming
/// connections via [`Accept`](crate::op::Accept) or
/// [`AcceptMultishot`](crate::op::AcceptMultishot).
#[derive(Debug)]
pub struct Listen {
    fd: Fd<'static>,
    backlog: i32,
}

impl Listen {
    /// Creates a new listen operation.
    ///
    /// - `fd`: the bound socket file descriptor to put into listening mode.
    /// - `backlog`: the maximum number of pending connections that the kernel
    ///   will queue before refusing new ones.
    #[inline]
    pub fn new(fd: Fd<'static>, backlog: i32) -> Self {
        Self { fd, backlog }
    }
}

impl CheckedOp for Listen {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "listen on socket {}", self.fd)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Listen
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let fd = self.fd.sqe_fd();
        let backlog = self.backlog;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_listen(sqe.as_sqe_ptr(), fd, backlog);
        }
        if self.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        tracing::debug!(fd = self.fd.sqe_fd(), "Socket listening");
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_listen_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut listen = Listen::new(fd, 32);
        assert_eq!(listen.op_code(), UringOperation::Listen);
        assert_eq!(FormatDescription(&listen).to_string(), "listen on socket 5");

        let mut listen = Pin::new(&mut listen);

        let context = io_uring_prep_listen_context();
        context
            .expect()
            .once()
            .with(ptr_eq(sqe.as_sqe_ptr()), eq(5), eq(32))
            .return_const(());

        listen.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        listen.complete_ok(&mut cqe);
    }
}
