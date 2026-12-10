use std::{fmt::Debug, pin::Pin};

use pin_project::pin_project;

use crate::{Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_cmd_sock, probe::UringOperation};

use super::{CheckedOp, KernelResidual};

pub use crate::socket_types::{SocketOpt, SocketOptLevel, SocketOptValue};

/// Operation that sets a socket option via `io_uring`.
///
/// Wraps the `setsockopt(2)` syscall via `IORING_OP_URING_CMD` with
/// `SOCKET_URING_OP_SETSOCKOPT`. On success, returns `()`.
///
/// The option value is stored inline and must remain pinned for the
/// duration of the operation because the kernel reads it asynchronously.
/// The value type `V` must implement [`SocketOptValue`] which guarantees
/// pointer stability.
#[derive(Debug)]
#[pin_project]
pub struct SetSocketOpt<V: SocketOptValue> {
    fd: Fd<'static>,
    level: SocketOptLevel,
    optname: SocketOpt,
    value: V,
}

impl<V: SocketOptValue> SetSocketOpt<V> {
    /// Creates a new set-socket-option operation.
    ///
    /// - `fd`: the socket file descriptor.
    /// - `level`: the protocol level at which the option resides.
    /// - `optname`: the option to set.
    /// - `value`: the option value (integer, static byte slice, or custom type).
    #[inline]
    pub fn new(fd: Fd<'static>, level: SocketOptLevel, optname: SocketOpt, value: V) -> Self {
        Self {
            fd,
            level,
            optname,
            value,
        }
    }
}

impl<V: SocketOptValue> CheckedOp for SetSocketOpt<V> {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "set socket option {:?} on socket {}",
            self.optname, self.fd
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::UringCmd
    }

    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd = this.fd.sqe_fd();
        let level = this.level.as_raw();
        let optname = this.optname.as_raw();
        let optval = this.value.as_opt_ptr().cast_mut();
        let optlen = this.value.opt_len();

        // SAFETY: ffi — optval points into the pinned struct (or static memory)
        // and remains valid until the operation completes.
        unsafe {
            io_uring_prep_cmd_sock(
                sqe.as_sqe_ptr(),
                rivio_liburing_sys::io_uring_socket_op_SOCKET_URING_OP_SETSOCKOPT as i32,
                fd,
                level,
                optname,
                optval,
                optlen,
            );
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        tracing::debug!(
            fd = self.fd.sqe_fd(),
            level = ?self.level,
            optname = ?self.optname,
            "Socket option set",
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
        liburing::io_uring_prep_cmd_sock_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[rstest::rstest]
    #[case::reuse_port(SocketOptLevel::Socket, SocketOpt::ReusePort, "ReusePort")]
    #[case::reuse_addr(SocketOptLevel::Socket, SocketOpt::ReuseAddr, "ReuseAddr")]
    #[case::tcp_nodelay(SocketOptLevel::Tcp, SocketOpt::TcpNoDelay, "TcpNoDelay")]
    #[test_log::test]
    fn test(
        #[case] level: SocketOptLevel,
        #[case] optname: SocketOpt,
        #[case] opt_desc: &'static str,
    ) {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(7);

        let mut op = SetSocketOpt::new(fd, level, optname, 1);
        assert_eq!(op.op_code(), UringOperation::UringCmd);
        assert_eq!(
            FormatDescription(&op).to_string(),
            format!("set socket option {opt_desc} on socket 7"),
        );

        let mut op = Pin::new(&mut op);
        let value_ptr = (&raw const op.value)
            .cast_mut()
            .cast::<std::os::raw::c_void>();

        let context = io_uring_prep_cmd_sock_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                #[allow(clippy::cast_possible_wrap)]
                eq(rivio_liburing_sys::io_uring_socket_op_SOCKET_URING_OP_SETSOCKOPT as i32),
                eq(7),
                eq(level.as_raw()),
                eq(optname.as_raw()),
                ptr_eq(value_ptr),
                eq(4),
            )
            .return_const(());

        op.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        op.complete_ok(&mut cqe);
    }
}
