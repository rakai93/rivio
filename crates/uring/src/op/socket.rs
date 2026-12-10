use std::{fmt::Debug, os::fd::FromRawFd, pin::Pin};

use crate::{
    Cqe, Sqe,
    fd::Fd,
    liburing::io_uring_prep_socket,
    probe::UringOperation,
    socket_types::{SocketDomain, SocketType},
};

use super::{CheckedOp, KernelResidual};

/// Operation that creates a socket.
///
/// Wraps the `socket(2)` syscall via `io_uring`. On success, returns a new
/// [`Fd`](crate::fd::Fd) owning the created socket file descriptor.
#[derive(Debug)]
pub struct Socket {
    domain: SocketDomain,
    r#type: SocketType,
    protocol: i32,
    flags: u32,
}

impl Socket {
    /// Creates a new socket operation.
    ///
    /// - `domain`: the address family (e.g. [`SocketDomain::Inet`]).
    /// - `type`: the socket type (e.g. [`SocketType::STREAM`]). May include
    ///   modifier flags like [`SocketType::CLOEXEC`] and [`SocketType::NONBLOCK`].
    /// - `protocol`: the protocol to use; `0` selects the default protocol for
    ///   the given domain and type.
    /// - `flags`: additional `io_uring` socket creation flags; pass `0` for the
    ///   common case.
    #[inline]
    pub fn new(domain: SocketDomain, r#type: SocketType, protocol: i32, flags: u32) -> Self {
        Self {
            domain,
            r#type,
            protocol,
            flags,
        }
    }
}

impl CheckedOp for Socket {
    type Ok = Fd<'static>;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "create a socket of domain {:?}", self.domain)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Socket
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let domain = self.domain as i32;
        let type_ = self.r#type.bits();
        let protocol = self.protocol;
        let flags = self.flags;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_socket(sqe.as_sqe_ptr(), domain, type_, protocol, flags);
        }
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let fd = cqe.result;
        tracing::debug!(
            domain = ?self.domain,
            type = ?self.r#type,
            fd,
            "Created socket"
        );
        // SAFETY: We just opened the file descriptor and own it.
        // TODO: In a future optimization, new fds could be installed directly
        // into fixed file slots via IORING_FILE_INDEX_ALLOC.
        unsafe { Fd::from_raw_fd(fd) }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::IntoRawFd;

    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_socket_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[rstest::rstest]
    #[case::inet(SocketDomain::Inet, "Inet")]
    #[case::unix(SocketDomain::Unix, "Unix")]
    #[test_log::test]
    fn test(#[case] domain: SocketDomain, #[case] desc: &'static str) {
        let mut sqe = Sqe::ZEROED;
        let mut socket = Socket::new(domain, SocketType::STREAM, 0, 0);
        assert_eq!(socket.op_code(), UringOperation::Socket);
        assert_eq!(
            FormatDescription(&socket).to_string(),
            format!("create a socket of domain {desc}"),
        );

        let mut socket = Pin::new(&mut socket);

        let context = io_uring_prep_socket_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(domain as i32),
                eq(SocketType::STREAM.bits()),
                eq(0),
                eq(0),
            )
            .return_const(());

        socket.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 6;
        let fd = socket.complete_ok(&mut cqe);
        assert_eq!(fd.into_raw_fd(), 6);
    }
}
