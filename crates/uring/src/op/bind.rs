use std::pin::Pin;

use crate::{
    AsSocketAddr, Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_bind, probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Operation that binds a socket to a local address.
///
/// Wraps the `bind(2)` syscall via `io_uring`. On success, returns `()`.
/// After binding, call [`Listen`](crate::op::Listen) to start accepting
/// connections, or use the socket directly for sending/receiving.
#[derive(Debug)]
pub struct Bind<A> {
    fd: Fd<'static>,
    addr: Option<Box<A>>,
}

impl<A: AsSocketAddr> Bind<A> {
    /// Creates a new bind operation.
    ///
    /// - `fd`: the socket file descriptor to bind.
    /// - `addr`: the local address to bind to.
    #[inline]
    pub fn new(fd: Fd<'static>, addr: A) -> Self {
        Self {
            fd,
            addr: Some(Box::new(addr)),
        }
    }

    /// Returns the address to which the socket is bound.
    ///
    /// # Panics
    ///
    /// Panics if the address has already been extracted by [`take_kernel_residual`](CheckedOp::take_kernel_residual).
    #[inline]
    pub fn addr(&self) -> &A {
        self.addr.as_ref().expect("addr called after take")
    }
}

impl<A: AsSocketAddr> CheckedOp for Bind<A> {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let addr = self.addr.as_ref().expect("description called after take");
        write!(f, "bind socket {} to {}", self.fd, addr)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Bind
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.get_mut();
        let fd_val = this.fd.sqe_fd();
        let addr = this.addr.as_mut().expect("prepare called after take");
        let addr_ptr = std::ptr::from_mut(addr.as_mut()).cast();
        let addrlen = A::name_len();

        // SAFETY: ffi — addr lives in a Box whose address is stable until
        // the operation completes or take_kernel_residual extracts the Box.
        unsafe {
            io_uring_prep_bind(sqe.as_sqe_ptr(), fd_val, addr_ptr, addrlen);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        let addr = self.addr.as_ref().expect("complete_ok called after take");
        tracing::debug!(
            fd = self.fd.sqe_fd(),
            addr = %addr,
            "Socket bound",
        );
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let addr = self.get_mut().addr.take()?;
        Some(addr)
    }
}

#[cfg(test)]
mod tests {
    use std::{net::Ipv4Addr, path::Path};

    use mockall::predicate::eq;
    use rivio_liburing_sys::sockaddr;

    use crate::{
        Ipv4SocketAddr, UnixSocketAddr, liburing::io_uring_prep_bind_context,
        op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[rstest::rstest]
    #[case::ip_addr(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 42))]
    #[case::unix_socket(UnixSocketAddr::new(Path::new("/some/imaginary/path")).unwrap())]
    #[test_log::test]
    fn test_with_addr<A: AsSocketAddr + PartialEq>(#[case] addr: A) {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);

        let mut bind = Bind::new(fd, addr);
        assert_eq!(bind.op_code(), UringOperation::Bind);
        assert_eq!(*bind.addr(), addr);
        assert_eq!(
            FormatDescription(&bind).to_string(),
            format!("bind socket 5 to {addr}")
        );

        let mut bind = Pin::new(&mut bind);
        let addr_ptr: *mut sockaddr =
            std::ptr::from_mut(bind.as_mut().get_mut().addr.as_mut().unwrap().as_mut()).cast();

        let context = io_uring_prep_bind_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr_ptr),
                eq(A::name_len()),
            )
            .return_const(());

        bind.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        bind.as_mut().complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let fd = Fd::from_into_raw_fd(5);
        let mut bind = Bind::new(fd, Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 42));
        let residual = Pin::new(&mut bind).take_kernel_residual();
        assert!(residual.is_some(), "should extract addr as residual");
        let residual = Pin::new(&mut bind).take_kernel_residual();
        assert!(residual.is_none(), "addr already taken");
    }
}
