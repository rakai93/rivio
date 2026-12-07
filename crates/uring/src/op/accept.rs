use std::{mem::MaybeUninit, os::fd::FromRawFd, pin::Pin};

use bitflags::bitflags;
use pin_project::pin_project;

use crate::{
    AsSocketAddr, Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_accept, probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Heap-allocated output buffers for the accept operation.
///
/// The kernel writes the peer address and address length here.
#[derive(Debug)]
pub(crate) struct AcceptResult<A> {
    pub(crate) addr: MaybeUninit<A>,
    pub(crate) len: u32,
}

/// Operation that accepts a new connection on a listening socket.
///
/// Wraps the `accept4(2)` syscall via `io_uring`. The generic parameter `A`
/// controls whether the peer's address is captured on completion:
/// - [`NoSocketAddr`](crate::NoSocketAddr): no address is captured.
/// - Any concrete address type (e.g. [`Ipv4SocketAddr`](crate::Ipv4SocketAddr)):
///   the kernel fills in the peer address.
///
/// On success, returns `(Fd<'static>, A)` — the newly accepted file
/// descriptor and the peer's socket address.
///
/// For continuously accepting multiple connections without re-submitting the
/// operation, use [`AcceptMultishot`](crate::op::AcceptMultishot) instead.
#[derive(derive_more::Debug)]
#[pin_project]
pub struct Accept<A> {
    fd: Fd<'static>,
    flags: AcceptFlags,
    #[debug(skip)]
    result: Option<Box<AcceptResult<A>>>,
}

bitflags! {
    /// Flags for an [`Accept`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/accept.2.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct AcceptFlags: i32 {
        const NON_BLOCKING = libc::SOCK_NONBLOCK;
        const CLOEXEC = libc::SOCK_CLOEXEC;
    }
}

impl<A: AsSocketAddr> Accept<A> {
    /// Creates a new accept operation.
    ///
    /// - `fd`: the listening socket file descriptor.
    /// - `flags`: flags passed to `accept4(2)` (e.g. [`AcceptFlags::CLOEXEC`]).
    #[inline]
    pub fn new(fd: Fd<'static>, flags: AcceptFlags) -> Self {
        Self {
            fd,
            flags,
            result: Some(Box::new(AcceptResult {
                addr: MaybeUninit::uninit(),
                len: A::name_len(),
            })),
        }
    }
}

impl<A: AsSocketAddr> CheckedOp for Accept<A> {
    type Ok = (Fd<'static>, A);
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "accept a connection from socket {}", self.fd)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Accept
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd = this.fd.sqe_fd();
        let flags = this.flags.bits();
        let result = this
            .result
            .as_mut()
            .expect("result must be present during prepare");
        let addr = result.addr.as_mut_ptr().cast();
        let addrlen = &mut result.len;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_accept(sqe.as_sqe_ptr(), fd, addr, addrlen, flags);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        // SAFETY: The result has been checked for errors, so it must be a new valid file descriptor
        let new_fd = unsafe { Fd::from_raw_fd(cqe.result) };
        tracing::debug!(
            fd = this.fd.sqe_fd(),
            new_fd = new_fd.sqe_fd(),
            "Accepted new connection"
        );

        let mut result = this
            .result
            .take()
            .expect("result must be present during complete_ok");
        // SAFETY: The operation fills `result.addr` with the peer connection information
        let addr = *unsafe { A::assume_init_mut(&mut result.addr, result.len) };
        (new_fd, addr)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let result = self.project().result.take()?;
        Some(result)
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use std::{net::Ipv4Addr, os::fd::IntoRawFd, ptr::addr_of_mut};

    use mockall::predicate::eq;

    use crate::{
        Ipv4SocketAddr, NoSocketAddr, liburing::io_uring_prep_accept_context,
        op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_without_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);

        let mut accept = Accept::<NoSocketAddr>::new(fd, AcceptFlags::CLOEXEC);
        assert_eq!(accept.op_code(), UringOperation::Accept);
        assert_eq!(
            FormatDescription(&accept).to_string(),
            "accept a connection from socket 5"
        );

        let mut accept = Pin::new(&mut accept);
        let result_ptr = std::ptr::from_mut::<AcceptResult<NoSocketAddr>>(
            accept.result.as_mut().unwrap().as_mut(),
        );

        let context = io_uring_prep_accept_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                // SAFETY: result_ptr points to a live heap allocation
                ptr_eq(unsafe { addr_of_mut!((*result_ptr).addr).cast() }),
                // SAFETY: result_ptr points to a live heap allocation
                ptr_eq(unsafe { addr_of_mut!((*result_ptr).len) }),
                eq(AcceptFlags::CLOEXEC.bits()),
            )
            .return_const(());

        accept.as_mut().prepare(&mut sqe);
        context.checkpoint();

        accept.result.as_mut().unwrap().len = 0;

        let mut cqe = Cqe::ZEROED;
        cqe.result = 6;

        let (new_fd, _) = accept.complete_ok(&mut cqe);
        let new_fd = new_fd.into_raw_fd();
        assert_eq!(new_fd, 6);
    }

    #[test_log::test]
    fn test_with_ip_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);

        let mut accept = Accept::<Ipv4SocketAddr>::new(fd, AcceptFlags::CLOEXEC);
        assert_eq!(accept.op_code(), UringOperation::Accept);

        let mut accept = Pin::new(&mut accept);
        let result_ptr = std::ptr::from_mut::<AcceptResult<Ipv4SocketAddr>>(
            accept.result.as_mut().unwrap().as_mut(),
        );

        let context = io_uring_prep_accept_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                // SAFETY: result_ptr points to a live heap allocation
                ptr_eq(unsafe { addr_of_mut!((*result_ptr).addr).cast() }),
                // SAFETY: result_ptr points to a live heap allocation
                ptr_eq(unsafe { addr_of_mut!((*result_ptr).len) }),
                eq(AcceptFlags::CLOEXEC.bits()),
            )
            .return_const(());

        accept.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let result = accept.result.as_mut().unwrap();
        result.addr = MaybeUninit::new(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 42));
        result.len = std::mem::size_of::<Ipv4SocketAddr>() as u32;

        let mut cqe = Cqe::ZEROED;
        cqe.result = 6;

        let (new_fd, addr) = accept.complete_ok(&mut cqe);
        let new_fd = new_fd.into_raw_fd();
        assert_eq!(new_fd, 6);
        assert_eq!(addr, Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 42));
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let fd = Fd::from_into_raw_fd(5);
        let mut accept = Accept::<NoSocketAddr>::new(fd, AcceptFlags::CLOEXEC);
        let mut accept = Pin::new(&mut accept);

        let residual = accept.as_mut().take_kernel_residual();
        assert!(residual.is_some());

        let residual = accept.as_mut().take_kernel_residual();
        assert!(residual.is_none());
    }
}
