use std::{mem::MaybeUninit, pin::Pin};

use crate::{
    AsSocketAddr, Cqe, Sqe, SqeFlags, fd::Fd, liburing::io_uring_prep_cmd_getsockname,
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Heap-allocated result buffer for [`GetSockName`].
///
/// Both fields are passed as write targets to the kernel, so they must be
/// heap-allocated to allow extraction in [`CheckedOp::take_kernel_residual`].
#[derive(Debug)]
struct GetSockNameResult<A> {
    addr: MaybeUninit<A>,
    len: u32,
}

/// Operation that queries the local address bound to a socket via `io_uring`.
///
/// Wraps `getsockname(2)` via `IORING_OP_URING_CMD` with
/// `SOCKET_URING_OP_GETSOCKNAME`. On success, returns the socket address
/// that the kernel has bound to the socket.
///
/// This is the async equivalent of `libc::getsockname` and is useful after
/// binding a socket to port 0 (ephemeral port), where the kernel assigns
/// the actual port number.
///
/// # Examples
///
/// ```rust,no_run
/// # use rivio_uring::{Uring, Ipv4SocketAddr, fd::Fd, op::{GetSockName, CheckedOpWrapper}};
/// # let mut ring = Uring::builder().build().unwrap();
/// # let fd = Fd::from_into_raw_fd(3);
/// let op = GetSockName::<Ipv4SocketAddr>::new(fd);
/// let op_ref = ring.enqueue(CheckedOpWrapper::new(op)).unwrap();
/// ring.submit_and_wait(1).unwrap();
/// ring.poll();
/// let addr = op_ref.pin().take_result().unwrap();
/// println!("Bound to port {}", addr.port().unwrap());
/// ```
#[derive(derive_more::Debug)]
pub struct GetSockName<A> {
    fd: Fd<'static>,
    #[debug(skip)]
    result: Option<Box<GetSockNameResult<A>>>,
}

impl<A: AsSocketAddr> GetSockName<A> {
    /// Creates a new getsockname operation.
    ///
    /// - `fd`: the socket file descriptor to query.
    #[inline]
    pub fn new(fd: Fd<'static>) -> Self {
        Self {
            fd,
            result: Some(Box::new(GetSockNameResult {
                addr: MaybeUninit::uninit(),
                len: A::name_len(),
            })),
        }
    }
}

impl<A: AsSocketAddr> CheckedOp for GetSockName<A> {
    type Ok = A;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "query local address of socket {}", self.fd)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::UringCmd
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.get_mut();
        let fd_val = this.fd.sqe_fd();
        let result = this.result.as_mut().expect("prepare called after take");
        let addr = result.addr.as_mut_ptr().cast();
        let addrlen = std::ptr::from_mut(&mut result.len).cast();

        // SAFETY: `addr` points into the heap-allocated result box and has
        // size/alignment of `sockaddr` (guaranteed by AsSocketAddr). `addrlen`
        // points to a u32 that the kernel updates with the actual address length.
        // Both remain valid until the operation completes (or the residual is
        // extracted and kept alive in the cancelled slab slot). `peer=0` means
        // local address (getsockname), not peer address (getpeername).
        unsafe {
            io_uring_prep_cmd_getsockname(sqe.as_sqe_ptr(), fd_val, addr, addrlen, 0);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        let this = self.get_mut();
        let mut result = this.result.take().expect("complete_ok called after take");
        let len = result.len;
        tracing::debug!(fd = this.fd.sqe_fd(), "Queried local socket address");
        // SAFETY: The operation completed successfully, meaning the kernel has
        // filled `result.addr` with a valid socket address of `result.len` bytes.
        *unsafe { A::assume_init_mut(&mut result.addr, len) }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let result = self.get_mut().result.take()?;
        Some(result)
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use mockall::predicate::eq;

    use crate::{
        Ipv4SocketAddr, liburing::io_uring_prep_cmd_getsockname_context, op::FormatDescription,
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_prepare_calls_ffi_with_correct_args() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(7);

        let mut op = GetSockName::<Ipv4SocketAddr>::new(fd);
        assert_eq!(op.op_code(), UringOperation::UringCmd);
        assert_eq!(
            FormatDescription(&op).to_string(),
            "query local address of socket 7",
        );

        let mut op = Pin::new(&mut op);
        let result = op.as_mut().get_mut().result.as_mut().unwrap();
        let addr_ptr = result.addr.as_mut_ptr().cast();
        let addrlen_ptr = std::ptr::from_mut(&mut result.len).cast();

        let context = io_uring_prep_cmd_getsockname_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(7),
                ptr_eq(addr_ptr),
                ptr_eq(addrlen_ptr),
                eq(0),
            )
            .return_const(());

        op.as_mut().prepare(&mut sqe);
        context.checkpoint();
    }

    #[test_log::test]
    fn test_complete_ok_extracts_address() {
        let fd = Fd::from_into_raw_fd(7);
        let mut op = GetSockName::<Ipv4SocketAddr>::new(fd);
        let mut op = Pin::new(&mut op);

        // Simulate the kernel writing an address into the result slot.
        let expected_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 8080);
        let result = op.as_mut().get_mut().result.as_mut().unwrap();
        // SAFETY: We're writing a valid Ipv4SocketAddr into the MaybeUninit slot,
        // simulating what the kernel would do during the operation.
        unsafe {
            result.addr.as_mut_ptr().write(expected_addr);
        }

        let mut cqe = Cqe::ZEROED;
        let result = op.as_mut().complete_ok(&mut cqe);
        assert_eq!(
            result, expected_addr,
            "complete_ok should return the address written by the kernel"
        );
    }

    #[test_log::test]
    fn test_fixed_file_flag_is_set() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::fixed(7);

        let mut op = GetSockName::<Ipv4SocketAddr>::new(fd);
        let mut op = Pin::new(&mut op);

        let context = io_uring_prep_cmd_getsockname_context();
        context.expect().return_const(());

        op.as_mut().prepare(&mut sqe);
        context.checkpoint();

        assert!(
            sqe.flags.contains(SqeFlags::FIXED_FILE),
            "FIXED_FILE flag should be set when fd is fixed"
        );
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let fd = Fd::from_into_raw_fd(7);
        let mut op = GetSockName::<Ipv4SocketAddr>::new(fd);
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_some(), "should extract result as residual");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_none(), "result already taken");
    }
}
