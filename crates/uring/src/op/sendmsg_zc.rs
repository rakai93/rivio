use std::fmt;
use std::pin::Pin;

use bytes::Buf;
use pin_project::pin_project;

use crate::{
    AsSocketAddr, Cqe, Result, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_sendmsg_zc, iovec},
    probe::UringOperation,
};

pub use super::sendmsg::SendMsgFlags;
use super::{CheckedOp, KernelResidual, SendMsgKind, sendmsg::PreparedSendMsg};

/// Operation that sends a message on a socket without copying into kernel
/// space (zero-copy sendmsg).
///
/// Wraps `IORING_OP_SENDMSG_ZC` via `io_uring_prep_sendmsg_zc`. The kernel
/// pins the user-space buffer pages and transmits directly from them.
///
/// This operation produces **two CQEs**:
/// 1. A result CQE with the number of bytes sent and the [`CqeFlags::MORE`] flag.
/// 2. A notification CQE (with [`CqeFlags::NOTIF`]) indicating the buffer is safe
///    to reuse.
///
/// The two-phase completion is handled internally via
/// [`CheckedOp::complete_intermediate`]: the first CQE stashes the byte count,
/// and [`CheckedOp::complete_ok`] (called on the notification CQE) advances the
/// buffer and returns the final result.
///
/// Requires kernel 6.0+.
///
/// [`CqeFlags::MORE`]: crate::CqeFlags::MORE
/// [`CqeFlags::NOTIF`]: crate::CqeFlags::NOTIF
#[derive(derive_more::Debug)]
#[pin_project]
pub struct SendMsgZc<K: SendMsgKind> {
    fd: Fd<'static>,
    #[pin]
    kind: K,
    #[debug(skip)]
    prepared: Option<Box<PreparedSendMsg>>,
    flags: SendMsgFlags,
    bytes_sent: u64,
}

impl<K: SendMsgKind> SendMsgZc<K> {
    /// Creates a new zero-copy send-message operation.
    ///
    /// - `fd`: the socket file descriptor to send on.
    /// - `kind`: the send-message kind that owns the buffer, address, and
    ///   control message data.
    /// - `flags`: flags passed to `sendmsg(2)` (e.g. [`SendMsgFlags::NO_SIGNAL`]).
    pub fn new(fd: Fd<'static>, kind: K, flags: SendMsgFlags) -> Self {
        Self {
            fd,
            kind,
            prepared: None,
            flags,
            bytes_sent: 0,
        }
    }

    /// Unwraps the inner send-message kind object.
    #[inline]
    pub fn into_kind(self) -> K {
        self.kind
    }
}

impl<K: SendMsgKind> CheckedOp for SendMsgZc<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> K {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sendmsg_zc on socket {}: ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::SendMsgZc
    }

    #[allow(clippy::cast_possible_truncation)]
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let mut this = self.project();
        let fd_val = this.fd.sqe_fd();

        // Collect iovecs from Kind (copies from inline storage into heap Vec)
        let iovec_slice = this.kind.as_mut().iovecs();
        let iovecs: Vec<iovec> = iovec_slice.to_vec();

        // Build the prepared header on the heap so the SQE pointer is stable
        let mut prepared = Box::new(PreparedSendMsg {
            // SAFETY: msghdr is a plain C struct (no drop glue), zeroing is valid
            hdr: unsafe { std::mem::zeroed() },
            iovecs,
        });

        // msg_iov points to the Vec's heap buffer (stable address)
        prepared.hdr.msg_iov = prepared.iovecs.as_mut_ptr();
        prepared.hdr.msg_iovlen = prepared.iovecs.len();

        // Address — points into Box<A> in SendMsgSpec (heap-stable)
        if let Some(addr) = this.kind.as_ref().get_ref().addr() {
            prepared.hdr.msg_name = std::ptr::from_ref(addr).cast_mut().cast();
            prepared.hdr.msg_namelen = K::Addr::name_len();
        }

        // Cmsg — points into the cmsg buffer's chunk (heap-backed)
        if let Some(buffer) = this.kind.as_mut().cmsg_buffer() {
            let chunk = buffer.chunk();
            prepared.hdr.msg_control = chunk.as_ptr().cast_mut().cast();
            prepared.hdr.msg_controllen = chunk.len();
        }

        let flags = this.flags.bits();
        #[allow(clippy::cast_sign_loss)]
        // SendMsgFlags::bits() values are non-negative MSG_* constants
        // SAFETY: `sqe` is a valid SQE from the ring. `fd_val` is a valid socket fd
        // from our Fd abstraction. `prepared.hdr` points to a fully-initialized msghdr
        // whose msg_iov, msg_name, and msg_control reference heap-stable memory (Box
        // and Vec allocations). The Box lives until the operation completes or
        // `take_kernel_residual` extracts it on cancellation.
        unsafe {
            io_uring_prep_sendmsg_zc(sqe.as_sqe_ptr(), fd_val, &raw mut prepared.hdr, flags as _);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }

        *this.prepared = Some(prepared);
    }

    fn complete_intermediate(self: Pin<&mut Self>, cqe: &mut Cqe) -> Result<()> {
        self.as_ref().check_io_error(cqe)?;
        let this = self.project();
        *this.bytes_sent = u64::try_from(cqe.result).expect("bytes_sent overflows u64");
        Ok(())
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        this.kind.complete(*this.bytes_sent)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.project();
        let prepared = this.prepared.take();
        let kind_residual = this.kind.take_kernel_residual();
        if prepared.is_none() && kind_residual.is_none() {
            return None;
        }
        Some(Box::new((prepared, kind_residual)))
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
mod tests {
    use std::net::Ipv4Addr;
    use std::pin::pin;

    use mockall::predicate::{always, eq};

    use crate::{
        CqeFlags, Ipv4SocketAddr,
        liburing::io_uring_prep_sendmsg_zc_context,
        op::{
            CheckedOpState, CheckedOpWrapper, FormatDescription, Op, SendMsgKind, using_buf_iovec,
        },
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_prepare_passes_correct_args() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(7);
        let data = &b"hello"[..];
        let mut op = pin!(SendMsgZc::new(
            fd,
            using_buf_iovec(data),
            SendMsgFlags::NO_SIGNAL,
        ));
        assert_eq!(op.op_code(), UringOperation::SendMsgZc);
        assert_eq!(
            FormatDescription(&*op).to_string(),
            format!("sendmsg_zc on socket 7: from buffer {:p}", data.as_ptr()),
        );

        let context = io_uring_prep_sendmsg_zc_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(7),
                always(),
                eq(SendMsgFlags::NO_SIGNAL.bits().cast_unsigned()),
            )
            .return_const(());

        op.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let prepared = op.prepared.as_ref().expect("prepared should be set");
        assert!(!prepared.hdr.msg_iov.is_null());
        assert_eq!(prepared.hdr.msg_iovlen, 1);
        assert_eq!(prepared.hdr.msg_name, std::ptr::null_mut());
        assert_eq!(prepared.hdr.msg_namelen, 0);
        assert_eq!(prepared.hdr.msg_control, std::ptr::null_mut());
        assert_eq!(prepared.hdr.msg_controllen, 0);
    }

    #[test_log::test]
    fn test_two_phase_completion() {
        let mut op = pin!(CheckedOpWrapper::new(SendMsgZc::new(
            Fd::from_into_raw_fd(5),
            using_buf_iovec(&b"world"[..]),
            SendMsgFlags::default(),
        )));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_sendmsg_zc_context();
        context.expect().once().return_const(());
        // SAFETY: mock
        unsafe { op.as_mut().prepare(&mut sqe) };
        context.checkpoint();

        // First CQE: bytes sent with MORE flag
        let mut cqe = Cqe::ZEROED;
        cqe.result = 5;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: mock
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(
            op.state(),
            CheckedOpState::Submitted,
            "should stay submitted after intermediate CQE"
        );

        // Second CQE: notification (buffer safe to reuse)
        let mut cqe = Cqe::ZEROED;
        cqe.flags.insert(CqeFlags::NOTIF);
        // SAFETY: mock
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        let (remaining, written) = op.take_result().expect("should succeed");
        assert!(remaining.is_empty(), "all bytes should be consumed");
        assert_eq!(written, 5);
    }

    #[test_log::test]
    fn test_partial_send() {
        let mut op = pin!(CheckedOpWrapper::new(SendMsgZc::new(
            Fd::from_into_raw_fd(5),
            using_buf_iovec(&b"hello world"[..]),
            SendMsgFlags::default(),
        )));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_sendmsg_zc_context();
        context.expect().once().return_const(());
        // SAFETY: mock
        unsafe { op.as_mut().prepare(&mut sqe) };
        context.checkpoint();

        // Partial send: only 5 of 11 bytes
        let mut cqe = Cqe::ZEROED;
        cqe.result = 5;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: mock
        unsafe { op.as_mut().complete(&mut cqe) };

        let mut cqe = Cqe::ZEROED;
        cqe.flags.insert(CqeFlags::NOTIF);
        // SAFETY: mock
        unsafe { op.as_mut().complete(&mut cqe) };

        let (remaining, written) = op.take_result().expect("should succeed");
        assert_eq!(remaining, b" world");
        assert_eq!(written, 5);
    }

    #[test_log::test]
    fn test_intermediate_error_propagates() {
        let mut op = pin!(CheckedOpWrapper::new(SendMsgZc::new(
            Fd::from_into_raw_fd(5),
            using_buf_iovec(&b"data"[..]),
            SendMsgFlags::default(),
        )));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_sendmsg_zc_context();
        context.expect().once().return_const(());
        // SAFETY: mock
        unsafe { op.as_mut().prepare(&mut sqe) };
        context.checkpoint();

        // Intermediate CQE with error
        let mut cqe = Cqe::ZEROED;
        cqe.result = -libc::ECONNRESET;
        cqe.flags.insert(CqeFlags::MORE);
        // SAFETY: mock
        unsafe { op.as_mut().complete(&mut cqe) };
        assert_eq!(op.state(), CheckedOpState::Completed);

        let err = op.take_result().expect_err("should be an error");
        let io_err = err
            .error
            .downcast_ref::<std::io::Error>()
            .expect("expected I/O error");
        assert_eq!(io_err.raw_os_error(), Some(libc::ECONNRESET));
    }

    #[test_log::test]
    fn test_recover_returns_kind() {
        let mut op = pin!(SendMsgZc::new(
            Fd::from_into_raw_fd(5),
            using_buf_iovec(&b"data"[..]),
            SendMsgFlags::default(),
        ));
        let recovered = op.as_mut().recover();
        assert_eq!(SendMsgKind::remaining(&recovered), 4);
    }

    #[test_log::test]
    fn test_with_address() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"hello"[..];
        let dest = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 8080);
        let kind = using_buf_iovec(data).to_address(dest);
        let mut op = pin!(SendMsgZc::new(fd, kind, SendMsgFlags::default()));

        let context = io_uring_prep_sendmsg_zc_context();
        context.expect().once().return_const(());
        op.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let prepared = op.prepared.as_ref().expect("prepared should be set");
        assert_ne!(prepared.hdr.msg_name, std::ptr::null_mut());
        assert_eq!(
            prepared.hdr.msg_namelen,
            std::mem::size_of::<Ipv4SocketAddr>() as u32
        );
    }

    #[test_log::test]
    fn test_with_control_data() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"msg"[..];
        let cmsg_data: &'static [u8] = &[1u8, 2, 3, 4];
        let kind = using_buf_iovec(data).with_cmsg(cmsg_data);
        let mut op = pin!(SendMsgZc::new(fd, kind, SendMsgFlags::default()));

        let context = io_uring_prep_sendmsg_zc_context();
        context.expect().once().return_const(());
        op.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let prepared = op.prepared.as_ref().expect("prepared should be set");
        assert_ne!(prepared.hdr.msg_control, std::ptr::null_mut());
        assert_eq!(prepared.hdr.msg_controllen, 4);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut op = pin!(SendMsgZc::new(
            Fd::from_into_raw_fd(5),
            using_buf_iovec(&b"data"[..]),
            SendMsgFlags::default(),
        ));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_sendmsg_zc_context();
        context.expect().once().return_const(());
        op.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let residual = op.as_mut().take_kernel_residual();
        assert!(residual.is_some(), "should extract prepared + buffer");

        let residual = op.as_mut().take_kernel_residual();
        assert!(residual.is_none(), "already taken");
    }

    #[test_log::test]
    fn test_take_kernel_residual_before_prepare() {
        let mut op = pin!(SendMsgZc::new(
            Fd::from_into_raw_fd(5),
            using_buf_iovec(&b"data"[..]),
            SendMsgFlags::default(),
        ));
        let residual = op.as_mut().take_kernel_residual();
        assert!(
            residual.is_some(),
            "kind buffer should still be extractable"
        );
    }
}
