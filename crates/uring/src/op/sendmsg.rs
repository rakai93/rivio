use std::fmt;
use std::mem::MaybeUninit;
use std::pin::Pin;

use bitflags::bitflags;
use bytes::Buf;
use pin_project::pin_project;

use crate::{
    AsSocketAddr, Cqe, NoCmsg, NoSocketAddr, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_sendmsg, iovec, msghdr},
    memory::StableBuf,
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual, UsingBuf, UsingBufIovec, UsingBufVectored};

/// Trait implemented by helpers that define which buffer mechanism is used for a
/// [`SendMsg`] operation.
///
/// Implementations own their iovec storage. The [`iovecs`](SendMsgKind::iovecs)
/// method populates them from the buffer and returns a reference to the filled
/// portion. Since the Kind is pinned inside the operation, the pointer derived
/// from this slice remains stable until [`complete`](SendMsgKind::complete) or
/// [`recover`](SendMsgKind::recover) is called.
///
/// In addition to the data payload, implementations may optionally provide a
/// destination address and a control message buffer via the associated types
/// and accessor methods. Use [`to_address`](SendMsgKind::to_address) and
/// [`with_cmsg`](SendMsgKind::with_cmsg) to build a [`SendMsgSpec`] that
/// carries this information alongside the buffer.
pub trait SendMsgKind: fmt::Debug + 'static {
    /// The successful result returned once the operation completes.
    type Ok;

    /// The address type carried by this kind.
    ///
    /// Set to [`NoSocketAddr`] when no destination address is provided.
    type Addr: AsSocketAddr;

    /// The control message buffer type carried by this kind.
    ///
    /// Set to [`NoCmsg`] when no control messages are attached.
    type CmsgBuffer: StableBuf;

    /// Returns the number of bytes remaining to be sent.
    #[must_use]
    fn remaining(&self) -> usize;

    /// Formats a description of this send-message kind.
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Fill internal iovec storage from the buffer and return the initialized iovecs.
    ///
    /// # Safety contract
    ///
    /// The returned slice references memory owned by `self`. The caller must not
    /// move `self` between calling this method and completing the operation.
    fn iovecs(self: Pin<&mut Self>) -> &[iovec];

    /// Complete the operation given bytes sent. Advance internal buffers.
    fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok;

    /// Recover the kind from a failed operation.
    ///
    /// Called on the error path to reconstruct the kind (including its owned
    /// buffer) before the operation is dropped.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Returns a reference to the destination address, if any.
    fn addr(&self) -> Option<&Self::Addr> {
        None
    }

    /// Returns a reference to the control message buffer, if any.
    fn cmsg_buffer(self: Pin<&mut Self>) -> Option<&Self::CmsgBuffer> {
        None
    }

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }

    /// Wraps this kind with a destination address.
    fn to_address<A: AsSocketAddr>(self, addr: A) -> SendMsgSpec<A, Self, NoCmsg>
    where
        Self: Sized,
    {
        SendMsgSpec {
            kind: self,
            addr: Some(Box::new(addr)),
            cmsg: None,
        }
    }

    /// Wraps this kind with a control message buffer.
    fn with_cmsg<C: StableBuf>(self, cmsg: C) -> SendMsgSpec<NoSocketAddr, Self, C>
    where
        Self: Sized,
    {
        SendMsgSpec {
            kind: self,
            addr: None,
            cmsg: Some(cmsg),
        }
    }
}

/// Heap-allocated sendmsg header data referenced by the SQE.
///
/// The SQE stores a pointer to `self.hdr`. The `hdr.msg_iov` points to
/// `self.iovecs`'s heap buffer. Both addresses are stable because this
/// struct lives in a `Box`.
///
/// Shared between [`SendMsg`] and [`super::SendMsgZc`].
pub(super) struct PreparedSendMsg {
    pub(super) hdr: msghdr,
    pub(super) iovecs: Vec<iovec>,
}

/// Operation that sends a message on a socket.
///
/// Wraps the `sendmsg(2)` syscall via `io_uring`. The data payload, destination
/// address, and ancillary control messages are all provided by the
/// [`SendMsgKind`] implementation.
#[derive(derive_more::Debug)]
#[pin_project]
pub struct SendMsg<K: SendMsgKind> {
    fd: Fd<'static>,
    #[pin]
    kind: K,
    #[debug(skip)]
    prepared: Option<Box<PreparedSendMsg>>,
    flags: SendMsgFlags,
}

bitflags! {
    /// Flags for a [`SendMsg`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/sendmsg.2.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub struct SendMsgFlags: i32 {
        const CONFIRM = libc::MSG_CONFIRM;
        const DONT_ROUTE = libc::MSG_DONTROUTE;
        const DONT_WAIT = libc::MSG_DONTWAIT;
        const EOR = libc::MSG_EOR;
        const MORE = libc::MSG_MORE;
        const NO_SIGNAL = libc::MSG_NOSIGNAL;
        const OOB = libc::MSG_OOB;
    }
}

impl<K: SendMsgKind> SendMsg<K> {
    /// Creates a new send-message operation.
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
        }
    }
}

impl<K: SendMsgKind> CheckedOp for SendMsg<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> K {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "send a message on socket {}: ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::SendMsg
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
        // SAFETY: ffi — prepared.hdr lives in a Box whose address is stable until
        // the operation completes or take_kernel_residual extracts the Box.
        unsafe {
            io_uring_prep_sendmsg(sqe.as_sqe_ptr(), fd_val, &raw mut prepared.hdr, flags as _);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }

        *this.prepared = Some(prepared);
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();

        // The result has been verified and thus is non-negative
        #[allow(clippy::cast_sign_loss)]
        let bytes_sent = cqe.result as u64;

        tracing::debug!(
            fd = this.fd.sqe_fd(),
            "Sent {} bytes via sendmsg",
            bytes_sent
        );

        this.kind.complete(bytes_sent)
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

impl<B: StableBuf + fmt::Debug + 'static> SendMsgKind for UsingBufIovec<B> {
    type Ok = (B, u64);
    type Addr = NoSocketAddr;
    type CmsgBuffer = NoCmsg;

    fn remaining(&self) -> usize {
        self.inner.0.as_ref().map_or(0, Buf::remaining)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.inner.0.as_ref() {
            write!(f, "from buffer {:p}", *buffer)
        } else {
            write!(f, "from buffer <undefined>")
        }
    }

    fn iovecs(self: Pin<&mut Self>) -> &[iovec] {
        let this = self.get_mut();
        let buffer = this
            .inner
            .0
            .as_ref()
            .expect("trying to prepare completed operation");
        assert!(
            buffer.has_remaining(),
            "buffer has no remaining data, configuration issue?"
        );

        let chunk = buffer.chunk();
        this.iovec.write(iovec {
            iov_base: chunk.as_ptr().cast_mut().cast(),
            iov_len: chunk.len(),
        });

        // SAFETY: iovec was just initialized above.
        unsafe { std::slice::from_ref(this.iovec.assume_init_ref()) }
    }

    fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok {
        let this = self.get_mut();
        let mut buffer = this
            .inner
            .0
            .take()
            .expect("operation completed but buffer already taken");

        #[allow(clippy::cast_possible_truncation)]
        let len = bytes_sent as usize; // io_uring CQE results are bounded by i32
        buffer.advance(len);
        (buffer.into_buffer(), bytes_sent)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.get_mut();
        let buffer = this
            .inner
            .0
            .take()
            .expect("recover called but buffer already taken");
        UsingBufIovec {
            inner: UsingBuf(Some(buffer)),
            iovec: MaybeUninit::uninit(),
        }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().inner.take()?;
        Some(Box::new(buf))
    }
}

impl<B: StableBuf + fmt::Debug + 'static, const N: usize> SendMsgKind for UsingBufVectored<B, N> {
    type Ok = (B, u64);
    type Addr = NoSocketAddr;
    type CmsgBuffer = NoCmsg;

    fn remaining(&self) -> usize {
        self.buffer.as_ref().map_or(0, Buf::remaining)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.buffer.as_ref() {
            write!(f, "from vectored buffer {:p} (N={N})", *buffer)
        } else {
            write!(f, "from vectored buffer <undefined>")
        }
    }

    fn iovecs(self: Pin<&mut Self>) -> &[iovec] {
        let this = self.get_mut();
        let buffer = this
            .buffer
            .as_ref()
            .expect("trying to prepare completed operation");
        assert!(
            buffer.has_remaining(),
            "buffer has no remaining data, configuration issue?"
        );

        // SAFETY: IoSlice<'_> is #[repr(transparent)] over iovec on Unix.
        // chunks_vectored only writes into the destination slice (output parameter).
        let nr_vecs = unsafe {
            let io_slices = std::slice::from_raw_parts_mut(
                this.iovecs.as_mut_ptr().cast::<std::io::IoSlice<'_>>(),
                N,
            );
            buffer.chunks_vectored(io_slices)
        };
        assert!(nr_vecs > 0, "chunks_vectored returned 0 vectors");

        #[allow(clippy::cast_possible_truncation)]
        let nr_vecs_u32 = nr_vecs as u32; // N is a small const, always fits in u32
        this.nr_vecs = nr_vecs_u32;

        // SAFETY: chunks_vectored initialized the first nr_vecs entries,
        // and MaybeUninit<iovec> has the same layout as iovec.
        unsafe { std::slice::from_raw_parts(this.iovecs.as_ptr().cast::<iovec>(), nr_vecs) }
    }

    fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok {
        let this = self.get_mut();
        let mut buffer = this
            .buffer
            .take()
            .expect("operation completed but buffer already taken");

        #[allow(clippy::cast_possible_truncation)]
        let len = bytes_sent as usize; // io_uring CQE results are bounded by i32
        buffer.advance(len);
        (buffer.into_buffer(), bytes_sent)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.get_mut();
        let buffer = this
            .buffer
            .take()
            .expect("recover called but buffer already taken");
        Self {
            buffer: Some(buffer),
            iovecs: [const { MaybeUninit::uninit() }; N],
            nr_vecs: 0,
        }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().buffer.take()?.into_buffer();
        Some(Box::new(buf))
    }
}

/// A [`SendMsgKind`] wrapper that carries a destination address and control
/// message buffer alongside the data buffer.
///
/// Created via the builder methods [`SendMsgKind::to_address`] and
/// [`SendMsgKind::with_cmsg`], or via the convenience methods on
/// [`IntoSendMsgKind`](super::IntoSendMsgKind).
///
/// "No value" is expressed as `A = NoSocketAddr` and/or `C = NoCmsg`.
#[derive(Debug)]
pub struct SendMsgSpec<A: AsSocketAddr, K: SendMsgKind, C: StableBuf = NoCmsg> {
    kind: K,
    addr: Option<Box<A>>,
    cmsg: Option<C>,
}

impl<A: AsSocketAddr, K: SendMsgKind, C: StableBuf> SendMsgSpec<A, K, C> {
    /// Replaces the destination address.
    pub fn to_address<A2: AsSocketAddr>(self, addr: A2) -> SendMsgSpec<A2, K, C> {
        SendMsgSpec {
            kind: self.kind,
            addr: Some(Box::new(addr)),
            cmsg: self.cmsg,
        }
    }

    /// Replaces the control message buffer.
    pub fn with_cmsg<C2: StableBuf>(self, cmsg: C2) -> SendMsgSpec<A, K, C2> {
        SendMsgSpec {
            kind: self.kind,
            addr: self.addr,
            cmsg: Some(cmsg),
        }
    }
}

impl<
    A: AsSocketAddr + fmt::Debug + Unpin + 'static,
    K: SendMsgKind + Unpin,
    C: StableBuf + fmt::Debug + 'static,
> SendMsgKind for SendMsgSpec<A, K, C>
{
    type Ok = K::Ok;
    type Addr = A;
    type CmsgBuffer = C;

    fn remaining(&self) -> usize {
        self.kind.remaining()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind.description(f)
    }

    fn iovecs(self: Pin<&mut Self>) -> &[iovec] {
        let this = self.get_mut();
        Pin::new(&mut this.kind).iovecs()
    }

    fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok {
        let this = self.get_mut();
        Pin::new(&mut this.kind).complete(bytes_sent)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.get_mut();
        let kind = Pin::new(&mut this.kind).recover();
        SendMsgSpec {
            kind,
            addr: this.addr.take(),
            cmsg: this.cmsg.take(),
        }
    }

    fn addr(&self) -> Option<&Self::Addr> {
        self.addr.as_deref()
    }

    fn cmsg_buffer(self: Pin<&mut Self>) -> Option<&Self::CmsgBuffer> {
        let this = self.get_mut();
        this.cmsg.as_ref()
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.get_mut();
        let inner_residual = Pin::new(&mut this.kind).take_kernel_residual();
        let addr = this.addr.take();
        let cmsg = this.cmsg.take();
        Some(Box::new((inner_residual, addr, cmsg)))
    }
}

#[cfg(test)]
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap
)]
mod tests {
    use std::net::Ipv4Addr;

    use mockall::predicate::eq;

    use crate::{
        Ipv4SocketAddr,
        liburing::io_uring_prep_sendmsg_context,
        op::{FormatDescription, using_buf_iovec},
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_without_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"hello"[..];
        let mut sendmsg = SendMsg::new(fd, using_buf_iovec(data), SendMsgFlags::default());
        assert_eq!(sendmsg.op_code(), UringOperation::SendMsg);
        assert_eq!(
            FormatDescription(&sendmsg).to_string(),
            format!(
                "send a message on socket 5: from buffer {:p}",
                data.as_ptr()
            ),
        );

        let mut sendmsg = Pin::new(&mut sendmsg);

        let context = io_uring_prep_sendmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                mockall::predicate::always(),
                eq(SendMsgFlags::default().bits() as u32),
            )
            .return_const(());

        sendmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = sendmsg.prepared.as_ref().unwrap();
            assert_eq!(prepared.hdr.msg_name, std::ptr::null_mut());
            assert_eq!(prepared.hdr.msg_namelen, 0);
            assert!(!prepared.hdr.msg_iov.is_null());
            assert_eq!(prepared.hdr.msg_iovlen, 1);
            assert_eq!(prepared.hdr.msg_control, std::ptr::null_mut());
            assert_eq!(prepared.hdr.msg_controllen, 0);
            assert_eq!(prepared.hdr.msg_flags, 0);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 5;
        let (remaining, written) = sendmsg.complete_ok(&mut cqe);
        assert!(remaining.is_empty(), "all bytes should have been consumed");
        assert_eq!(written, 5);
    }

    #[test_log::test]
    fn test_with_ip_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"world"[..];
        let dest = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 8080);
        let kind = using_buf_iovec(data).to_address(dest);
        let mut sendmsg = SendMsg::new(fd, kind, SendMsgFlags::default());
        assert_eq!(sendmsg.op_code(), UringOperation::SendMsg);

        let mut sendmsg = Pin::new(&mut sendmsg);

        let context = io_uring_prep_sendmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                mockall::predicate::always(),
                eq(SendMsgFlags::default().bits() as u32),
            )
            .return_const(());

        sendmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = sendmsg.prepared.as_ref().unwrap();
            let addr_ptr = std::ptr::from_ref(sendmsg.kind.addr.as_deref().unwrap());
            assert_eq!(prepared.hdr.msg_name, addr_ptr.cast_mut().cast());
            assert_eq!(
                prepared.hdr.msg_namelen,
                std::mem::size_of::<Ipv4SocketAddr>() as u32
            );
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 5;
        let (remaining, written) = sendmsg.complete_ok(&mut cqe);
        assert!(remaining.is_empty(), "all bytes should have been consumed");
        assert_eq!(written, 5);
    }

    #[test_log::test]
    fn test_partial_send() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"hello"[..];
        let mut sendmsg = SendMsg::new(fd, using_buf_iovec(data), SendMsgFlags::default());

        let mut sendmsg = Pin::new(&mut sendmsg);

        let context = io_uring_prep_sendmsg_context();
        context.expect().once().return_const(());

        sendmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 3;
        let (remaining, written) = sendmsg.complete_ok(&mut cqe);
        assert_eq!(remaining, b"lo");
        assert_eq!(written, 3);
    }

    #[test_log::test]
    fn test_with_control_data() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"msg"[..];
        let cmsg_data: &'static [u8] = &[1u8, 2, 3, 4];
        let kind = using_buf_iovec(data).with_cmsg(cmsg_data);
        let mut sendmsg = SendMsg::new(fd, kind, SendMsgFlags::default());

        let mut sendmsg = Pin::new(&mut sendmsg);

        let context = io_uring_prep_sendmsg_context();
        context.expect().once().return_const(());

        sendmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            assert_ne!(
                sendmsg.prepared.as_ref().unwrap().hdr.msg_control,
                std::ptr::null_mut()
            );
            assert_eq!(sendmsg.prepared.as_ref().unwrap().hdr.msg_controllen, 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 3;
        let (remaining, written) = sendmsg.complete_ok(&mut cqe);
        assert!(remaining.is_empty(), "all bytes should have been consumed");
        assert_eq!(written, 3);
    }

    #[test_log::test]
    fn test_with_flags() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"test"[..];
        let flags = SendMsgFlags::NO_SIGNAL | SendMsgFlags::DONT_ROUTE;
        let mut sendmsg = SendMsg::new(fd, using_buf_iovec(data), flags);

        let mut sendmsg = Pin::new(&mut sendmsg);

        let context = io_uring_prep_sendmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                mockall::predicate::always(),
                eq(flags.bits() as u32),
            )
            .return_const(());

        sendmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        let (remaining, written) = sendmsg.complete_ok(&mut cqe);
        assert!(remaining.is_empty(), "all bytes should have been consumed");
        assert_eq!(written, 4);
    }
}
