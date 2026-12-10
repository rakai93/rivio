use std::{fmt, mem::MaybeUninit, pin::Pin, ptr::NonNull};

use bitflags::bitflags;
use bytes::BufMut;
use error_stack::ensure;
use libc::cmsghdr;
use pin_project::pin_project;

use crate::{
    AsSocketAddr, Cqe, NoCmsg, NoSocketAddr, Result, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_recvmsg, iovec, msghdr},
    memory::StableBufMut,
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Trait implemented by helpers that define which buffer mechanism is used for a
/// [`RecvMsg`] operation.
///
/// Implementations own their iovec storage. The [`iovecs`](RecvMsgKind::iovecs)
/// method populates them from the mutable buffer and returns a reference to the
/// filled portion. Since the Kind is pinned inside the operation, the pointer
/// derived from this slice remains stable until [`complete`](RecvMsgKind::complete)
/// or [`recover`](RecvMsgKind::recover) is called.
///
/// In addition to the data payload, implementations may optionally provide
/// address storage and a control message buffer via the associated types
/// and accessor methods. Use [`record_address`](RecvMsgKind::record_address) and
/// [`with_cmsg`](RecvMsgKind::with_cmsg) to build a [`RecvMsgSpec`] that carries
/// this information alongside the buffer.
pub trait RecvMsgKind: fmt::Debug + 'static {
    /// The successful result returned once the operation completes.
    type Ok;

    /// The address type for capturing the sender's address.
    ///
    /// Set to [`NoSocketAddr`] when no address capture is needed.
    type Addr: AsSocketAddr;

    /// The control message buffer type.
    ///
    /// Set to [`NoCmsg`] when no control messages are expected.
    type CmsgBuffer: StableBufMut;

    /// Returns the number of bytes of remaining capacity.
    #[must_use]
    fn remaining_mut(&self) -> usize;

    /// Formats a description of this recv-message kind.
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Fill internal iovec storage from the mutable buffer and return the iovecs.
    ///
    /// The iovec entries point to writable memory regions. Since the Kind is pinned,
    /// the pointers remain valid until the operation completes.
    fn iovecs(self: Pin<&mut Self>) -> &[iovec];

    /// Complete the operation given bytes received. Advance internal buffers.
    fn complete(self: Pin<&mut Self>, bytes_received: u64) -> Self::Ok;

    /// Recover the kind from a failed operation.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Returns a mutable reference to the address storage for the kernel to write into.
    fn addr_mut(self: Pin<&mut Self>) -> Option<&mut MaybeUninit<Self::Addr>> {
        None
    }

    /// Returns a mutable reference to the control message buffer for the kernel to write into.
    fn cmsg_buffer_mut(self: Pin<&mut Self>) -> Option<&mut Self::CmsgBuffer> {
        None
    }

    /// Takes ownership of the control message buffer after the operation completes.
    ///
    /// Returns `None` if no cmsg buffer was provided or if it was already taken.
    fn take_cmsg_buffer(self: Pin<&mut Self>) -> Option<Self::CmsgBuffer> {
        None
    }

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }

    /// Wraps this kind to record the sender's address.
    fn record_address<A: AsSocketAddr>(self) -> RecvMsgSpec<A, Self, NoCmsg>
    where
        Self: Sized,
    {
        RecvMsgSpec {
            kind: self,
            addr: Some(Box::new(MaybeUninit::uninit())),
            cmsg: None,
        }
    }

    /// Wraps this kind with a control message buffer.
    fn with_cmsg<C: StableBufMut>(self, cmsg: C) -> RecvMsgSpec<NoSocketAddr, Self, C>
    where
        Self: Sized,
    {
        RecvMsgSpec {
            kind: self,
            addr: None,
            cmsg: Some(cmsg),
        }
    }
}

/// Heap-allocated recvmsg header data referenced by the SQE.
///
/// The SQE stores a pointer to `self.hdr`. The `hdr.msg_iov` points to
/// `self.iovecs`'s heap buffer. Both addresses are stable because this
/// struct lives in a `Box`.
struct PreparedRecvMsg {
    hdr: msghdr,
    iovecs: Vec<iovec>,
}

/// Operation that receives a message from a socket.
///
/// Wraps the `recvmsg(2)` syscall via `io_uring`. The data payload buffer,
/// sender address storage, and control message buffer are all provided by
/// the [`RecvMsgKind`] implementation.
///
/// On success, returns a [`RecvMsgResult`] which provides access to the
/// data buffer, the sender address, message flags, and any control messages.
#[derive(derive_more::Debug)]
#[pin_project]
pub struct RecvMsg<K: RecvMsgKind> {
    fd: Fd<'static>,
    #[pin]
    kind: K,
    #[debug(skip)]
    prepared: Option<Box<PreparedRecvMsg>>,
    flags: RecvMsgFlags,
}

bitflags! {
    /// Flags for an [`RecvMsg`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man3/recvmsg.3p.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub struct RecvMsgFlags: i32 {
        const OOB = libc::MSG_OOB;
        const PEEK = libc::MSG_PEEK;
        const WAITALL = libc::MSG_WAITALL;
        const EOR = libc::MSG_EOR;
        const TRUNC = libc::MSG_TRUNC;
        const CTRUNC = libc::MSG_CTRUNC;
    }
}

impl<K: RecvMsgKind> RecvMsg<K> {
    /// Creates a new receive-message operation.
    ///
    /// - `fd`: the socket file descriptor to receive from.
    /// - `kind`: the recv-message kind that owns the buffer, address storage,
    ///   and control message buffer.
    /// - `flags`: flags passed to `recvmsg(2)` (e.g. [`RecvMsgFlags::PEEK`]).
    pub fn new(fd: Fd<'static>, kind: K, flags: RecvMsgFlags) -> Self {
        Self {
            fd,
            kind,
            prepared: None,
            flags,
        }
    }
}

impl<K: RecvMsgKind> CheckedOp for RecvMsg<K> {
    type Ok = RecvMsgResult<K::Addr, K::Ok, K::CmsgBuffer>;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> K {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "receive a message from socket {}: ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::RecvMsg
    }

    #[allow(clippy::cast_possible_truncation)]
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let mut this = self.project();
        let fd_val = this.fd.sqe_fd();

        // Collect iovecs from Kind (copies from inline storage into heap Vec)
        let iovec_slice = this.kind.as_mut().iovecs();
        let iovecs: Vec<iovec> = iovec_slice.to_vec();

        // Build the prepared header on the heap so the SQE pointer is stable
        let mut prepared = Box::new(PreparedRecvMsg {
            // SAFETY: msghdr is a plain C struct (no drop glue), zeroing is valid
            hdr: unsafe { std::mem::zeroed() },
            iovecs,
        });

        // msg_iov points to the Vec's heap buffer (stable address)
        prepared.hdr.msg_iov = prepared.iovecs.as_mut_ptr();
        prepared.hdr.msg_iovlen = prepared.iovecs.len();

        // Address — points into Box<MaybeUninit<A>> in RecvMsgSpec (heap-stable)
        if let Some(addr) = this.kind.as_mut().addr_mut() {
            prepared.hdr.msg_name = addr.as_mut_ptr().cast();
            prepared.hdr.msg_namelen = K::Addr::name_len();
        }

        // Cmsg — points into the cmsg buffer's chunk (heap-backed)
        if let Some(buffer) = this.kind.as_mut().cmsg_buffer_mut() {
            let chunk = buffer.chunk_mut();
            prepared.hdr.msg_control = chunk.as_mut_ptr().cast();
            prepared.hdr.msg_controllen = chunk.len();
        }

        let flags = this.flags.bits();
        #[allow(clippy::cast_sign_loss)]
        // SAFETY: ffi — prepared.hdr lives in a Box whose address is stable until
        // the operation completes or take_kernel_residual extracts the Box.
        unsafe {
            io_uring_prep_recvmsg(sqe.as_sqe_ptr(), fd_val, &raw mut prepared.hdr, flags as _);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }

        *this.prepared = Some(prepared);
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let mut this = self.project();
        let prepared = this
            .prepared
            .as_ref()
            .expect("complete_ok called before prepare");
        let hdr = &prepared.hdr;

        // Extract address from the Kind
        let addr = if let Some(addr_storage) = this.kind.as_mut().addr_mut() {
            // SAFETY: The kernel initialized the first `msg_namelen` bytes
            *unsafe { K::Addr::assume_init_mut(addr_storage, hdr.msg_namelen) }
        } else {
            K::Addr::default()
        };

        // CQE was already checked for negative error values
        #[allow(clippy::cast_sign_loss)]
        let bytes_received = cqe.result as u64;

        let buffer = this.kind.as_mut().complete(bytes_received);

        // Extract cmsg buffer from the Kind
        let (cmsg_buffer, cmsghdr) = if hdr.msg_controllen > 0 {
            let mut cmsg_buf = this
                .kind
                .as_mut()
                .take_cmsg_buffer()
                .expect("received control data but no control buffer");
            // SAFETY: the kernel initialized the first msg_controllen bytes
            unsafe {
                cmsg_buf.advance_mut(hdr.msg_controllen);
            }

            // SAFETY: libc and liburing have their structs generated from the same C files
            let cmsghdr = NonNull::new(unsafe {
                libc::CMSG_FIRSTHDR(std::ptr::from_ref(hdr).cast_mut().cast())
            })
            .expect("invalid control message");

            (Some(cmsg_buf), Some(cmsghdr))
        } else {
            (None, None)
        };

        tracing::debug!(
            fd = this.fd.sqe_fd(),
            "Received {} bytes of data and {} bytes of control messages",
            cqe.result,
            hdr.msg_controllen,
        );

        RecvMsgResult::new(addr, buffer, *hdr, cmsg_buffer, cmsghdr)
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

/// A [`RecvMsgKind`] wrapper that carries address storage and a control
/// message buffer alongside the data buffer.
///
/// Created via the builder methods [`RecvMsgKind::record_address`] and
/// [`RecvMsgKind::with_cmsg`], or via the convenience methods on
/// [`IntoRecvMsgKind`](super::IntoRecvMsgKind).
///
/// "No value" is expressed as `A = NoSocketAddr` and/or `C = NoCmsg`.
#[derive(Debug)]
pub struct RecvMsgSpec<A: AsSocketAddr, K: RecvMsgKind, C: StableBufMut = NoCmsg> {
    kind: K,
    addr: Option<Box<MaybeUninit<A>>>,
    cmsg: Option<C>,
}

impl<A: AsSocketAddr, K: RecvMsgKind, C: StableBufMut> RecvMsgSpec<A, K, C> {
    /// Replaces the address capture type.
    pub fn record_address<A2: AsSocketAddr>(self) -> RecvMsgSpec<A2, K, C> {
        RecvMsgSpec {
            kind: self.kind,
            addr: Some(Box::new(MaybeUninit::uninit())),
            cmsg: self.cmsg,
        }
    }

    /// Replaces the control message buffer.
    pub fn with_cmsg<C2: StableBufMut>(self, cmsg: C2) -> RecvMsgSpec<A, K, C2> {
        RecvMsgSpec {
            kind: self.kind,
            addr: self.addr,
            cmsg: Some(cmsg),
        }
    }
}

impl<
    A: AsSocketAddr + fmt::Debug + Unpin + 'static,
    K: RecvMsgKind + Unpin,
    C: StableBufMut + fmt::Debug + 'static,
> RecvMsgKind for RecvMsgSpec<A, K, C>
{
    type Ok = K::Ok;
    type Addr = A;
    type CmsgBuffer = C;

    fn remaining_mut(&self) -> usize {
        self.kind.remaining_mut()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind.description(f)
    }

    fn iovecs(self: Pin<&mut Self>) -> &[iovec] {
        let this = self.get_mut();
        Pin::new(&mut this.kind).iovecs()
    }

    fn complete(self: Pin<&mut Self>, bytes_received: u64) -> Self::Ok {
        let this = self.get_mut();
        Pin::new(&mut this.kind).complete(bytes_received)
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        let this = self.get_mut();
        let kind = Pin::new(&mut this.kind).recover();
        RecvMsgSpec {
            kind,
            addr: this.addr.take(),
            cmsg: this.cmsg.take(),
        }
    }

    fn addr_mut(self: Pin<&mut Self>) -> Option<&mut MaybeUninit<Self::Addr>> {
        let this = self.get_mut();
        this.addr.as_deref_mut()
    }

    fn cmsg_buffer_mut(self: Pin<&mut Self>) -> Option<&mut Self::CmsgBuffer> {
        let this = self.get_mut();
        this.cmsg.as_mut()
    }

    fn take_cmsg_buffer(self: Pin<&mut Self>) -> Option<Self::CmsgBuffer> {
        let this = self.get_mut();
        this.cmsg.take()
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.get_mut();
        let inner_residual = Pin::new(&mut this.kind).take_kernel_residual();
        let addr = this.addr.take();
        let cmsg = this.cmsg.take();
        Some(Box::new((inner_residual, addr, cmsg)))
    }
}

/// The result of a [`RecvMsg`] operation.
pub struct RecvMsgResult<A, T, C = NoCmsg> {
    addr: A,
    buffer: T,
    msghdr: msghdr,
    // The buffer is only kept alive because `msghdr` and `cmsghdr` points into it
    cmsg_buffer: Option<C>,
    cmsghdr: Option<NonNull<cmsghdr>>,
}

impl<A: AsSocketAddr, T, C> RecvMsgResult<A, T, C> {
    /// Creates a new [`RecvMsg`] result.
    #[inline]
    pub fn new(
        addr: A,
        buffer: T,
        msghdr: msghdr,
        cmsg_buffer: Option<C>,
        cmsghdr: Option<NonNull<cmsghdr>>,
    ) -> Self {
        Self {
            addr,
            buffer,
            msghdr,
            cmsg_buffer,
            cmsghdr,
        }
    }

    /// Returns the address received via [`RecvMsg`].
    #[inline]
    pub fn addr(&self) -> &A {
        &self.addr
    }

    /// Returns a reference to the inner buffer.
    #[inline]
    pub fn buffer_ref(&self) -> &T {
        &self.buffer
    }

    /// Returns a mutable reference to the inner buffer.
    #[inline]
    pub fn buffer_mut(&mut self) -> &mut T {
        &mut self.buffer
    }

    /// Returns the flags returned by the [`RecvMsg`] operation.
    #[inline]
    pub fn flags(&self) -> RecvMsgFlags {
        RecvMsgFlags::from_bits_retain(self.msghdr.msg_flags)
    }

    /// Checks if this message contains any control messages.
    pub fn has_cmsgs(&self) -> bool {
        self.cmsghdr.is_some()
    }

    /// Iterate over the valid control messages pointed to by this msghdr.
    ///
    /// # Errors
    ///
    /// If allocated space for CMSGs was too small it is not safe to iterate,
    /// instead return a `libc::ENOBUFS` error.
    pub fn cmsgs(&self) -> Result<CmsgIterator<'_>> {
        // Only fail when control data was actually received but truncated.
        // If no control buffer was allocated, MSG_CTRUNC may be set by the
        // kernel (e.g. credential forwarding on newer kernels) without being
        // an error — the caller simply didn't request control messages.
        ensure!(
            self.cmsg_buffer.is_none() || !self.flags().contains(RecvMsgFlags::CTRUNC),
            std::io::Error::from_raw_os_error(libc::ENOBUFS)
        );

        Ok(CmsgIterator {
            cmsghdr: self.cmsghdr,
            msghdr: &self.msghdr,
        })
    }

    /// Unwraps the inner buffer that holds the message's data.
    ///
    /// Note that after this call, additional information like address and control messages are lost.
    pub fn into_buffer(self) -> T {
        self.buffer
    }
}

/// Iterator over all control messages.
#[derive(Clone, Debug)]
pub struct CmsgIterator<'a> {
    cmsghdr: Option<NonNull<cmsghdr>>,
    msghdr: &'a msghdr,
}

impl Iterator for CmsgIterator<'_> {
    type Item = ControlMessageOwned;

    fn next(&mut self) -> Option<ControlMessageOwned> {
        match self.cmsghdr {
            None => None,
            Some(cmsghdr) => {
                // SAFETY: cmsghdr comes from the kernel, so it is properly filled
                let cmsg = unsafe { Some(ControlMessageOwned::decode_from(cmsghdr.as_ref())) };
                // SAFETY: CMSG_NXTHDR is safe
                self.cmsghdr = unsafe {
                    NonNull::new(libc::CMSG_NXTHDR(
                        std::ptr::from_ref(self.msghdr).cast(),
                        cmsghdr.as_ptr(),
                    ))
                };
                cmsg
            }
        }
    }
}

/// A type-safe wrapper around a single control message, as used with [`RecvMsg`].
///
/// Taken from the `nix` crate.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ControlMessageOwned {
    TlsGetRecordType(TlsGetRecordType),

    /// Catch-all variant for unimplemented cmsg types.
    Unknown(UnknownCmsg),
}

/// These constants correspond to TLS 1.2 message types, as defined in RFC 5246, Appendix A.1
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
#[non_exhaustive]
pub enum TlsGetRecordType {
    ChangeCipherSpec,
    Alert,
    Handshake,
    ApplicationData,
    Unknown(u8),
}

impl From<u8> for TlsGetRecordType {
    fn from(x: u8) -> Self {
        match x {
            20 => TlsGetRecordType::ChangeCipherSpec,
            21 => TlsGetRecordType::Alert,
            22 => TlsGetRecordType::Handshake,
            23 => TlsGetRecordType::ApplicationData,
            _ => TlsGetRecordType::Unknown(x),
        }
    }
}

/// Control messages that are currently not supported.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnknownCmsg {
    /// Control message header.
    pub cmsg_header: cmsghdr,
    /// Bytes of the control message data.
    pub data_bytes: Vec<u8>,
}

impl ControlMessageOwned {
    /// Decodes a `ControlMessageOwned` from raw bytes.
    ///
    /// # Safety
    ///
    /// The caller has to ensure that the data is the control message header
    /// is properly filled.
    pub(crate) unsafe fn decode_from(header: &cmsghdr) -> ControlMessageOwned {
        // SAFETY: CMSG_DATA is safe
        let data = unsafe { libc::CMSG_DATA(header) };
        let len = std::ptr::from_ref(header).addr() + header.cmsg_len - data.addr();

        #[allow(clippy::single_match_else)]
        match (header.cmsg_level, header.cmsg_type) {
            (libc::SOL_TLS, libc::TLS_GET_RECORD_TYPE) => {
                // SAFETY: `u8` is always aligned
                let content_type = unsafe { std::ptr::read_unaligned(data.cast_const()) };
                ControlMessageOwned::TlsGetRecordType(content_type.into())
            }
            (_, _) => {
                // SAFETY: the slice represents the data portion of the control message and is valid
                let slice = unsafe { std::slice::from_raw_parts(data, len) };
                let ucmsg = UnknownCmsg {
                    cmsg_header: *header,
                    data_bytes: Vec::from(slice),
                };
                ControlMessageOwned::Unknown(ucmsg)
            }
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::int_plus_one
)]
mod tests {
    use std::net::Ipv4Addr;

    use mockall::predicate::{always, eq};

    use crate::{
        Ipv4SocketAddr, NoSocketAddr,
        liburing::io_uring_prep_recvmsg_context,
        memory::{boxed_slice::BoxedRawSlice, cursor::Cursor},
        op::FormatDescription,
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_without_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buffer = Cursor::new(vec![0u8; 32]);
        let kind = crate::op::using_buf_mut_iovec(buffer);
        let mut recvmsg = RecvMsg::new(fd, kind, RecvMsgFlags::default());
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);
        // Get the buffer pointer from inside the op (correct provenance)
        let addr = recvmsg
            .kind
            .inner
            .0
            .as_mut()
            .unwrap()
            .chunk_mut()
            .as_mut_ptr();
        assert_eq!(
            FormatDescription(&recvmsg).to_string(),
            format!("receive a message from socket 5: into buffer {addr:p}"),
        );

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                always(),
                eq(RecvMsgFlags::default().bits() as u32),
            )
            .return_const(());

        recvmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_eq!(prepared.hdr.msg_name, std::ptr::null_mut());
            assert_eq!(prepared.hdr.msg_namelen, 0);
            let buffer = recvmsg.kind.inner.0.as_mut().unwrap();
            let buffer_ptr = buffer.chunk_mut().as_mut_ptr().cast();
            let buffer_len = buffer.remaining_mut();
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_eq!(prepared.iovecs[0].iov_base, buffer_ptr);
            assert_eq!(prepared.iovecs[0].iov_len, buffer_len);
            assert_eq!(prepared.hdr.msg_iovlen, 1);
            assert_eq!(prepared.hdr.msg_control, std::ptr::null_mut());
            assert_eq!(prepared.hdr.msg_controllen, 0);
            assert_eq!(prepared.hdr.msg_flags, 0);

            // SAFETY: The pointer is valid for writes
            unsafe {
                std::ptr::write_bytes(buffer_ptr, b'f', 4);
            }
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(*result.addr(), NoSocketAddr);
        assert_eq!(result.buffer_ref().as_ref(), b"ffff");
        assert_eq!(result.flags(), RecvMsgFlags::default());
        assert!(!result.has_cmsgs());
    }

    #[test_log::test]
    fn test_with_ip_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buffer = Cursor::new(vec![0u8; 32]);
        let kind = crate::op::using_buf_mut_iovec(buffer).record_address::<Ipv4SocketAddr>();
        let mut recvmsg = RecvMsg::new(fd, kind, RecvMsgFlags::default());
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                always(),
                eq(RecvMsgFlags::default().bits() as u32),
            )
            .return_const(());

        recvmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_ne!(prepared.hdr.msg_name, std::ptr::null_mut());
            assert_eq!(
                prepared.hdr.msg_namelen,
                std::mem::size_of::<Ipv4SocketAddr>() as u32
            );
            let buffer = recvmsg.kind.kind.inner.0.as_mut().unwrap();
            let buffer_ptr = buffer.chunk_mut().as_mut_ptr().cast();
            let buffer_len = buffer.remaining_mut();
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_eq!(prepared.iovecs[0].iov_base, buffer_ptr);
            assert_eq!(prepared.iovecs[0].iov_len, buffer_len);
            assert_eq!(prepared.hdr.msg_iovlen, 1);
            assert_eq!(prepared.hdr.msg_control, std::ptr::null_mut());
            assert_eq!(prepared.hdr.msg_controllen, 0);
            assert_eq!(prepared.hdr.msg_flags, 0);

            // Simulate kernel writing address
            recvmsg.kind.addr = Some(Box::new(MaybeUninit::new(Ipv4SocketAddr::new(
                Ipv4Addr::LOCALHOST,
                42,
            ))));
            recvmsg.prepared.as_mut().unwrap().hdr.msg_namelen =
                std::mem::size_of::<Ipv4SocketAddr>() as u32;

            // SAFETY: The pointer is valid for writes
            unsafe {
                std::ptr::write_bytes(buffer_ptr, b'f', 4);
            }
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(*result.addr(), Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 42));
        assert_eq!(result.buffer_ref().as_ref(), b"ffff");
        assert_eq!(result.flags(), RecvMsgFlags::default());
        assert!(!result.has_cmsgs());
    }

    #[test_log::test]
    fn test_with_empty_cmsgs() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buffer = Cursor::new(vec![0u8; 32]);
        // SAFETY: CMSG_SPACE is safe
        let cmsg_len = unsafe { libc::CMSG_SPACE(64) } as usize;
        let cmsg_buf = Cursor::new(BoxedRawSlice::new(cmsg_len));
        let kind = crate::op::using_buf_mut_iovec(buffer).with_cmsg(cmsg_buf);
        let mut recvmsg = RecvMsg::new(fd, kind, RecvMsgFlags::default());
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                always(),
                eq(RecvMsgFlags::default().bits() as u32),
            )
            .return_const(());

        recvmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_ne!(prepared.hdr.msg_control, std::ptr::null_mut());
            assert!(prepared.hdr.msg_controllen >= cmsg_len);
            assert_eq!(prepared.hdr.msg_flags, 0);

            recvmsg.prepared.as_mut().unwrap().hdr.msg_controllen = 0;
        }

        let mut cqe = Cqe::ZEROED;
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(result.buffer_ref().as_ref(), []);
        assert!(!result.has_cmsgs());
    }

    #[test_log::test]
    fn test_with_cmsgs() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buffer = Cursor::new(vec![0u8; 32]);
        // SAFETY: CMSG_SPACE is safe
        let cmsg_len = unsafe { libc::CMSG_SPACE(64) } as usize;
        let cmsg_buf = Cursor::new(BoxedRawSlice::new(cmsg_len));
        let kind = crate::op::using_buf_mut_iovec(buffer).with_cmsg(cmsg_buf);
        let mut recvmsg = RecvMsg::new(fd, kind, RecvMsgFlags::default());
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                always(),
                eq(RecvMsgFlags::default().bits() as u32),
            )
            .return_const(());

        recvmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_ne!(prepared.hdr.msg_control, std::ptr::null_mut());
            assert!(prepared.hdr.msg_controllen >= cmsg_len);
            assert_eq!(prepared.hdr.msg_flags, 0);

            let cmsghdr_val = cmsghdr {
                cmsg_len: std::mem::size_of::<cmsghdr>() + 1,
                cmsg_level: libc::SOL_TLS,
                cmsg_type: libc::TLS_GET_RECORD_TYPE,
            };
            let prepared = recvmsg.prepared.as_mut().unwrap();
            assert!(prepared.hdr.msg_controllen >= std::mem::size_of_val(&cmsghdr_val) + 1);
            // SAFETY: The pointer is valid for writes
            unsafe {
                std::ptr::write(prepared.hdr.msg_control.cast(), cmsghdr_val);
                std::ptr::write(
                    prepared
                        .hdr
                        .msg_control
                        .add(std::mem::size_of_val(&cmsghdr_val))
                        .cast(),
                    20u8,
                );
            }

            prepared.hdr.msg_controllen = std::mem::size_of_val(&cmsghdr_val) + 1;
        }

        let mut cqe = Cqe::ZEROED;
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(result.buffer_ref().as_ref(), []);
        assert!(result.has_cmsgs());
        let mut cmsgs = result.cmsgs().expect("expected control messages");
        assert_eq!(
            cmsgs.next(),
            Some(ControlMessageOwned::TlsGetRecordType(
                TlsGetRecordType::ChangeCipherSpec
            ))
        );
        assert_eq!(cmsgs.next(), None);
    }

    #[test_log::test]
    fn test_with_unknown_cmsgs() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let buffer = Cursor::new(vec![0u8; 32]);
        // SAFETY: CMSG_SPACE is safe
        let cmsg_len = unsafe { libc::CMSG_SPACE(64) } as usize;
        let cmsg_buf = Cursor::new(BoxedRawSlice::new(cmsg_len));
        let kind = crate::op::using_buf_mut_iovec(buffer).with_cmsg(cmsg_buf);
        let mut recvmsg = RecvMsg::new(fd, kind, RecvMsgFlags::default());
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                always(),
                eq(RecvMsgFlags::default().bits() as u32),
            )
            .return_const(());

        recvmsg.as_mut().prepare(&mut sqe);
        context.checkpoint();
        {
            let prepared = recvmsg.prepared.as_ref().unwrap();
            assert_ne!(prepared.hdr.msg_control, std::ptr::null_mut());
            assert!(prepared.hdr.msg_controllen >= cmsg_len);
            assert_eq!(prepared.hdr.msg_flags, 0);

            let cmsghdr_val = cmsghdr {
                cmsg_len: std::mem::size_of::<cmsghdr>() + 4,
                cmsg_level: 283,
                cmsg_type: 12,
            };
            let prepared = recvmsg.prepared.as_mut().unwrap();
            assert!(prepared.hdr.msg_controllen >= std::mem::size_of_val(&cmsghdr_val) + 4);
            // SAFETY: The pointer is valid for writes
            unsafe {
                std::ptr::write(prepared.hdr.msg_control.cast(), cmsghdr_val);
                std::ptr::write_bytes(
                    prepared
                        .hdr
                        .msg_control
                        .add(std::mem::size_of_val(&cmsghdr_val)),
                    b'f',
                    4,
                );
            }

            prepared.hdr.msg_controllen = std::mem::size_of_val(&cmsghdr_val) + 4;
        }

        let mut cqe = Cqe::ZEROED;
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(result.buffer_ref().as_ref(), []);
        assert!(result.has_cmsgs());
        let mut cmsgs = result.cmsgs().expect("expected control messages");
        assert_eq!(
            cmsgs.next(),
            Some(ControlMessageOwned::Unknown(UnknownCmsg {
                cmsg_header: cmsghdr {
                    cmsg_len: std::mem::size_of::<cmsghdr>() + 4,
                    cmsg_level: 283,
                    cmsg_type: 12,
                },
                data_bytes: b"ffff".to_vec()
            }))
        );
        assert_eq!(cmsgs.next(), None);
    }
}
