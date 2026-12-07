use std::{fmt::Debug, marker::PhantomData, mem::MaybeUninit, pin::Pin, ptr::NonNull};

use bitflags::bitflags;
use bytes::Buf;
use error_stack::ensure;
use pin_project::pin_project;

use crate::{
    AsSocketAddr, Cqe, Result, Sqe, SqeFlags,
    fd::Fd,
    liburing::{
        cmsghdr, io_uring_prep_recvmsg_multishot, io_uring_recvmsg_cmsg_firsthdr,
        io_uring_recvmsg_cmsg_nexthdr, io_uring_recvmsg_name, io_uring_recvmsg_out,
        io_uring_recvmsg_payload, io_uring_recvmsg_validate, msghdr,
    },
    op::{CheckedMultishotOp, ControlMessageOwned, ProvidedBufferSource, RecvMsgFlags, UsingGroup},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Operation that receives multiple messages from a socket in multishot mode.
///
/// Wraps the multishot variant of `recvmsg(2)` via `io_uring`. This operation
/// remains active and produces one completion event per received message,
/// drawing buffers from the given group. Each buffer contains the
/// [`io_uring_recvmsg_out`] header followed by the name, control data, and
/// payload.
///
/// On each completion, returns a [`RecvMsgMultishotResult`] which provides
/// access to the sender address, message flags, control messages, and the
/// data payload.
#[derive(derive_more::Debug)]
#[pin_project]
pub struct RecvMsgMultishot<A: AsSocketAddr, S: ProvidedBufferSource> {
    fd: Fd<'static>,
    #[pin]
    #[debug(skip)]
    group: UsingGroup<S>,
    #[debug(skip)]
    msghdr: Option<Box<msghdr>>,
    flags: RecvMsgFlags,
    modifier: RecvMsgMultishotModifier,
    _addr: PhantomData<A>,
}

bitflags! {
    /// Flags for an [`RecvMsg`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man3/io_uring_prep_recvmsg.3.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct RecvMsgMultishotModifier: u16 {
        #[allow(clippy::cast_possible_truncation)]
        const POLL_FIRST = rivio_liburing_sys::IORING_RECVSEND_POLL_FIRST as u16;
    }
}

impl<A: AsSocketAddr, S: ProvidedBufferSource> RecvMsgMultishot<A, S> {
    /// Creates a new multishot receive-message operation.
    ///
    /// - `fd`: the socket file descriptor to receive from.
    /// - `group`: the provided-buffer group from which receive buffers are drawn.
    ///   Each buffer must be large enough to hold the `io_uring_recvmsg_out`
    ///   header plus name, control, and payload data.
    /// - `control_len`: number of bytes to reserve for ancillary control
    ///   messages in each buffer; `0` disables control message reception.
    /// - `flags`: flags passed to `recvmsg(2)`.
    /// - `modifier`: additional `io_uring`-level modifiers (e.g.
    ///   [`RecvMsgMultishotModifier::POLL_FIRST`]).
    pub fn new(
        fd: Fd<'static>,
        group: UsingGroup<S>,
        control_len: usize,
        flags: RecvMsgFlags,
        modifier: RecvMsgMultishotModifier,
    ) -> Self {
        // SAFETY: A zeroed msghdr is valid
        let mut msghdr: msghdr = unsafe { std::mem::zeroed() };

        // Only those fields are used to determine the size reserved for name and control headers
        msghdr.msg_namelen = A::name_len();
        msghdr.msg_controllen = control_len;

        Self {
            fd,
            msghdr: Some(Box::new(msghdr)),
            group,
            flags,
            modifier,
            _addr: PhantomData,
        }
    }
}

impl<A: AsSocketAddr, S: ProvidedBufferSource + Debug + Unpin + 'static> CheckedOp
    for RecvMsgMultishot<A, S>
{
    type Ok = RecvMsgMultishotResult<A, S::Buffer>;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "receive multiple messages from socket {} into group {}",
            self.fd,
            self.group.group_id()
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::RecvMsg
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd_val = this.fd.sqe_fd();
        let flags = this.flags.bits();
        let modifier = this.modifier.bits();
        let group_id = this.group.group_id();
        let msghdr = this.msghdr.as_mut().expect("prepare called after take");

        #[allow(clippy::cast_sign_loss)]
        // SAFETY: ffi — msghdr lives in a Box whose address is stable until
        // the operation completes or take_kernel_residual extracts the Box.
        unsafe {
            io_uring_prep_recvmsg_multishot(
                sqe.as_sqe_ptr(),
                fd_val,
                &raw mut **msghdr,
                flags as _,
            );
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
        sqe.flags.insert(SqeFlags::BUFFER_SELECT);
        sqe.buffer_index.0 = group_id;
        sqe.io_priority |= modifier;
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        let msghdr = this
            .msghdr
            .as_mut()
            .expect("complete_ok called before prepare");

        let mut buffer = this.group.pop_from_cqe(cqe);
        let chunk = buffer.as_mut();
        // SAFETY: ffi
        let out_ptr = unsafe {
            NonNull::new(io_uring_recvmsg_validate(
                chunk.as_mut_ptr().cast(),
                chunk.len().try_into().expect("chunk too large"),
                &raw mut **msghdr,
            ))
            .expect("received invalid message")
        };
        // SAFETY: The pointer is valid
        let out = unsafe { out_ptr.as_ref() };

        // SAFETY: ffi
        let name_ptr = unsafe { io_uring_recvmsg_name(out_ptr.as_ptr()) };
        let name_len = out.namelen;
        // SAFETY: The kernel promises that the first `name_len` bytes are initialized
        let addr = *unsafe {
            let uninit_name = &mut *name_ptr.cast::<MaybeUninit<A>>();
            A::assume_init_mut(uninit_name, name_len)
        };

        // SAFETY: ffi
        let payload_ptr = unsafe { io_uring_recvmsg_payload(out_ptr.as_ptr(), &raw mut **msghdr) };
        // SAFETY: We know that the payload starts after the header
        let payload_offset = unsafe { payload_ptr.offset_from_unsigned(out_ptr.as_ptr().cast()) };
        // In theory there is no guarantee, but our implementations of `Buf` never deallocate memory on advance,
        // thus the pointers to control messages are still valid and technically within the buffer.
        buffer.advance(payload_offset);

        tracing::debug!(
            fd = this.fd.sqe_fd(),
            "Received {} bytes ({} bytes control messages, {} bytes payload)",
            cqe.result,
            out.controllen,
            out.payloadlen,
        );

        RecvMsgMultishotResult::new(addr, buffer, **msghdr, out_ptr)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let msghdr = self.project().msghdr.take()?;
        Some(msghdr)
    }
}

impl<A: AsSocketAddr, S: ProvidedBufferSource + Debug + Unpin + 'static> CheckedMultishotOp
    for RecvMsgMultishot<A, S>
{
}

/// The result of a [`RecvMsgMultishot`] operation.
pub struct RecvMsgMultishotResult<A, B> {
    addr: A,
    buffer: B,
    msghdr: msghdr,
    out_ptr: NonNull<io_uring_recvmsg_out>,
}

impl<A: AsSocketAddr, B> RecvMsgMultishotResult<A, B> {
    /// Creates a new [`RecvMsgMultishot`] result.
    ///
    /// The passed `out_ptr` must point into the given buffer which makes it safe to dereference
    /// as long as we keep the buffer alive.
    #[inline]
    fn new(addr: A, buffer: B, msghdr: msghdr, out_ptr: NonNull<io_uring_recvmsg_out>) -> Self {
        Self {
            addr,
            buffer,
            msghdr,
            out_ptr,
        }
    }

    /// Returns the address received via [`RecvMsgMultishot`].
    #[inline]
    pub fn addr(&self) -> &A {
        &self.addr
    }

    /// Returns the flags returned by the [`RecvMsgMultishot`] operation.
    #[inline]
    #[allow(clippy::cast_possible_wrap)]
    pub fn flags(&self) -> RecvMsgFlags {
        // SAFETY: We keep the buffer alive, so the pointer is still valid
        RecvMsgFlags::from_bits_retain(unsafe { self.out_ptr.as_ref().flags as i32 })
    }

    /// Returns a reference to the inner buffer.
    #[inline]
    pub fn buffer_ref(&self) -> &B {
        &self.buffer
    }

    /// Returns a mutable reference to the inner buffer.
    #[inline]
    pub fn buffer_mut(&mut self) -> &mut B {
        &mut self.buffer
    }

    /// Checks if this message contains any control messages.
    pub fn has_cmsgs(&self) -> bool {
        // SAFETY: We keep the buffer alive, so the pointer is still valid
        unsafe {
            !io_uring_recvmsg_cmsg_firsthdr(
                self.out_ptr.as_ptr(),
                (&raw const self.msghdr).cast_mut(),
            )
            .is_null()
        }
    }

    /// Iterate over the valid control messages pointed to by this msghdr.
    ///
    /// # Errors
    ///
    /// If allocated space for CMSGs was too small it is not safe to iterate,
    /// instead return a `libc::ENOBUFS` error.
    pub fn cmsgs(&self) -> Result<MultishotCmsgIterator<'_>> {
        ensure!(
            !self.flags().contains(RecvMsgFlags::CTRUNC),
            std::io::Error::from_raw_os_error(libc::ENOBUFS)
        );

        // SAFETY: We own the buffer into which `out_ptr` points, so
        // by binding the reference's lifetime to our own lifetime
        // we ensure the buffer stays alive.
        let cmsghdr = unsafe {
            NonNull::new(io_uring_recvmsg_cmsg_firsthdr(
                self.out_ptr.as_ptr(),
                (&raw const self.msghdr).cast_mut(),
            ))
        };
        Ok(MultishotCmsgIterator {
            msghdr: &self.msghdr,
            out_ptr: self.out_ptr,
            cmsghdr,
        })
    }

    /// Unwraps the inner buffer that holds the message's data.
    ///
    /// Note that after this call, additional information like address and control messages are lost.
    pub fn into_buffer(self) -> B {
        self.buffer
    }
}

/// Iterator over all control messages.
#[derive(Debug)]
pub struct MultishotCmsgIterator<'a> {
    msghdr: &'a msghdr,
    out_ptr: NonNull<io_uring_recvmsg_out>,
    cmsghdr: Option<NonNull<cmsghdr>>,
}

impl Iterator for MultishotCmsgIterator<'_> {
    type Item = ControlMessageOwned;

    fn next(&mut self) -> Option<ControlMessageOwned> {
        let cmsghdr = self.cmsghdr?;
        // SAFETY:
        // * cmsghdr comes from the kernel, so it is properly filled
        // * `rivio_liburing_sys::cmsghdr` and `libc::cmsghdr` are different types but generated from the same
        //   C definition, so they share the same layout
        let cm = unsafe { Some(ControlMessageOwned::decode_from(cmsghdr.cast().as_ref())) };
        // SAFETY: The buffer is valid as this struct's lifetime is bound to it.
        self.cmsghdr = unsafe {
            NonNull::new(io_uring_recvmsg_cmsg_nexthdr(
                self.out_ptr.as_ptr(),
                std::ptr::from_ref(self.msghdr).cast_mut(),
                cmsghdr.as_ptr(),
            ))
        };
        cm
    }
}

#[cfg(test)]
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::int_plus_one,
    clippy::default_trait_access
)]
mod tests {
    use std::{net::Ipv4Addr, ptr::addr_of};

    use mockall::predicate::{always, eq};

    use crate::{
        CqeFlags, Ipv4SocketAddr, NoSocketAddr,
        liburing::io_uring_prep_recvmsg_multishot_context,
        memory::provided_buffer::Group,
        op::{FormatDescription, TlsGetRecordType, using_group},
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_without_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 128];
        let group = Group::new(vec, 64, 4);
        // Get the buffer pointer from the group's stable start address (correct provenance)
        let chunk0_start = group.start().as_ptr().cast::<u8>();
        let group_chunk_len = group.chunk_size() as usize;
        group.mark_all_as_provided();
        let mut recvmsg = RecvMsgMultishot::<NoSocketAddr, _>::new(
            fd,
            using_group(group),
            0,
            RecvMsgFlags::default(),
            RecvMsgMultishotModifier::default(),
        );
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);
        assert_eq!(
            FormatDescription(&recvmsg).to_string(),
            "receive multiple messages from socket 5 into group 4",
        );

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_multishot_context();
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
        assert!(sqe.flags.contains(SqeFlags::BUFFER_SELECT));
        assert_eq!(
            // SAFETY: The pointer is valid for unaligned reads
            unsafe { std::ptr::read_unaligned(addr_of!(sqe.buffer_index.0)) },
            4,
        );
        assert_eq!(recvmsg.msghdr.as_ref().unwrap().msg_namelen, 0);
        assert_eq!(recvmsg.msghdr.as_ref().unwrap().msg_controllen, 0);

        let out0 = io_uring_recvmsg_out {
            namelen: 0,
            controllen: 0,
            payloadlen: 4,
            flags: 0,
        };
        assert!(group_chunk_len >= std::mem::size_of_val(&out0) + 4);
        // SAFETY: The pointer is valid for writes; TODO ensure it is aligned!
        unsafe {
            std::ptr::write(chunk0_start.cast(), out0);
            std::ptr::write_bytes(chunk0_start.add(std::mem::size_of_val(&out0)), b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = std::mem::size_of_val(&out0) as i32 + 4;
        cqe.flags.set_buffer_index(0);
        cqe.flags.insert(CqeFlags::MORE);
        let result = recvmsg.as_mut().complete_ok(&mut cqe);
        assert_eq!(*result.addr(), NoSocketAddr);
        assert_eq!(result.buffer_ref().as_ref(), b"ffff");
        assert_eq!(result.flags(), RecvMsgFlags::default());
        assert!(!result.has_cmsgs());

        let out1 = io_uring_recvmsg_out {
            namelen: 0,
            controllen: 0,
            payloadlen: 3,
            flags: 0,
        };
        assert!(group_chunk_len >= std::mem::size_of_val(&out1) + 3);
        // SAFETY: The pointer is valid for writes; TODO ensure it is aligned!
        unsafe {
            let chunk1_start = chunk0_start.byte_add(group_chunk_len);
            std::ptr::write(chunk1_start.cast(), out1);
            std::ptr::write_bytes(chunk1_start.add(std::mem::size_of_val(&out1)), b'g', 3);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = std::mem::size_of_val(&out1) as i32 + 3;
        cqe.flags.set_buffer_index(1);
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(*result.addr(), NoSocketAddr);
        assert_eq!(result.buffer_ref().as_ref(), b"ggg");
        assert_eq!(result.flags(), RecvMsgFlags::default());
        assert!(!result.has_cmsgs());
    }

    #[test_log::test]
    fn test_with_ip_addr() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 128];
        let group = Group::new(vec, 64, 4);
        // Get the buffer pointer from the group's stable start address (correct provenance)
        let chunk0_start = group.start().as_ptr().cast::<u8>();
        let group_chunk_len = group.chunk_size() as usize;
        group.mark_all_as_provided();
        let mut recvmsg = RecvMsgMultishot::<Ipv4SocketAddr, _>::new(
            fd,
            using_group(group),
            0,
            RecvMsgFlags::default(),
            RecvMsgMultishotModifier::default(),
        );
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_multishot_context();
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
        assert!(sqe.flags.contains(SqeFlags::BUFFER_SELECT));
        assert_eq!(
            // SAFETY: The pointer is valid for unaligned reads
            unsafe { std::ptr::read_unaligned(addr_of!(sqe.buffer_index.0)) },
            4,
        );
        assert_eq!(
            recvmsg.msghdr.as_ref().unwrap().msg_namelen,
            std::mem::size_of::<Ipv4SocketAddr>() as u32
        );
        assert_eq!(recvmsg.msghdr.as_ref().unwrap().msg_controllen, 0);

        let out0 = io_uring_recvmsg_out {
            namelen: std::mem::size_of::<Ipv4SocketAddr>() as u32,
            controllen: 0,
            payloadlen: 4,
            flags: 0,
        };
        let addr0 = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 845);
        assert!(
            group_chunk_len >= std::mem::size_of_val(&out0) + std::mem::size_of_val(&addr0) + 4
        );
        // SAFETY: The pointer is valid for writes; TODO ensure it is aligned!
        unsafe {
            std::ptr::write(chunk0_start.cast(), out0);
            std::ptr::write(chunk0_start.add(std::mem::size_of_val(&out0)).cast(), addr0);
            std::ptr::write_bytes(
                chunk0_start.add(std::mem::size_of_val(&out0) + std::mem::size_of_val(&addr0)),
                b'f',
                4,
            );
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = std::mem::size_of_val(&out0) as i32 + std::mem::size_of_val(&addr0) as i32 + 4;
        cqe.flags.set_buffer_index(0);
        cqe.flags.insert(CqeFlags::MORE);
        let result = recvmsg.as_mut().complete_ok(&mut cqe);
        assert_eq!(*result.addr(), addr0);
        assert_eq!(result.buffer_ref().as_ref(), b"ffff");
        assert_eq!(result.flags(), RecvMsgFlags::default());
        assert!(!result.has_cmsgs());

        let out1 = io_uring_recvmsg_out {
            namelen: std::mem::size_of::<Ipv4SocketAddr>() as u32,
            controllen: 0,
            payloadlen: 3,
            flags: 0,
        };
        let addr1 = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 846);
        assert!(
            group_chunk_len >= std::mem::size_of_val(&out1) + std::mem::size_of_val(&addr1) + 3
        );
        // SAFETY: The pointer is valid for writes; TODO ensure it is aligned!
        unsafe {
            let chunk1_start = chunk0_start.byte_add(group_chunk_len);
            std::ptr::write(chunk1_start.cast(), out1);
            std::ptr::write(chunk1_start.add(std::mem::size_of_val(&out1)).cast(), addr1);
            std::ptr::write_bytes(
                chunk1_start.add(std::mem::size_of_val(&out1) + std::mem::size_of_val(&addr1)),
                b'g',
                3,
            );
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = std::mem::size_of_val(&out1) as i32 + std::mem::size_of_val(&addr1) as i32 + 3;
        cqe.flags.set_buffer_index(1);
        let result = recvmsg.complete_ok(&mut cqe);
        assert_eq!(*result.addr(), addr1);
        assert_eq!(result.buffer_ref().as_ref(), b"ggg");
        assert_eq!(result.flags(), RecvMsgFlags::default());
        assert!(!result.has_cmsgs());
    }

    #[test_log::test]
    fn test_with_cmsgs() {
        let control_len: usize = 64;

        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut vec = vec![0u8; 128];
        let chunk0_start = vec.as_mut_ptr();
        let group = Group::new(vec, 128, 4);
        group.mark_all_as_provided();
        let mut recvmsg = RecvMsgMultishot::<NoSocketAddr, _>::new(
            fd,
            using_group(group),
            control_len,
            RecvMsgFlags::default(),
            RecvMsgMultishotModifier::default(),
        );
        assert_eq!(recvmsg.op_code(), UringOperation::RecvMsg);

        let mut recvmsg = Pin::new(&mut recvmsg);

        let context = io_uring_prep_recvmsg_multishot_context();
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
        assert!(sqe.flags.contains(SqeFlags::BUFFER_SELECT));
        assert_eq!(
            // SAFETY: The pointer is valid for unaligned reads
            unsafe { std::ptr::read_unaligned(addr_of!(sqe.buffer_index.0)) },
            4,
        );
        assert_eq!(recvmsg.msghdr.as_ref().unwrap().msg_namelen, 0);
        assert_eq!(recvmsg.msghdr.as_ref().unwrap().msg_controllen, control_len);

        let cmsghdr0 = cmsghdr {
            cmsg_len: std::mem::size_of::<cmsghdr>() + 1,
            cmsg_level: libc::SOL_TLS,
            cmsg_type: libc::TLS_GET_RECORD_TYPE,
            __cmsg_data: Default::default(),
        };
        let out0 = io_uring_recvmsg_out {
            namelen: 0,
            controllen: std::mem::size_of::<cmsghdr>() as u32 + 1,
            payloadlen: 0,
            flags: 0,
        };
        assert!(control_len >= std::mem::size_of_val(&out0) + std::mem::size_of::<cmsghdr>() + 1);
        // SAFETY: The pointer is valid for writes; TODO ensure it is aligned!
        unsafe {
            std::ptr::write(chunk0_start.cast(), out0);
            std::ptr::write(
                chunk0_start.add(std::mem::size_of_val(&out0)).cast(),
                cmsghdr0,
            );
            std::ptr::write(
                chunk0_start
                    .add(std::mem::size_of_val(&out0) + std::mem::size_of::<cmsghdr>())
                    .cast(),
                20u8,
            );
        }

        let mut cqe = Cqe::ZEROED;
        // Space for control headers is always allocated, regardless of whether there are headers or not
        cqe.result = std::mem::size_of_val(&out0) as i32 + control_len as i32;
        cqe.flags.set_buffer_index(0);
        let result = recvmsg.as_mut().complete_ok(&mut cqe);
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
}
