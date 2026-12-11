use std::{fmt, pin::Pin};

use bitflags::bitflags;
use bytes::BufMut;
use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::io_uring_prep_recv,
    memory::StableBufMut,
    op::{ProvidedBufferSource, UsingBufMut, UsingGroup, using_buf_mut},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Trait implemented by helpers that define which mechanism is used to read into a buffer.
pub trait RecvKind: fmt::Debug + 'static {
    /// The successful result that is returned once the operation completes.
    type Ok;

    /// Returns the number of bytes of capacity available for receiving.
    #[must_use]
    fn remaining_mut(&self) -> usize;

    /// Formats a description of this operation into the given formatter.
    ///
    /// The passed format should complete a sentence, e.g. "receive from socket *description*".
    ///
    /// This method has the same signature as [`fmt::Debug`] and [`fmt::Display`].
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Operation code used by this kind.
    fn op_code(&self) -> UringOperation;

    /// Prepares a SQE for reading into the underlying buffer.
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: RecvFlags);

    /// Completes the operation and returns the final result.
    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok;

    /// Recovers the recv kind from a failed operation.
    ///
    /// Called on the error path to reconstruct the kind (including its owned buffer)
    /// before the operation is dropped. The recovered kind can be passed directly
    /// back to [`recv`](crate::op::Recv) for retry.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual;
}

/// Extension trait for [`RecvKind`] implementations that can be re-driven across
/// multiple submissions.
///
/// This trait enables looped, chunked transfers where a single application-level
/// payload is filled across several kernel submissions. After each completion the
/// caller passes the previous [`RecvKind::Ok`] into [`ResumableRecvKind::resume`]
/// to obtain the kind for the next submission; the loop terminates when `resume`
/// returns `None`.
pub trait ResumableRecvKind: RecvKind + Sized {
    /// Reconstructs the kind from the previous operation's completion result.
    ///
    /// Returns `Some(kind)` when the buffer still has capacity for more bytes and
    /// `None` when it is full.
    #[must_use]
    fn resume(ok: Self::Ok) -> Option<Self>;
}

impl<B: StableBufMut + fmt::Debug + 'static> RecvKind for UsingBufMut<B> {
    type Ok = B;

    fn remaining_mut(&self) -> usize {
        self.0.as_ref().map_or(0, BufMut::remaining_mut)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.0.as_ref() {
            write!(f, "into buffer {:p}", *buffer)
        } else {
            write!(f, "into buffer <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Recv
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: RecvFlags) {
        let fd_val = fd.sqe_fd();
        let flags = flags.bits();
        let chunk = self
            .0
            .as_mut()
            .expect("trying to prepare completed operation")
            .chunk_mut();
        let buf = chunk.as_mut_ptr().cast();
        #[allow(clippy::cast_possible_truncation)]
        let capacity = chunk.len();

        tracing::debug!(fd = fd_val, ?buf, capacity, "Receiving into buffer");
        // SAFETY: ffi, and as long as we don't call `BufMut::advance_mut` on `self.0`,
        // the pointer in `buf` will remain valid.
        unsafe {
            io_uring_prep_recv(sqe.as_sqe_ptr(), fd_val, buf, capacity, flags);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        let fd_val = fd.sqe_fd();
        let mut buffer = self
            .0
            .take()
            .expect("trying to prepare completed operation");

        // The result has been verified and thus is non-negative
        #[allow(clippy::cast_sign_loss)]
        let len = cqe.result as usize;
        if len > 0 {
            if tracing::enabled!(tracing::Level::DEBUG) {
                let chunk = buffer.chunk_mut();
                let buf = chunk.as_mut_ptr().cast::<std::ffi::c_void>();
                tracing::debug!(fd = fd_val, ?buf, "Received {len} bytes");
            }

            // SAFETY: Advancing the buffer (and therefore potentially invalidating
            // the slice returned by `chunk_mut`) here is fine because:
            // * The operation is complete, so the kernel has no pointers
            //   to the data in the buffer anymore.
            // * The kernel just filled the buffer with `len` bytes.
            unsafe {
                buffer.advance_mut(len);
            }
        }

        buffer.into_buffer()
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(Some(buffer))
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().take()?;
        Some(Box::new(buf))
    }
}

impl<B: StableBufMut + fmt::Debug + 'static> ResumableRecvKind for UsingBufMut<B> {
    fn resume(buffer: Self::Ok) -> Option<Self> {
        if buffer.has_remaining_mut() {
            Some(using_buf_mut(buffer))
        } else {
            None
        }
    }
}

impl<S: ProvidedBufferSource + fmt::Debug + Unpin + 'static> RecvKind for UsingGroup<S> {
    type Ok = S::Buffer;

    fn remaining_mut(&self) -> usize {
        0
    }

    fn recover(self: Pin<&mut Self>) -> Self {
        // Provided buffer groups are Rc-based; recovery returns a clone of the
        // group handle (no caller-owned buffer to reclaim).
        Self(self.get_mut().0.clone())
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "into group {}", self.0.group_id())
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Recv
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: RecvFlags) {
        let fd_val = fd.sqe_fd();
        let flags = flags.bits();
        let group_id = self.0.group_id();
        tracing::debug!(fd = fd_val, group_id, "Receiving into provided buffer");
        // SAFETY: ffi
        unsafe {
            io_uring_prep_recv(sqe.as_sqe_ptr(), fd_val, std::ptr::null_mut(), 0, flags);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
        sqe.flags.insert(SqeFlags::BUFFER_SELECT);
        sqe.buffer_index.0 = group_id;
    }

    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        let buffer = self.pop_from_cqe(cqe);

        if !buffer.as_ref().is_empty() && tracing::enabled!(tracing::Level::DEBUG) {
            let fd_val = fd.sqe_fd();
            let chunk = buffer.as_ref();
            let len = chunk.len();
            let buf = chunk.as_ptr().cast::<std::ffi::c_void>();
            tracing::debug!(fd = fd_val, ?buf, "Received {len} bytes");
        }
        buffer
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

/// Operation that receives data from a socket into a buffer.
///
/// Wraps the `recv(2)` syscall via `io_uring`. Unlike [`Read`](crate::op::Read),
/// this operation is intended for sockets and respects message boundaries on
/// datagram sockets.
///
/// The `Ok` result type depends on the [`RecvKind`] in use:
/// - [`UsingBufMut`]: the buffer is returned after being filled.
/// - [`UsingGroup`]: a chunk from the provided-buffer group is returned.
#[pin_project]
#[derive(Debug)]
pub struct Recv<K: RecvKind> {
    fd: Fd<'static>,
    #[pin]
    kind: K,
    flags: RecvFlags,
}

bitflags! {
    /// Flags for an [`Recv`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/recv.2.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct RecvFlags: i32 {
        const CMSG_CLOEXEC = libc::MSG_CMSG_CLOEXEC;
        const DONT_WAIT = libc::MSG_DONTWAIT;
        const ERRQUEUE = libc::MSG_ERRQUEUE;
        const OOB = libc::MSG_OOB;
        const PEEK = libc::MSG_PEEK;
        const TRUNC = libc::MSG_TRUNC;
        const WAIT_ALL = libc::MSG_WAITALL;
    }
}

impl<K: RecvKind> Recv<K> {
    /// Creates a new receive operation.
    ///
    /// - `fd`: the socket file descriptor to receive from.
    /// - `kind`: the buffer strategy to use (see [`RecvKind`] implementations).
    /// - `flags`: flags passed to `recv(2)` (e.g. [`RecvFlags::PEEK`]).
    pub fn new(fd: Fd<'static>, kind: K, flags: RecvFlags) -> Self {
        Self { fd, kind, flags }
    }

    /// Unwraps the inner receive kind object.
    #[inline]
    pub fn into_kind(self) -> K {
        self.kind
    }
}

impl<K: RecvKind> CheckedOp for Recv<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> Self::Recoverable {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "receive from socket {} ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        self.kind.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        this.kind.prepare(sqe, this.fd, *this.flags);
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        this.kind.complete(cqe, this.fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        self.project().kind.take_kernel_residual()
    }
}

#[cfg(test)]
mod tests {
    use std::ptr::addr_of;

    use bytes::BufMut;
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_recv_context,
        memory::provided_buffer::Group,
        op::{FormatDescription, using_buf_mut, using_group},
        prelude::Cursor,
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_using_buf_mut() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 32];
        let mut recv = Recv::new(fd, using_buf_mut(Cursor::new(vec)), RecvFlags::default());
        // Get the buffer pointer from inside the op (correct provenance)
        let addr = recv.kind.0.as_mut().unwrap().chunk_mut().as_mut_ptr();
        assert_eq!(recv.op_code(), UringOperation::Recv);
        assert_eq!(
            FormatDescription(&recv).to_string(),
            format!("receive from socket 5 into buffer {addr:p}")
        );

        let mut recv = Pin::new(&mut recv);

        let context = io_uring_prep_recv_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr.cast()),
                eq(32),
                eq(RecvFlags::default().bits()),
            )
            .return_const(());

        recv.as_mut().prepare(&mut sqe);
        context.checkpoint();

        // SAFETY: Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr, b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;

        let cursor = recv.as_mut().complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"ffff");
        assert_eq!(
            FormatDescription(recv.as_ref().get_ref()).to_string(),
            "receive from socket 5 into buffer <undefined>",
            "description should show <undefined> after buffer was taken by complete_ok"
        );
    }

    #[test_log::test]
    fn test_using_group() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let vec = vec![0u8; 32];
        let group = Group::new(vec, 16, 4);
        // Get the buffer pointer from the group's stable start address (correct provenance)
        let addr = group.start().as_ptr().cast::<u8>();
        group.mark_all_as_provided();
        let mut recv = Recv::new(fd, using_group(group), RecvFlags::default());
        assert_eq!(recv.op_code(), UringOperation::Recv);
        assert_eq!(
            FormatDescription(&recv).to_string(),
            "receive from socket 5 into group 4"
        );

        let mut recv = Pin::new(&mut recv);

        let context = io_uring_prep_recv_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(std::ptr::null_mut()),
                eq(0),
                eq(RecvFlags::default().bits()),
            )
            .return_const(());

        recv.as_mut().prepare(&mut sqe);
        context.checkpoint();
        assert!(sqe.flags.contains(SqeFlags::BUFFER_SELECT));
        assert_eq!(
            // SAFETY: The pointer is valid for unaligned reads
            unsafe { std::ptr::read_unaligned(addr_of!(sqe.buffer_index.0)) },
            4,
        );

        // SAFETY:
        // * With chunk size 16, the new pointer is still within the allocation
        //   and now pointing to the second chunk
        // * Writing into the pointer is valid
        unsafe {
            std::ptr::write_bytes(addr.add(16), b'f', 4);
        }

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4;
        cqe.flags.set_buffer_index(1);

        let cursor = recv.complete_ok(&mut cqe);
        assert_eq!(cursor.as_ref(), b"ffff");
    }

    #[test_log::test]
    fn test_using_buf_mut_zero_bytes_received() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut vec = vec![0u8; 32];
        let addr = vec.as_mut_ptr();
        let mut recv = Recv::new(fd, using_buf_mut(Cursor::new(vec)), RecvFlags::default());

        let mut recv = Pin::new(&mut recv);

        let context = io_uring_prep_recv_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr.cast()),
                eq(32),
                eq(RecvFlags::default().bits()),
            )
            .return_const(());

        recv.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 0;

        let cursor = recv.complete_ok(&mut cqe);
        assert_eq!(
            cursor.as_ref(),
            b"",
            "zero-byte receive should return an empty buffer without advancing"
        );
    }

    #[test_log::test]
    fn test_resumable_recv_kind_some_when_capacity_remains() {
        let buf = Cursor::new(vec![0u8; 16]);
        let resumed = <UsingBufMut<_> as ResumableRecvKind>::resume(buf).expect("Some");
        assert_eq!(RecvKind::remaining_mut(&resumed), 16);
    }

    #[test_log::test]
    fn test_resumable_recv_kind_none_when_full() {
        let mut buf = Cursor::new(vec![0u8; 4]);
        buf.put(&b"abcd"[..]);
        assert_eq!(buf.remaining_mut(), 0);
        let resumed = <UsingBufMut<_> as ResumableRecvKind>::resume(buf);
        assert!(resumed.is_none());
    }
}
