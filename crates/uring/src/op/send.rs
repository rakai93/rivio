use std::{fmt, pin::Pin};

use bitflags::bitflags;
use bytes::{Buf, BufMut};
use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::io_uring_prep_send,
    memory::StableBuf,
    op::{UsingBuf, using_buf},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Trait implemented by helpers that define which mechanism is used to send from a buffer.
pub trait SendKind: fmt::Debug + 'static {
    /// The successful result that is returned once the operation completes.
    type Ok;

    /// Returns the number of bytes remaining to be sent.
    #[must_use]
    fn remaining(&self) -> usize;

    /// Formats a description of this operation into the given formatter.
    ///
    /// The passed format should complete a sentence, e.g. "send to socket <description>".
    ///
    /// This method has the same signature as [`fmt::Debug`] and [`fmt::Display`].
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Operation code used by this kind.
    fn op_code(&self) -> UringOperation;

    /// Prepares a SQE for sending from the underlying buffer.
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: SendFlags);

    /// Completes the operation and returns the final result.
    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok;

    /// Recovers the send kind from a failed operation.
    ///
    /// Called on the error path to reconstruct the kind (including its owned buffer)
    /// before the operation is dropped. The recovered kind can be passed directly
    /// back to [`send`](crate::op::Send) for retry.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual;

    /// Copies the remaining buffer contents into `dst` without a kernel roundtrip.
    ///
    /// Returns `true` if the copy succeeded and the kind's data was fully drained,
    /// `false` if this kind does not support direct buffer copies (the default).
    ///
    /// Used by the HTTP/1.1 inline body optimization to append small response
    /// bodies directly into the header buffer for single-send transmission.
    #[inline]
    fn try_copy_buf(&mut self, _dst: &mut impl BufMut) -> bool {
        false
    }
}

/// Extension trait for [`SendKind`] implementations that can be re-driven across
/// multiple submissions.
///
/// This trait enables looped, chunked transfers where a single application-level
/// payload is split across several kernel submissions. After each completion the
/// caller passes the previous [`SendKind::Ok`] into [`ResumableSendKind::resume`]
/// to obtain the kind for the next submission; the loop terminates when `resume`
/// returns `None`.
pub trait ResumableSendKind: SendKind + Sized {
    /// Reconstructs the kind from the previous operation's completion result.
    ///
    /// Returns `Some(kind)` when more bytes remain to be sent and `None` when
    /// the underlying buffer has been fully consumed.
    #[must_use]
    fn resume(ok: Self::Ok) -> Option<Self>;
}

impl<B: StableBuf + fmt::Debug + 'static> SendKind for UsingBuf<B> {
    type Ok = (B, u64);

    fn remaining(&self) -> usize {
        self.0.as_ref().map_or(0, Buf::remaining)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.0.as_ref() {
            write!(f, "from buffer {:p}", *buffer)
        } else {
            write!(f, "from buffer <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Send
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, flags: SendFlags) {
        let fd_val = fd.sqe_fd();
        let flags = flags.bits();
        let buffer = self
            .0
            .as_mut()
            .expect("trying to prepare completed operation");

        // TODO: Make this an Err(WriteZero)
        assert!(
            buffer.has_remaining(),
            "buffer has no remaining data, configuration issue?"
        );

        let chunk = buffer.chunk();
        let buf = chunk.as_ptr().cast();
        let len = chunk.len();

        tracing::debug!(fd = fd_val, ?buf, len, "Sending from buffer");
        // SAFETY: ffi, and as long as we don't call `Buf::advance` on `self.buffer`,
        // the pointer in `buf` will remain valid.
        unsafe {
            io_uring_prep_send(sqe.as_sqe_ptr(), fd_val, buf, len, flags);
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
            .expect("operation completed but buffer already taken");

        let chunk = buffer.chunk();
        let buf = chunk.as_ptr().cast::<std::ffi::c_void>();

        // The result has been verified and thus is non-negative
        #[allow(clippy::cast_sign_loss)]
        let len = cqe.result as usize;

        tracing::debug!(fd = fd_val, ?buf, "Sent {len} bytes");

        // Advancing the buffer (and therefore potentially invalidating
        // the slice returned by `chunk`) here is fine because:
        // * The operation is complete, so the kernel has no pointers
        //   to the data in the buffer anymore.
        buffer.advance(len);

        (buffer.into_buffer(), len as u64)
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

    #[inline]
    fn try_copy_buf(&mut self, dst: &mut impl BufMut) -> bool {
        if let Some(buf) = self.0.as_mut() {
            dst.put((&mut **buf).take(dst.remaining_mut()));
            !buf.has_remaining()
        } else {
            false
        }
    }
}

impl<B: StableBuf + fmt::Debug + 'static> ResumableSendKind for UsingBuf<B> {
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_sent) = ok;
        if buffer.has_remaining() {
            Some(using_buf(buffer))
        } else {
            None
        }
    }
}

/// Operation that sends data from a buffer to a socket.
///
/// Wraps the `send(2)` syscall via `io_uring`. This call attempts to send all
/// remaining bytes from the buffer.
///
/// The `Ok` result is `(B, u64)` where `B` is the buffer advanced past the
/// sent bytes and `u64` is the number of bytes actually sent. A partial send
/// is not an error; the caller is responsible for retrying if needed.
#[pin_project]
#[derive(Debug)]
pub struct Send<K: SendKind> {
    fd: Fd<'static>,
    #[pin]
    kind: K,
    flags: SendFlags,
}

bitflags! {
    /// Flags for an [`Send`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/send.2.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct SendFlags: i32 {
        const CONFIRM = libc::MSG_CONFIRM;
        const DONT_ROUTE = libc::MSG_DONTROUTE;
        const DONT_WAIT = libc::MSG_DONTWAIT;
        const EOR = libc::MSG_EOR;
        const MORE = libc::MSG_MORE;
        const NO_SIGNAL = libc::MSG_NOSIGNAL;
        const OOB = libc::MSG_OOB;
        const FAST_OPEN = libc::MSG_FASTOPEN;
    }
}

impl<K: SendKind> Send<K> {
    /// Creates a new send operation.
    ///
    /// - `fd`: the socket file descriptor to send to.
    /// - `kind`: the buffer strategy to use (see [`SendKind`] implementations).
    /// - `flags`: flags passed to `send(2)` (e.g. [`SendFlags::NO_SIGNAL`]).
    pub fn new(fd: Fd<'static>, kind: K, flags: SendFlags) -> Self {
        Self { fd, kind, flags }
    }

    /// Unwraps the inner send kind object.
    #[inline]
    pub fn into_kind(self) -> K {
        self.kind
    }
}

impl<K: SendKind> CheckedOp for Send<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> Self::Recoverable {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "send to socket {} ", self.fd)?;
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
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_send_context,
        op::{FormatDescription, using_buf},
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_using_buf() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"foo"[..];
        let mut send = Send::new(fd, using_buf(data), SendFlags::default());
        assert_eq!(send.op_code(), UringOperation::Send);
        assert_eq!(
            FormatDescription(&send).to_string(),
            format!("send to socket 5 from buffer {:p}", data.as_ptr()),
        );

        let mut send = Pin::new(&mut send);

        let context = io_uring_prep_send_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(data.as_ptr().cast_mut().cast()),
                eq(data.len()),
                eq(SendFlags::default().bits()),
            )
            .return_const(());

        send.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = data.len() as i32;

        let (remaining, written) = send.complete_ok(&mut cqe);
        assert_eq!(remaining, []);
        assert_eq!(written, data.len() as u64);
    }

    #[test_log::test]
    fn test_using_buf_with_remaining() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"foo"[..];
        let mut send = Send::new(fd, using_buf(data), SendFlags::default());
        assert_eq!(send.op_code(), UringOperation::Send);

        let mut send = Pin::new(&mut send);

        let context = io_uring_prep_send_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(data.as_ptr().cast_mut().cast()),
                eq(data.len()),
                eq(SendFlags::default().bits()),
            )
            .return_const(());

        send.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 2;

        let (remaining, written) = send.complete_ok(&mut cqe);
        assert_eq!(remaining, b"o");
        assert_eq!(written, 2);
    }

    #[test_log::test]
    fn test_resumable_send_kind_returns_some_when_remaining() {
        let data: &'static [u8] = b"hello world";
        let resumed = <UsingBuf<&'static [u8]> as ResumableSendKind>::resume((&data[6..], 6))
            .expect("resume should return Some when buffer still has data");
        assert_eq!(SendKind::remaining(&resumed), 5);
    }

    #[test_log::test]
    fn test_resumable_send_kind_returns_none_when_drained() {
        let empty: &'static [u8] = b"";
        let resumed = <UsingBuf<&'static [u8]> as ResumableSendKind>::resume((empty, 4));
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_try_copy_buf_copies_all_bytes() {
        let data: &[u8] = b"Hello, World!";
        let mut kind = using_buf(data);
        let mut dst = Vec::new();
        assert!(kind.try_copy_buf(&mut dst));
        assert_eq!(dst, b"Hello, World!");
    }

    #[test_log::test]
    fn test_try_copy_buf_empty_buffer() {
        let data: &[u8] = b"";
        let mut kind = using_buf(data);
        let mut dst = Vec::new();
        assert!(kind.try_copy_buf(&mut dst));
        assert_eq!(dst, [] as [u8; 0]);
    }

    #[test_log::test]
    fn test_try_copy_buf_returns_false_when_taken() {
        let data: &[u8] = b"test";
        let mut kind = using_buf(data);
        kind.0 = None; // simulate taken state
        let mut dst = Vec::new();
        assert!(!kind.try_copy_buf(&mut dst));
        assert_eq!(dst, [] as [u8; 0]);
    }

    #[test_log::test]
    fn test_try_copy_buf_respects_dst_capacity() {
        let data: &[u8] = b"Hello, World!";
        let mut kind = using_buf(data);
        let mut dst = [0u8; 5];
        let mut dst_slice = &mut dst[..];
        assert!(!kind.try_copy_buf(&mut dst_slice));
        assert_eq!(&dst, b"Hello");
    }
}
