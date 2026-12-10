use std::{fmt, pin::Pin};

use bitflags::bitflags;
use bytes::Buf;
use pin_project::pin_project;

use crate::{
    Cqe, Result, Sqe, SqeFlags,
    fd::Fd,
    liburing::io_uring_prep_send_zc,
    memory::{IntoStableRawSlice, StableBuf, boxed_slice::BoxedRawSlice, cursor::Cursor},
    op::{SendFlags, UsingBuf, using_buf},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

bitflags! {
    /// Flags specific to zero-copy send operations.
    ///
    /// These are passed in the `ioprio` field of the SQE (the `zc_flags` parameter
    /// of `io_uring_prep_send_zc`).
    ///
    /// No flags are currently defined by the kernel; this type exists for forward
    /// compatibility with future kernel releases.
    #[derive(Default, Debug, Clone, Copy)]
    pub struct SendZcFlags: u32 {}
}

/// Trait implemented by helpers that define which mechanism is used to zero-copy send from a buffer.
pub trait SendZcKind: fmt::Debug + 'static {
    /// The successful result returned once the two-phase completion finishes.
    type Ok;

    /// Returns the number of bytes remaining to be sent.
    #[must_use]
    fn remaining(&self) -> usize;

    /// Formats a description of this operation into the given formatter.
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Prepares a SQE for zero-copy sending from the underlying buffer.
    fn prepare(
        self: Pin<&mut Self>,
        sqe: &mut Sqe,
        fd: &Fd<'static>,
        flags: SendFlags,
        zc_flags: SendZcFlags,
    );

    /// Completes the operation using the byte count from the intermediate CQE.
    ///
    /// Called only once the notification CQE confirms the buffer is safe to reuse.
    fn complete(self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok;

    /// Recovers the send kind from a failed operation.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

/// Converts a value into a [`SendZcKind`] using its natural default mechanism.
///
/// This trait allows passing raw buffer types directly to zero-copy send operations
/// instead of explicitly wrapping them with [`using_buf`] or similar helpers.
pub trait IntoSendZcKind {
    /// The concrete [`SendZcKind`] type produced by the conversion.
    type Kind: SendZcKind;

    /// Converts this value into a [`SendZcKind`].
    fn into_send_zc_kind(self) -> Self::Kind;
}

impl<T: SendZcKind> IntoSendZcKind for T {
    type Kind = Self;

    #[inline]
    fn into_send_zc_kind(self) -> Self {
        self
    }
}

impl IntoSendZcKind for &'static [u8] {
    type Kind = UsingBuf<Self>;

    #[inline]
    fn into_send_zc_kind(self) -> UsingBuf<Self> {
        using_buf(self)
    }
}

impl IntoSendZcKind for &'static str {
    type Kind = UsingBuf<&'static [u8]>;

    #[inline]
    fn into_send_zc_kind(self) -> UsingBuf<&'static [u8]> {
        using_buf(self.as_bytes())
    }
}

impl IntoSendZcKind for Vec<u8> {
    type Kind = UsingBuf<Cursor<BoxedRawSlice>>;

    #[inline]
    fn into_send_zc_kind(self) -> UsingBuf<Cursor<BoxedRawSlice>> {
        let len = self.len();
        let mut cursor = Cursor::new(self.into_stable_raw_slice());
        // SAFETY: Vec<u8> guarantees its first `len` bytes are initialized.
        unsafe { cursor.set_initialized(len) };
        using_buf(cursor)
    }
}

impl IntoSendZcKind for String {
    type Kind = UsingBuf<Cursor<BoxedRawSlice>>;

    #[inline]
    fn into_send_zc_kind(self) -> UsingBuf<Cursor<BoxedRawSlice>> {
        self.into_bytes().into_send_zc_kind()
    }
}

impl<B: StableBuf + fmt::Debug + 'static> SendZcKind for UsingBuf<B> {
    type Ok = (B, u64);

    fn remaining(&self) -> usize {
        self.get_ref().map_or(0, Buf::remaining)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.0.as_ref() {
            write!(f, "from buffer {:p}", *buffer)
        } else {
            write!(f, "from buffer <undefined>")
        }
    }

    fn prepare(
        self: Pin<&mut Self>,
        sqe: &mut Sqe,
        fd: &Fd<'static>,
        flags: SendFlags,
        zc_flags: SendZcFlags,
    ) {
        let this = self.get_mut();
        let fd_val = fd.sqe_fd();
        let flags = flags.bits();
        let zc_flags = zc_flags.bits();
        let buffer = this
            .get_ref()
            .expect("trying to prepare completed operation");

        assert!(
            buffer.has_remaining(),
            "buffer has no remaining data, configuration issue?"
        );

        let chunk = buffer.chunk();
        let buf = chunk.as_ptr().cast();
        let len = chunk.len();

        tracing::debug!(fd = fd_val, ?buf, len, "Sending (zero-copy) from buffer");
        // SAFETY: `sqe` is a valid SQE obtained from the ring. `fd_val` is a valid
        // socket fd from our Fd abstraction. `buf` points to `len` bytes of readable
        // memory from `Buf::chunk()`. The pointer remains valid because we do not call
        // `Buf::advance` until the notification CQE arrives, and the buffer is pinned
        // for the lifetime of the operation.
        unsafe {
            io_uring_prep_send_zc(sqe.as_sqe_ptr(), fd_val, buf, len, flags, zc_flags);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, bytes_sent: u64) -> Self::Ok {
        let mut buffer = self
            .take()
            .expect("operation completed but buffer already taken");

        #[allow(clippy::cast_possible_truncation)]
        let len = bytes_sent as usize; // io_uring send results are bounded by buffer size (≤ isize::MAX)
        buffer.advance(len);

        (buffer, bytes_sent)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .take()
            .expect("recover called but buffer already taken");
        using_buf(buffer)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().take()?;
        Some(Box::new(buf))
    }
}

/// Extension trait for [`SendZcKind`] implementations that can be re-driven across
/// multiple submissions.
///
/// This trait enables looped, chunked transfers where a single application-level
/// payload is split across several kernel submissions (e.g. HTTP/2 frame splitting
/// or recovery from partial sends). After each completion the caller passes the
/// previous [`SendZcKind::Ok`] into [`ResumableSendZcKind::resume`] to obtain the
/// kind for the next submission; the loop terminates when `resume` returns `None`.
pub trait ResumableSendZcKind: SendZcKind + Sized {
    /// Reconstructs the kind from the previous operation's completion result.
    ///
    /// Returns `Some(kind)` when more bytes remain to be sent and `None` when
    /// the underlying buffer has been fully consumed.
    #[must_use]
    fn resume(ok: Self::Ok) -> Option<Self>;
}

impl<B: StableBuf + fmt::Debug + 'static> ResumableSendZcKind for UsingBuf<B> {
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_sent) = ok;
        if buffer.has_remaining() {
            Some(using_buf(buffer))
        } else {
            None
        }
    }
}

/// Operation that sends data from a buffer to a socket without copying into
/// kernel space (zero-copy send).
///
/// Wraps `IORING_OP_SEND_ZC` via `io_uring_prep_send_zc`. The kernel pins the
/// user-space buffer pages and transmits directly from them.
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
#[pin_project]
#[derive(Debug)]
pub struct SendZc<K: SendZcKind> {
    fd: Fd<'static>,
    #[pin]
    kind: K,
    flags: SendFlags,
    zc_flags: SendZcFlags,
    bytes_sent: u64,
}

impl<K: SendZcKind> SendZc<K> {
    /// Creates a new zero-copy send operation.
    ///
    /// - `fd`: the socket file descriptor to send to.
    /// - `kind`: the buffer strategy to use (see [`SendZcKind`] implementations).
    /// - `flags`: flags passed to `send(2)` (e.g. [`SendFlags::NO_SIGNAL`]).
    /// - `zc_flags`: zero-copy-specific flags.
    pub fn new(fd: Fd<'static>, kind: K, flags: SendFlags, zc_flags: SendZcFlags) -> Self {
        Self {
            fd,
            kind,
            flags,
            zc_flags,
            bytes_sent: 0,
        }
    }

    /// Unwraps the inner send kind object.
    #[inline]
    pub fn into_kind(self) -> K {
        self.kind
    }
}

impl<K: SendZcKind> CheckedOp for SendZc<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> Self::Recoverable {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "send_zc to socket {} ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::SendZc
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        this.kind.prepare(sqe, this.fd, *this.flags, *this.zc_flags);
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
        self.project().kind.take_kernel_residual()
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
mod tests {
    use std::pin::pin;

    use mockall::predicate::eq;

    use crate::{
        CqeFlags,
        liburing::io_uring_prep_send_zc_context,
        op::{CheckedOpState, CheckedOpWrapper, FormatDescription, Op, using_buf},
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_prepare_passes_correct_args() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(7);
        let data = &b"hello"[..];
        let mut op = pin!(SendZc::new(
            fd,
            using_buf(data),
            SendFlags::NO_SIGNAL,
            SendZcFlags::default(),
        ));
        assert_eq!(op.op_code(), UringOperation::SendZc);
        assert_eq!(
            FormatDescription(&*op).to_string(),
            format!("send_zc to socket 7 from buffer {:p}", data.as_ptr()),
        );

        let context = io_uring_prep_send_zc_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(7),
                ptr_eq(data.as_ptr().cast_mut().cast()),
                eq(data.len()),
                eq(SendFlags::NO_SIGNAL.bits()),
                eq(SendZcFlags::default().bits()),
            )
            .return_const(());

        op.as_mut().prepare(&mut sqe);
        context.checkpoint();
    }

    #[test_log::test]
    fn test_two_phase_completion() {
        let mut op = pin!(CheckedOpWrapper::new(SendZc::new(
            Fd::from_into_raw_fd(5),
            using_buf(&b"world"[..]),
            SendFlags::default(),
            SendZcFlags::default(),
        )));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_send_zc_context();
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
        let mut op = pin!(CheckedOpWrapper::new(SendZc::new(
            Fd::from_into_raw_fd(5),
            using_buf(&b"hello world"[..]),
            SendFlags::default(),
            SendZcFlags::default(),
        )));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_send_zc_context();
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
    fn test_recover_returns_kind() {
        let mut op = pin!(SendZc::new(
            Fd::from_into_raw_fd(5),
            using_buf(&b"data"[..]),
            SendFlags::default(),
            SendZcFlags::default(),
        ));
        let recovered = op.as_mut().recover();
        assert_eq!(SendZcKind::remaining(&recovered), 4);
    }

    #[test_log::test]
    fn test_intermediate_error_propagates() {
        let mut op = pin!(CheckedOpWrapper::new(SendZc::new(
            Fd::from_into_raw_fd(5),
            using_buf(&b"data"[..]),
            SendFlags::default(),
            SendZcFlags::default(),
        )));

        let mut sqe = Sqe::ZEROED;
        let context = io_uring_prep_send_zc_context();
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
}
