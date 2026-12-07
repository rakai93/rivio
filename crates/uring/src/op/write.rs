use std::{fmt, io::IoSlice, mem::MaybeUninit, pin::Pin};

use bytes::Buf;
use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_write, io_uring_prep_write_fixed, io_uring_prep_writev},
    memory::{StableBuf, registered_slice::Registered},
    op::{UsingBuf, UsingBufRegistered, UsingBufVectored, using_buf, using_buf_registered},
    probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Trait implemented by helpers that define which mechanism is used to write from a buffer.
pub trait WriteKind: fmt::Debug + 'static {
    /// The successful result that is returned once the operation completes.
    type Ok;

    /// Returns the number of bytes remaining to be written.
    #[must_use]
    fn remaining(&self) -> usize;

    /// Formats a description of this operation into the given formatter.
    ///
    /// The passed format should complete a sentence, e.g. "write to file <description>".
    ///
    /// This method has the same signature as [`fmt::Debug`] and [`fmt::Display`].
    ///
    /// # Errors
    ///
    /// Returns an error if the formatter fails to write.
    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// Operation code used by this kind.
    fn op_code(&self) -> UringOperation;

    /// Prepares a SQE for writing from the underlying buffer.
    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64);

    /// Completes the operation and returns the final result.
    fn complete(self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok;

    /// Recovers the write kind from a failed operation.
    ///
    /// Called on the error path to reconstruct the kind before the operation is dropped.
    /// The recovered kind can be passed back for retry.
    fn recover(self: Pin<&mut Self>) -> Self;

    /// Extracts data that the kernel may still reference after cancellation.
    ///
    /// The default returns `None`. Override when the kind owns memory the kernel
    /// may still be reading from or writing to.
    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual;
}

/// Extension trait for [`WriteKind`] implementations that can be re-driven across
/// multiple submissions.
///
/// This trait enables looped, chunked transfers where a single application-level
/// payload is split across several kernel submissions. After each completion the
/// caller passes the previous [`WriteKind::Ok`] into [`ResumableWriteKind::resume`]
/// to obtain the kind for the next submission; the loop terminates when `resume`
/// returns `None`.
pub trait ResumableWriteKind: WriteKind + Sized {
    /// Reconstructs the kind from the previous operation's completion result.
    ///
    /// Returns `Some(kind)` when more bytes remain to be written and `None` when
    /// the underlying buffer has been fully consumed.
    #[must_use]
    fn resume(ok: Self::Ok) -> Option<Self>;
}

impl<B: StableBuf + fmt::Debug + 'static> WriteKind for UsingBuf<B> {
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
        UringOperation::Write
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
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
        let len = chunk.len().try_into().expect("buffer too large");

        tracing::debug!(fd = fd_val, ?buf, len, "Writing from buffer");
        // SAFETY: ffi, and as long as we don't call `Buf::advance` on `self.buffer`,
        // the pointer in `buf` will remain valid.
        unsafe {
            io_uring_prep_write(sqe.as_sqe_ptr(), fd_val, buf, len, offset);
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

        tracing::debug!(fd = fd_val, ?buf, "Wrote {len} bytes");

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
}

impl<B: StableBuf + fmt::Debug + 'static> ResumableWriteKind for UsingBuf<B> {
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_written) = ok;
        if buffer.has_remaining() {
            Some(using_buf(buffer))
        } else {
            None
        }
    }
}

impl<B: Registered + StableBuf + fmt::Debug + 'static> WriteKind for UsingBufRegistered<B> {
    type Ok = (B, u64);

    fn remaining(&self) -> usize {
        WriteKind::remaining(&self.0)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(UsingBuf(Some(buffer)))
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.0.0.as_ref() {
            write!(f, "from buffer {:p}", *buffer)?;
            if let Some(index) = buffer.index() {
                write!(f, " with index {index}")?;
            }
            Ok(())
        } else {
            write!(f, "from buffer <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        if self
            .0
            .0
            .as_ref()
            .is_some_and(|buffer| buffer.index().is_some())
        {
            UringOperation::WriteFixed
        } else {
            UringOperation::Write
        }
    }

    fn prepare(mut self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
        let buffer = self
            .0
            .0
            .as_mut()
            .expect("trying to prepare completed operation");

        // TODO: Make this an Err(WriteZero)
        assert!(
            buffer.has_remaining(),
            "buffer has no remaining data, configuration issue?"
        );

        let index = buffer.index();
        let chunk = buffer.chunk();
        let buf = chunk.as_ptr().cast();
        let len = chunk.len().try_into().expect("buffer too large");

        if let Some(index) = index {
            tracing::debug!(
                fd = fd_val,
                ?buf,
                len,
                index,
                "Writing from registered buffer"
            );
            // SAFETY: ffi, and as long as we don't call `Buf::advance` on `self.buffer`,
            // the pointer in `buf` will remain valid.
            unsafe {
                io_uring_prep_write_fixed(sqe.as_sqe_ptr(), fd_val, buf, len, offset, index);
            }
        } else {
            tracing::debug!(fd = fd_val, ?buf, len, "Writing from buffer");
            // SAFETY: ffi, and as long as we don't call `Buf::advance` on `self.buffer`,
            // the pointer in `buf` will remain valid.
            unsafe {
                io_uring_prep_write(sqe.as_sqe_ptr(), fd_val, buf, len, offset);
            }
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        Pin::new(&mut self.0).complete(cqe, fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().take()?;
        Some(Box::new(buf))
    }
}

impl<B: Registered + StableBuf + fmt::Debug + 'static> ResumableWriteKind
    for UsingBufRegistered<B>
{
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_written) = ok;
        if buffer.has_remaining() {
            Some(using_buf_registered(buffer))
        } else {
            None
        }
    }
}

impl<B: StableBuf + fmt::Debug + 'static, const N: usize> WriteKind for UsingBufVectored<B, N> {
    type Ok = (B, u64);

    fn remaining(&self) -> usize {
        self.buffer.as_ref().map_or(0, Buf::remaining)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .buffer
            .take()
            .expect("recover called but buffer already taken");
        Self {
            buffer: Some(buffer),
            iovecs: [MaybeUninit::uninit(); N],
            nr_vecs: 0,
        }
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = self.buffer.as_ref() {
            write!(f, "from vectored buffer {:p} (N={N})", *buffer)
        } else {
            write!(f, "from vectored buffer <undefined>")
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Writev
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let fd_val = fd.sqe_fd();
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
        // The resulting iovec entries point into memory owned by `buffer`, which is
        // stored in this pinned struct and not mutated until complete().
        let nr_vecs = unsafe {
            let io_slices =
                std::slice::from_raw_parts_mut(this.iovecs.as_mut_ptr().cast::<IoSlice<'_>>(), N);
            buffer.chunks_vectored(io_slices)
        };
        assert!(nr_vecs > 0, "chunks_vectored returned 0 vectors");

        #[allow(clippy::cast_possible_truncation)]
        let nr_vecs = nr_vecs as u32;
        this.nr_vecs = nr_vecs;
        let iovecs_ptr = this.iovecs.as_ptr().cast::<crate::liburing::iovec>();

        tracing::debug!(fd = fd_val, nr_vecs, "Writing from vectored buffer");
        // SAFETY: sqe is valid, fd is valid, iovecs_ptr points to nr_vecs initialized
        // iovec structs that reference memory owned by the buffer.
        unsafe {
            io_uring_prep_writev(sqe.as_sqe_ptr(), fd_val, iovecs_ptr, nr_vecs, offset);
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, fd: &Fd<'static>) -> Self::Ok {
        let fd_val = fd.sqe_fd();
        let mut buffer = self
            .buffer
            .take()
            .expect("operation completed but buffer already taken");

        // The result has been verified and thus is non-negative
        #[allow(clippy::cast_sign_loss)]
        let len = cqe.result as usize;
        tracing::debug!(fd = fd_val, "Wrote {len} bytes (vectored)");

        // Advancing the buffer here is safe because the operation is complete
        // and the kernel no longer references the iovec array.
        buffer.advance(len);

        (buffer.into_buffer(), len as u64)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().buffer.take()?.into_buffer();
        Some(Box::new(buf))
    }
}

/// Operation that writes data from a buffer.
///
/// Wraps the `write(2)` or `write_fixed(2)` syscall via `io_uring`, depending on
/// the buffer kind used. This call attempts to write all remaining bytes from
/// the buffer starting at the given file offset.
///
/// The `Ok` result is `(B, u64)` where `B` is the buffer advanced past the
/// written bytes and `u64` is the number of bytes actually written. A partial
/// write (where the returned count is less than the original buffer length) is
/// not an error; the caller is responsible for retrying if needed.
#[pin_project]
#[derive(Debug)]
pub struct Write<K: WriteKind> {
    fd: Fd<'static>,
    offset: u64,
    #[pin]
    kind: K,
}

impl<K: WriteKind> Write<K> {
    /// Creates a new write operation.
    ///
    /// - `fd`: the file descriptor to write to.
    /// - `offset`: byte offset within the file at which to start writing.
    ///   For sockets and pipes this value is ignored by the kernel.
    /// - `kind`: the buffer strategy to use (see [`WriteKind`] implementations).
    pub fn new(fd: Fd<'static>, offset: u64, kind: K) -> Self {
        Self { fd, offset, kind }
    }

    /// Unwraps the inner write kind object.
    #[inline]
    pub fn into_kind(self) -> K {
        self.kind
    }
}

impl<K: WriteKind + 'static> CheckedOp for Write<K> {
    type Ok = K::Ok;
    type Recoverable = K;

    fn recover(self: Pin<&mut Self>) -> Self::Recoverable {
        self.project().kind.recover()
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "write to fd {} ", self.fd)?;
        self.kind.description(f)
    }

    fn op_code(&self) -> UringOperation {
        self.kind.op_code()
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        this.kind.prepare(sqe, this.fd, *this.offset);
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
    use std::io::IoSlice;

    use bytes::{Buf, BufMut};
    use mockall::predicate::eq;

    use crate::{
        liburing::{
            io_uring_prep_write_context, io_uring_prep_write_fixed_context,
            io_uring_prep_writev_context,
        },
        memory::registered_slice::{Registered, RegisteredSlice},
        op::{FormatDescription, using_buf, using_buf_registered, using_buf_vectored},
        prelude::Cursor,
        tests::utils::{iovecs_eq, ptr_eq},
    };

    use super::*;

    /// A test buffer that produces two chunks for vectored I/O.
    #[derive(Debug)]
    struct TwoChunkBuf {
        a: &'static [u8],
        b: &'static [u8],
        advanced: usize,
    }

    impl TwoChunkBuf {
        fn new(a: &'static [u8], b: &'static [u8]) -> Self {
            Self { a, b, advanced: 0 }
        }
    }

    impl Buf for TwoChunkBuf {
        fn remaining(&self) -> usize {
            self.a.len() + self.b.len() - self.advanced
        }

        fn chunk(&self) -> &[u8] {
            if self.advanced < self.a.len() {
                &self.a[self.advanced..]
            } else {
                &self.b[self.advanced - self.a.len()..]
            }
        }

        fn advance(&mut self, cnt: usize) {
            self.advanced += cnt;
        }

        fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
            let mut n = 0;
            if self.advanced < self.a.len() {
                if n < dst.len() {
                    dst[n] = IoSlice::new(&self.a[self.advanced..]);
                    n += 1;
                }
                if n < dst.len() {
                    dst[n] = IoSlice::new(self.b);
                    n += 1;
                }
            } else if self.advanced < self.a.len() + self.b.len() && n < dst.len() {
                dst[n] = IoSlice::new(&self.b[self.advanced - self.a.len()..]);
                n += 1;
            }
            n
        }
    }

    // SAFETY: TwoChunkBuf is backed by static slices whose addresses never move.
    unsafe impl crate::memory::StableBuf for TwoChunkBuf {}

    #[derive(Debug)]
    struct WriteUnregisteredBuf(&'static [u8]);

    impl Registered for WriteUnregisteredBuf {
        fn index(&self) -> Option<i32> {
            None
        }
    }

    impl Buf for WriteUnregisteredBuf {
        fn remaining(&self) -> usize {
            self.0.len()
        }

        fn chunk(&self) -> &[u8] {
            self.0
        }

        fn advance(&mut self, cnt: usize) {
            self.0 = &self.0[cnt..];
        }
    }

    // SAFETY: Backed by a &'static [u8] — memory has a fixed address for the program's lifetime.
    unsafe impl crate::memory::StableBuf for WriteUnregisteredBuf {}

    #[test_log::test]
    fn test_using_buf() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"foo"[..];
        let mut write = Write::new(fd, 0, using_buf(data));
        assert_eq!(write.op_code(), UringOperation::Write);
        assert_eq!(
            FormatDescription(&write).to_string(),
            format!("write to fd 5 from buffer {:p}", data.as_ptr()),
        );

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_write_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(data.as_ptr().cast_mut().cast()),
                eq(data.len() as u32),
                eq(0),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = data.len() as i32;

        let (remaining, written) = write.as_mut().complete_ok(&mut cqe);
        assert_eq!(remaining, []);
        assert_eq!(written, data.len() as u64);
        assert_eq!(
            FormatDescription(write.as_ref().get_ref()).to_string(),
            "write to fd 5 from buffer <undefined>",
            "description should show <undefined> after buffer was taken by complete_ok"
        );
    }

    #[test_log::test]
    fn test_using_buf_with_remaining() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"foo"[..];
        let mut write = Write::new(fd, 0, using_buf(data));
        assert_eq!(write.op_code(), UringOperation::Write);

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_write_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(data.as_ptr().cast_mut().cast()),
                eq(data.len() as u32),
                eq(0),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 2;

        let (remaining, written) = write.complete_ok(&mut cqe);
        assert_eq!(remaining, b"o");
        assert_eq!(written, 2);
    }

    #[test_log::test]
    fn test_using_buf_registered() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut vec = vec![0u8; 16];
        let data = vec.as_mut_ptr();
        let mut cursor = Cursor::new(RegisteredSlice::new_raw(vec, 3));
        cursor.put(&b"foo"[..]);
        let mut write = Write::new(fd, 0, using_buf_registered(cursor));
        assert_eq!(write.op_code(), UringOperation::WriteFixed);
        assert_eq!(
            FormatDescription(&write).to_string(),
            format!("write to fd 5 from buffer {data:p} with index 3"),
        );

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_write_fixed_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(data.cast()),
                eq(3),
                eq(0),
                eq(3),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 3;

        let (remaining, written) = write.complete_ok(&mut cqe);
        assert_eq!(remaining.as_ref(), []);
        assert_eq!(written, 3);
    }

    #[test_log::test]
    fn test_using_buf_mut_with_remaining() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut vec = vec![0u8; 16];
        let data = vec.as_mut_ptr();
        let mut cursor = Cursor::new(RegisteredSlice::new_raw(vec, 3));
        cursor.put(&b"foo"[..]);
        let mut write = Write::new(fd, 0, using_buf_registered(cursor));
        assert_eq!(write.op_code(), UringOperation::WriteFixed);

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_write_fixed_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(data.cast()),
                eq(3),
                eq(0),
                eq(3),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 2;

        let (remaining, written) = write.complete_ok(&mut cqe);
        assert_eq!(remaining.as_ref(), b"o");
        assert_eq!(written, 2);
    }

    #[test_log::test]
    fn test_using_buf_registered_without_index() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data = WriteUnregisteredBuf(b"foo");
        let addr = data.0.as_ptr();
        let len = data.0.len() as u32;
        let mut write = Write::new(fd, 0, using_buf_registered(data));
        assert_eq!(
            write.op_code(),
            UringOperation::Write,
            "op_code should be Write (not WriteFixed) when buffer has no registered index"
        );
        assert_eq!(
            FormatDescription(&write).to_string(),
            format!("write to fd 5 from buffer {addr:p}"),
            "description should omit index when buffer is not registered"
        );

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_write_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                ptr_eq(addr.cast_mut().cast()),
                eq(len),
                eq(0u64),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 3;

        let (remaining, written) = write.as_mut().complete_ok(&mut cqe);
        assert!(remaining.0.is_empty(), "all data should be written");
        assert_eq!(written, 3);
        assert_eq!(
            FormatDescription(write.as_ref().get_ref()).to_string(),
            "write to fd 5 from buffer <undefined>",
            "description should show <undefined> after buffer was taken by complete_ok"
        );
    }

    #[test_log::test]
    fn test_into_kind_returns_inner_kind() {
        let fd = Fd::from_into_raw_fd(5);
        let data = &b"hello"[..];
        let write = Write::new(fd, 0, using_buf(data));
        let kind = write.into_kind();
        assert!(
            kind.0.is_some(),
            "into_kind should return the WriteKind with its buffer intact"
        );
    }

    #[test_log::test]
    fn test_using_buf_vectored() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let a: &'static [u8] = b"hello";
        let b: &'static [u8] = b" world";
        let buf = TwoChunkBuf::new(a, b);
        let mut write = Write::new(fd, 42, using_buf_vectored::<2, _>(buf));
        assert_eq!(write.op_code(), UringOperation::Writev);
        assert!(
            FormatDescription(&write)
                .to_string()
                .contains("vectored buffer"),
        );

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_writev_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                iovecs_eq(vec![
                    (a.as_ptr().cast_mut().cast(), a.len()),
                    (b.as_ptr().cast_mut().cast(), b.len()),
                ]),
                eq(2u32),
                eq(42u64),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 11; // "hello world" = 11 bytes

        let (remaining, written) = write.as_mut().complete_ok(&mut cqe);
        assert!(!remaining.has_remaining());
        assert_eq!(written, 11);
    }

    #[test_log::test]
    fn test_using_buf_vectored_partial_write() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(7);
        let a: &'static [u8] = b"abc";
        let b: &'static [u8] = b"def";
        let buf = TwoChunkBuf::new(a, b);
        let mut write = Write::new(fd, 0, using_buf_vectored::<2, _>(buf));

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_writev_context();
        context.expect().once().return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 4; // partial: 3 bytes of "abc" + 1 byte of "def"

        let (remaining, written) = write.complete_ok(&mut cqe);
        assert_eq!(remaining.remaining(), 2); // "ef" left
        assert_eq!(written, 4);
    }

    #[test_log::test]
    fn test_using_buf_vectored_single_chunk() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(3);
        let data = &b"single"[..];
        // N=4 but only 1 chunk — should still work
        let mut write = Write::new(fd, 100, using_buf_vectored::<4, _>(data));

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_writev_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(3),
                iovecs_eq(vec![(data.as_ptr().cast_mut().cast(), data.len())]),
                eq(1u32),
                eq(100u64),
            )
            .return_const(());

        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 6;

        let (remaining, written) = write.complete_ok(&mut cqe);
        assert!(!remaining.has_remaining());
        assert_eq!(written, 6);
    }

    #[test_log::test]
    fn test_using_buf_vectored_description_after_complete() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(1);
        let data = &b"x"[..];
        let mut write = Write::new(fd, 0, using_buf_vectored::<1, _>(data));

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_writev_context();
        context.expect().once().return_const(());
        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 1;
        write.as_mut().complete_ok(&mut cqe);

        assert!(
            FormatDescription(write.as_ref().get_ref())
                .to_string()
                .contains("<undefined>"),
        );
    }

    #[test_log::test]
    fn test_resumable_write_kind_using_buf_some_when_remaining() {
        let data: &'static [u8] = b"hello world";
        let resumed = <UsingBuf<&'static [u8]> as ResumableWriteKind>::resume((&data[3..], 3))
            .expect("resume should return Some when buffer still has data");
        assert_eq!(WriteKind::remaining(&resumed), 8);
    }

    #[test_log::test]
    fn test_resumable_write_kind_using_buf_none_when_drained() {
        let empty: &'static [u8] = b"";
        let resumed = <UsingBuf<&'static [u8]> as ResumableWriteKind>::resume((empty, 5));
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_resumable_write_kind_using_buf_registered_some_when_remaining() {
        let mut vec = vec![0u8; 16];
        let mut cursor = Cursor::new(RegisteredSlice::new_raw(vec.split_off(0), 7));
        cursor.put(&b"abc"[..]);
        let resumed =
            <UsingBufRegistered<_> as ResumableWriteKind>::resume((cursor, 0)).expect("Some");
        assert_eq!(WriteKind::remaining(&resumed), 3);
    }

    #[test_log::test]
    fn test_write_take_kernel_residual() {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let data: &'static [u8] = b"hello";
        let mut write = Write::new(fd, 0, using_buf(data));

        let mut write = Pin::new(&mut write);

        let context = io_uring_prep_write_context();
        context.expect().once().return_const(());
        write.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let residual = write.as_mut().take_kernel_residual();
        assert!(
            residual.is_some(),
            "Write should extract buffer as residual"
        );
    }
}
