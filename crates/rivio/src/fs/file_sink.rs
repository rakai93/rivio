use std::{
    fmt,
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use error_stack::{IntoReport, Report};
use futures_util::{FutureExt, Sink, TryStreamExt, future::LocalBoxFuture, ready};
use pin_project::pin_project;
use rivio_uring::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_write, io_uring_prep_write_fixed},
    op::{FsyncFlags, KernelResidual, WriteKind},
    probe::UringOperation,
};

use crate::{
    Error, Result, io::AsyncWrite, memory::DioBuffer, utils::LocalFuturesUnorderedBounded,
};

use super::{File, IoDescriptor, file::WriteFuture};

/// Writes a file sequentially from start to end.
///
/// Since sequential access to the file is ensured, this struct accepts multiple
/// write operations ("write-behind operations") and awaits them concurrently.
///
/// After all data is received and written, this sink automatically triggers
/// sync and truncate operations.
///
/// The buffers sent to this sink must implement [`DioBuffer`], whose
/// [`dio_chunk`](DioBuffer::dio_chunk) method returns a correctly aligned and
/// sized slice for the write. The sink trusts the trait implementation and
/// writes the full slice; `ftruncate` at close corrects the file to the actual
/// byte count.
///
/// # Type parameter
///
/// The file type `F` can be any type that implements [`AsRef<File>`],
/// [`Into<File>`], and [`IoDescriptor`]. Both [`File`] and
/// [`DioFile`](super::DioFile) satisfy these bounds.
pub struct FileSink<F, B: DioBuffer> {
    file: Option<F>,
    logical_block_size: Option<u64>,
    max_write_behinds: NonZeroUsize,
    writes: LocalFuturesUnorderedBounded<WriteAllFuture<B>>,
    len: u64,
    close: Option<LocalBoxFuture<'static, Result<()>>>,
}

/// Type alias for backward compatibility with code that uses `DioFile`.
pub type DioFileSink<B> = FileSink<super::DioFile, B>;

impl<F, B> FileSink<F, B>
where
    F: AsRef<File> + Into<File> + IoDescriptor,
    B: DioBuffer,
{
    /// Creates a new file sink.
    ///
    /// If the file has I/O requirements (e.g. a [`DioFile`](super::DioFile)),
    /// the sink enforces block-alignment constraints on incoming buffers.
    /// For regular files, no alignment is required.
    #[inline]
    pub fn new(file: F, max_write_behinds: NonZeroUsize) -> Self {
        let logical_block_size = file
            .io_requirements()
            .and_then(|r| r.minimum_write_size)
            .map(|p| p.get() as u64);
        Self {
            file: Some(file),
            logical_block_size,
            max_write_behinds,
            writes: LocalFuturesUnorderedBounded::new(max_write_behinds.get()),
            len: 0,
            close: None,
        }
    }

    /// Returns a reference to the inner file.
    ///
    /// # Panics
    ///
    /// This method panics if the sink is already closed.
    #[inline]
    pub fn file_ref(&self) -> &F {
        self.file.as_ref().expect("`FileSink` already closed")
    }
}

impl<F, B> Sink<B> for FileSink<F, B>
where
    F: AsRef<File> + Into<File> + IoDescriptor + Unpin + 'static,
    B: DioBuffer,
{
    type Error = Report<Error>;

    #[inline]
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.writes.len() < self.max_write_behinds.get() {
            Poll::Ready(Ok(()))
        } else {
            let _ = self.as_mut().poll_flush(cx)?;
            if self.writes.len() < self.max_write_behinds.get() {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
    }

    #[inline]
    fn start_send(mut self: Pin<&mut Self>, item: B) -> Result<()> {
        let chunk = item.dio_chunk();

        debug_assert!(
            !chunk.slice.is_empty(),
            "FileSink received a zero-length buffer"
        );

        if let Some(lbs) = self.logical_block_size {
            debug_assert_eq!(
                (chunk.slice.len() as u64) % lbs,
                0,
                "DioBuffer::dio_chunk() returned a slice whose length ({}) is not a multiple \
                 of the logical block size ({lbs})",
                chunk.slice.len(),
            );

            let last_buffer_seen = !self.len.is_multiple_of(lbs);
            if chunk.initialized < chunk.slice.len() && last_buffer_seen {
                return Err(Error::InvalidWrite.into_report().attach(
                    "the previous buffer's size was not a multiple of the device's block size, \
                    thus it is invalid to send another buffer",
                ));
            }
        }

        let buffer_len = chunk.initialized;
        let offset = self.len;
        let file = self.file_ref();
        let write_all = WriteAllFuture::new(file.as_ref(), offset, item);
        self.writes.push(write_all);
        self.len += buffer_len as u64;
        Ok(())
    }

    #[inline]
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        while ready!(self.writes.try_poll_next_unpin(cx)?).is_some() {}
        Poll::Ready(Ok(()))
    }

    #[inline]
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;

        if self.close.is_none() {
            let file = self.file.take().unwrap();
            let len = self.len;
            let close = async move {
                file.as_ref().fsync(FsyncFlags::DATA_SYNC, ..).await?;
                file.as_ref().ftruncate(len).await?;
                let file: File = file.into();
                file.close().await?;
                Ok(())
            }
            .boxed_local();
            self.close = Some(close);
        }

        self.close.as_mut().unwrap().poll_unpin(cx)
    }
}

/// Future that drives writes to completion, retrying on partial writes until
/// the entire DIO-aligned slice has been written.
#[pin_project]
struct WriteAllFuture<B: DioBuffer> {
    #[pin]
    inner: WriteFuture<'static, DioWrite<B>>,
    file: &'static File,
    base_offset: u64,
    advance: usize,
}

impl<B: DioBuffer> WriteAllFuture<B> {
    fn new(file: &File, offset: u64, buffer: B) -> Self {
        let write = file.write(
            offset,
            DioWrite {
                buffer: Some(buffer),
                advance: 0,
            },
        );
        // SAFETY: The file and the future are both stored in the same `FileSink`
        // struct — the file outlives the future. The lifetime is purely phantom.
        let (write, file): (WriteFuture<'static, _>, &'static File) =
            unsafe { (std::mem::transmute(write), std::mem::transmute(file)) };
        Self {
            inner: write,
            file,
            base_offset: offset,
            advance: 0,
        }
    }
}

impl<B: DioBuffer> Future for WriteAllFuture<B> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        loop {
            let (buffer, bytes_written) = ready!(this.inner.as_mut().poll(cx))?;

            let total_len = buffer.dio_chunk().slice.len();
            #[allow(clippy::cast_possible_truncation)]
            // bytes_written can never exceed total_len which is a usize-sized slice.
            let new_advance = *this.advance + bytes_written as usize;

            if new_advance >= total_len {
                return Poll::Ready(Ok(()));
            }

            // Partial write — issue another write for the remaining data.
            *this.advance = new_advance;
            let offset = *this.base_offset + new_advance as u64;
            let write = this.file.write(
                offset,
                DioWrite {
                    buffer: Some(buffer),
                    advance: new_advance,
                },
            );
            this.inner.set(write);
        }
    }
}

/// A [`WriteKind`] that issues a DIO-aligned write using [`DioBuffer::dio_chunk`].
///
/// The write length is determined entirely by the `dio_chunk()` slice — this type
/// does not perform any padding or alignment computation itself. The `advance`
/// field allows skipping already-written bytes on retry after a partial write.
struct DioWrite<B> {
    buffer: Option<B>,
    advance: usize,
}

impl<B: DioBuffer> fmt::Debug for DioWrite<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.buffer {
            Some(buffer) => write!(f, "DioWrite({buffer:?}, advance={})", self.advance),
            None => write!(f, "DioWrite(<taken>)"),
        }
    }
}

impl<B: DioBuffer> WriteKind for DioWrite<B> {
    type Ok = (B, u64);

    fn remaining(&self) -> usize {
        self.buffer
            .as_ref()
            .map_or(0, |b| b.dio_chunk().slice.len() - self.advance)
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(buffer) = &self.buffer {
            write!(f, "DIO from buffer {buffer:?}")
        } else {
            write!(f, "DIO from buffer <taken>")
        }
    }

    fn op_code(&self) -> UringOperation {
        if self.buffer.as_ref().is_some_and(|b| b.index().is_some()) {
            UringOperation::WriteFixed
        } else {
            UringOperation::Write
        }
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe, fd: &Fd<'static>, offset: u64) {
        let this = self.get_mut();
        let buffer = this
            .buffer
            .as_ref()
            .expect("trying to prepare completed DIO write operation");

        let fd_val = fd.sqe_fd();
        let chunk = buffer.dio_chunk();
        // SAFETY: `advance` is always <= `chunk.slice.len()` as enforced by
        // `WriteAllFuture` which only sets it from the cumulative bytes_written.
        let ptr = unsafe { chunk.slice.as_ptr().add(this.advance) }.cast();
        let len: u32 = (chunk.slice.len() - this.advance)
            .try_into()
            .expect("DIO write buffer too large for u32");

        if let Some(index) = buffer.index() {
            tracing::debug!(
                fd = fd_val,
                ?ptr,
                len,
                index,
                advance = this.advance,
                "DIO write from registered buffer"
            );
            // SAFETY: FFI call. The buffer is pinned (StableBuf) and outlives the
            // operation because it is stored in this struct until complete().
            unsafe {
                io_uring_prep_write_fixed(sqe.as_sqe_ptr(), fd_val, ptr, len, offset, index);
            }
        } else {
            tracing::debug!(
                fd = fd_val,
                ?ptr,
                len,
                advance = this.advance,
                "DIO write from buffer"
            );
            // SAFETY: Same as above.
            unsafe {
                io_uring_prep_write(sqe.as_sqe_ptr(), fd_val, ptr, len, offset);
            }
        }
        if fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete(mut self: Pin<&mut Self>, cqe: &Cqe, _fd: &Fd<'static>) -> Self::Ok {
        let buffer = self
            .buffer
            .take()
            .expect("DIO write completed but buffer already taken");
        #[allow(clippy::cast_sign_loss)]
        // cqe.result is non-negative after .max(0)
        let bytes_written = cqe.result.max(0) as u64;
        (buffer, bytes_written)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .buffer
            .take()
            .expect("recover called but buffer already taken");
        let advance = self.advance;
        DioWrite {
            buffer: Some(buffer),
            advance,
        }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.get_mut();
        let buf = this.buffer.take()?;
        Some(Box::new(buf))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroUsize,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use bytes::BufMut as _;
    use futures_util::SinkExt as _;
    use rivio_uring::{Cqe, probe::UringOperation};

    use crate::{
        fs::{File, device::Device, dio_file::DioFile},
        memory::io::IoBuffer,
        utils::PowerOfTwo,
        utils::tests::{cqe_with_result, make_executor},
    };

    use super::{DioFileSink, FileSink};

    async fn open_mock_file() -> File {
        File::open("/dev/null").await.expect("open should succeed")
    }

    async fn open_mock_dio_file() -> DioFile {
        let file = open_mock_file().await;
        DioFile::from_file_and_device(
            file,
            Device {
                alignment_offset: None,
                // SAFETY: 4096 is a power of two
                physical_block_size: unsafe { PowerOfTwo::new_unchecked(4096) },
                // SAFETY: 512 is a power of two
                logical_block_size: unsafe { PowerOfTwo::new_unchecked(512) },
                minimum_io_size: None,
                optimal_io_size: None,
            },
        )
    }

    #[test_log::test]
    fn test_new_initial_state_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let sink: DioFileSink<IoBuffer> =
                    DioFileSink::new(dio_file, NonZeroUsize::new(4).unwrap());
                assert_eq!(
                    sink.logical_block_size,
                    Some(512),
                    "DIO sink should store the logical block size"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_new_initial_state_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let sink: FileSink<File, IoBuffer> =
                    FileSink::new(file, NonZeroUsize::new(4).unwrap());
                assert_eq!(
                    sink.logical_block_size, None,
                    "regular file sink should have no logical block size"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[cfg(kernel_6_9)]
    fn test_close_empty_completes_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Fsync, Cqe::ZEROED);
        executor.expect_op(UringOperation::Ftruncate, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let mut sink: DioFileSink<IoBuffer> =
                    DioFileSink::new(dio_file, NonZeroUsize::new(4).unwrap());
                sink.close()
                    .await
                    .expect("closing empty DIO sink should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[cfg(kernel_6_9)]
    fn test_close_empty_completes_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Fsync, Cqe::ZEROED);
        executor.expect_op(UringOperation::Ftruncate, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let mut sink: FileSink<File, IoBuffer> =
                    FileSink::new(file, NonZeroUsize::new(4).unwrap());
                sink.close()
                    .await
                    .expect("closing empty file sink should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[cfg(kernel_6_9)]
    fn test_send_one_buffer_and_close_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Write, cqe_with_result(512));
        executor.expect_op(UringOperation::Fsync, Cqe::ZEROED);
        executor.expect_op(UringOperation::Ftruncate, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let mut sink: DioFileSink<IoBuffer> =
                    DioFileSink::new(dio_file, NonZeroUsize::new(4).unwrap());

                let mut buf = sink.file_ref().alloc_dio_buffer(512);
                buf.put_bytes(0u8, 512);

                sink.send(buf)
                    .await
                    .expect("sending one buffer should succeed");
                sink.close()
                    .await
                    .expect("closing after send should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[cfg(kernel_6_9)]
    fn test_send_one_buffer_and_close_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Write, cqe_with_result(512));
        executor.expect_op(UringOperation::Fsync, Cqe::ZEROED);
        executor.expect_op(UringOperation::Ftruncate, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let mut sink: FileSink<File, IoBuffer> =
                    FileSink::new(file, NonZeroUsize::new(4).unwrap());

                let mut buf = sink.file_ref().alloc_io_buffer(512);
                buf.put_bytes(0u8, 512);

                sink.send(buf)
                    .await
                    .expect("sending one buffer should succeed");
                sink.close()
                    .await
                    .expect("closing after send should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_partial_write_retries_remaining_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);

        // Model a chunk size of 8192 (2 * 4096 "page size"). The first write
        // returns only 4096, simulating a partial write. The sink must retry
        // with the remaining 4096 bytes at the correct offset.
        let write_call: &'static AtomicUsize = Box::leak(Box::new(AtomicUsize::new(0)));

        // First write: buffer is 8192 bytes, only 4096 written.
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            write_call.fetch_add(1, Ordering::Relaxed);
            assert_eq!(sqe.len, 8192, "first write should request full 8192 bytes");
            assert_eq!(sqe.off, 0, "first write should start at offset 0");
            Some(cqe_with_result(4096))
        });

        // Second write: remaining 4096 bytes at offset 4096.
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            write_call.fetch_add(1, Ordering::Relaxed);
            assert_eq!(sqe.len, 4096, "retry should request remaining 4096 bytes");
            assert_eq!(sqe.off, 4096, "retry should write at offset 4096");
            Some(cqe_with_result(4096))
        });

        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let mut sink: DioFileSink<IoBuffer> =
                    DioFileSink::new(dio_file, NonZeroUsize::new(4).unwrap());

                let mut buf = sink.file_ref().alloc_dio_buffer(8192);
                buf.put_bytes(0xAB, 8192);

                sink.send(buf)
                    .await
                    .expect("sending buffer with partial write should succeed");
                sink.flush()
                    .await
                    .expect("flushing after partial-write retry should succeed");
            })
            .expect("block_on should succeed");

        assert_eq!(
            write_call.load(Ordering::Relaxed),
            2,
            "partial write must trigger a second write for the remaining data"
        );
    }

    #[test_log::test]
    fn test_partial_write_retries_remaining_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);

        let write_call: &'static AtomicUsize = Box::leak(Box::new(AtomicUsize::new(0)));

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            write_call.fetch_add(1, Ordering::Relaxed);
            assert_eq!(sqe.len, 8192, "first write should request full 8192 bytes");
            assert_eq!(sqe.off, 0, "first write should start at offset 0");
            Some(cqe_with_result(4096))
        });

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            write_call.fetch_add(1, Ordering::Relaxed);
            assert_eq!(sqe.len, 4096, "retry should request remaining 4096 bytes");
            assert_eq!(sqe.off, 4096, "retry should write at offset 4096");
            Some(cqe_with_result(4096))
        });

        executor
            .block_on(async {
                let file = open_mock_file().await;
                let mut sink: FileSink<File, IoBuffer> =
                    FileSink::new(file, NonZeroUsize::new(4).unwrap());

                let mut buf = sink.file_ref().alloc_io_buffer(8192);
                buf.put_bytes(0xAB, 8192);

                sink.send(buf)
                    .await
                    .expect("sending buffer with partial write should succeed");
                sink.flush()
                    .await
                    .expect("flushing after partial-write retry should succeed");
            })
            .expect("block_on should succeed");

        assert_eq!(
            write_call.load(Ordering::Relaxed),
            2,
            "partial write must trigger a second write for the remaining data"
        );
    }
}
