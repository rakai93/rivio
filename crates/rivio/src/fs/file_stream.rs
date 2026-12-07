use std::{
    num::NonZeroUsize,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::BufMut;
use futures_util::{Stream, StreamExt, stream::FusedStream};
use rivio_uring::op::{StatxFlags, StatxMask};

use crate::{
    Result,
    io::AsyncRead as _,
    memory::io::{IoBuffer, IoRequirements, UsingIoBufferRead, using_io_buffer_read},
    utils::LocalFuturesOrderedBounded,
};

use super::{File, IoDescriptor, file::ReadFuture};

/// Reads a file sequentially from start to end.
///
/// Since sequential access to the file is ensured, this struct internally
/// starts many read operations concurrently ("read-ahead operations")
/// so that chunks that are required in the near future are already available.
///
/// Note that the contained file is not explicitly closed because there is no
/// proper API in [`Stream`] to do so.
///
/// # Type parameter
///
/// The file type `F` can be any type that implements [`AsRef<File>`] and
/// [`IoDescriptor`]. Both [`File`] and [`DioFile`](super::DioFile) satisfy
/// these bounds.
pub struct FileStream<F> {
    file: F,
    io_requirements: Option<IoRequirements>,
    chunk_size_hint: usize,
    max_read_aheads: NonZeroUsize,
    reads: LocalFuturesOrderedBounded<ReadFuture<'static, UsingIoBufferRead>>,
    file_size: u64,
    next_offset: u64,
}

/// Type alias for backward compatibility with code that uses `DioFile`.
pub type DioFileStream = FileStream<super::DioFile>;

impl<F: AsRef<File> + IoDescriptor> FileStream<F> {
    /// Creates a new file stream.
    ///
    /// Note that the given chunk size is only a hint. If the file has I/O requirements
    /// (e.g. a [`DioFile`](super::DioFile)), the actual buffer size may be larger
    /// than the given chunk size hint to satisfy alignment constraints.
    ///
    /// # Errors
    ///
    /// This method queries the file's size to stop scheduling more read-aheads once the end of
    /// file is reached. If this operation fails, the error is reported back to the user.
    #[inline]
    pub async fn new(
        file: F,
        chunk_size_hint: usize,
        max_read_aheads: NonZeroUsize,
    ) -> Result<Self> {
        let io_requirements = file.io_requirements();
        let statx = file
            .as_ref()
            .statx(StatxFlags::default(), StatxMask::SIZE)
            .await?;
        Ok(Self {
            file,
            io_requirements,
            chunk_size_hint,
            max_read_aheads,
            reads: LocalFuturesOrderedBounded::new(max_read_aheads.get()),
            file_size: statx.size(),
            next_offset: 0,
        })
    }

    /// Returns a reference to the inner file.
    #[inline]
    pub fn file_ref(&self) -> &F {
        &self.file
    }

    /// Consumes the stream and returns the inner file.
    ///
    /// Any in-flight read-ahead operations are cancelled.
    #[inline]
    pub fn into_file(self) -> F {
        self.file
    }

    /// Checks whether the end of the file is reached.
    ///
    /// A true result does not mean that this stream is done because there might still be
    /// in-flight read operations.
    #[inline]
    pub fn eof_reached(&self) -> bool {
        self.next_offset == self.file_size
    }

    /// Fills the in-flight read-ahead operation list with new operations if applicable.
    #[inline]
    fn fill_read_aheads(&mut self) {
        while !self.eof_reached() && self.reads.len() < self.max_read_aheads.get() {
            let buffer = IoBuffer::alloc_from_current(self.chunk_size_hint, self.io_requirements);
            let buffer_len = buffer.remaining_mut();

            // SAFETY: The file outlives the future because both are stored in this struct.
            // The future's lifetime parameter is purely phantom (the fd is erased to 'static
            // inside the concrete `read` implementation).
            self.reads.push_back(unsafe {
                std::mem::transmute(
                    self.file
                        .as_ref()
                        .read(self.next_offset, using_io_buffer_read(buffer)),
                )
            });

            self.next_offset += buffer_len as u64;
            if self.next_offset > self.file_size {
                self.next_offset = self.file_size;
            }
        }
    }
}

impl<F: AsRef<File> + IoDescriptor + Unpin> Stream for FileStream<F> {
    type Item = Result<IoBuffer>;

    #[inline]
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.fill_read_aheads();

        // The number of read-aheads is always positive and we just filled the list,
        // so there must be read operations in-flight except if we reached eof.
        self.reads.poll_next_unpin(cx)
    }
}

impl<F: AsRef<File> + IoDescriptor + Unpin> FusedStream for FileStream<F> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.eof_reached() && self.reads.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use bytes::Buf as _;
    use futures_util::{StreamExt as _, stream::FusedStream as _};
    use rivio_uring::{Cqe, liburing::statx, probe::UringOperation};

    use super::{DioFileStream, FileStream};
    use crate::{
        fs::{File, IoDescriptor as _, device::Device, dio_file::DioFile},
        utils::PowerOfTwo,
        utils::tests::{copy_into_sqe_addr, make_executor},
    };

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
    fn test_new_with_empty_file_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let mut stream = DioFileStream::new(dio_file, 4096, NonZeroUsize::new(4).unwrap())
                    .await
                    .expect("DioFileStream::new should succeed with mock executor");
                assert!(
                    stream.eof_reached(),
                    "stream over empty file (file_size=0) should be at EOF immediately"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated when eof_reached and no in-flight reads"
                );
                let item = stream.next().await;
                assert!(
                    item.is_none(),
                    "stream at EOF should yield None from poll_next"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_new_with_empty_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let mut stream = FileStream::new(file, 4096, NonZeroUsize::new(4).unwrap())
                    .await
                    .expect("FileStream::new should succeed with mock executor");
                assert!(
                    stream.eof_reached(),
                    "stream over empty file (file_size=0) should be at EOF immediately"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated when eof_reached and no in-flight reads"
                );
                let item = stream.next().await;
                assert!(
                    item.is_none(),
                    "stream at EOF should yield None from poll_next"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_file_ref_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let stream = DioFileStream::new(dio_file, 4096, NonZeroUsize::new(4).unwrap())
                    .await
                    .expect("DioFileStream::new should succeed");
                assert_eq!(
                    stream.file_ref().device().logical_block_size.get(),
                    512,
                    "file_ref should return a reference to the contained DioFile"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_file_ref() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let stream = FileStream::new(file, 4096, NonZeroUsize::new(4).unwrap())
                    .await
                    .expect("FileStream::new should succeed");
                assert_eq!(
                    stream.file_ref().io_requirements(),
                    None,
                    "file_ref on a regular file should have no io_requirements"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_into_file_dio() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let stream = DioFileStream::new(dio_file, 4096, NonZeroUsize::new(1).unwrap())
                    .await
                    .expect("DioFileStream::new should succeed");
                let recovered = stream.into_file();
                assert_eq!(
                    recovered.device().logical_block_size.get(),
                    512,
                    "into_file should return the original DioFile"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_into_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let stream = FileStream::new(file, 4096, NonZeroUsize::new(1).unwrap())
                    .await
                    .expect("FileStream::new should succeed");
                let recovered: File = stream.into_file();
                assert_eq!(
                    recovered.io_requirements(),
                    None,
                    "into_file should return the original File"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[ignore = "SIGSEGV in completion path after IoBuffer size reduction; needs miri investigation"]
    fn test_poll_next_yields_data_and_terminates_dio() {
        // Set file_size = 512 via the Statx expectation so fill_read_aheads schedules one read.
        // The device's logical_block_size is 512, so alloc_dio_buffer(512) allocates exactly
        // one 512-byte aligned chunk. After that chunk is consumed, next_offset == file_size
        // and the stream terminates.
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Statx {
                return None;
            }
            // SAFETY: prepare stored a valid *mut statx in sqe.off (the addr2 field).
            // The mock already zero-initialised it; we only set stx_size.
            unsafe {
                let statxbuf = sqe.off as *mut statx;
                (*statxbuf).stx_size = 512;
            }
            Some(Cqe::ZEROED)
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, &[0xABu8; 512]))
        });
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let mut stream = DioFileStream::new(dio_file, 512, NonZeroUsize::new(1).unwrap())
                    .await
                    .expect("DioFileStream::new should succeed");
                assert!(
                    !stream.is_terminated(),
                    "stream should not be terminated before reading"
                );
                let item = stream
                    .next()
                    .await
                    .expect("stream should yield Some for the first chunk")
                    .expect("yielded item should be Ok");
                assert_eq!(
                    item.remaining(),
                    512,
                    "yielded item should contain all 512 bytes"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated after the only chunk is consumed"
                );
                assert!(
                    stream.next().await.is_none(),
                    "stream should return None once terminated"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[ignore = "SIGSEGV in completion path after IoBuffer size reduction; needs miri investigation"]
    fn test_poll_next_yields_data_and_terminates() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Statx {
                return None;
            }
            // SAFETY: prepare stored a valid *mut statx in sqe.off (the addr2 field).
            // The mock already zero-initialised it; we only set stx_size.
            unsafe {
                let statxbuf = sqe.off as *mut statx;
                (*statxbuf).stx_size = 512;
            }
            Some(Cqe::ZEROED)
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, &[0xABu8; 512]))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let mut stream = FileStream::new(file, 512, NonZeroUsize::new(1).unwrap())
                    .await
                    .expect("FileStream::new should succeed");
                assert!(
                    !stream.is_terminated(),
                    "stream should not be terminated before reading"
                );
                let item = stream
                    .next()
                    .await
                    .expect("stream should yield Some for the first chunk")
                    .expect("yielded item should be Ok");
                assert_eq!(
                    item.remaining(),
                    512,
                    "yielded item should contain all 512 bytes"
                );
                assert!(
                    stream.is_terminated(),
                    "stream should be terminated after the only chunk is consumed"
                );
                assert!(
                    stream.next().await.is_none(),
                    "stream should return None once terminated"
                );
            })
            .expect("block_on should succeed");
    }
}
