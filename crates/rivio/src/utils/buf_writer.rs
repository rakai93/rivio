//! Buffered writer that wraps an [`AsyncWrite`] to reduce `io_uring`
//! submissions.
//!
//! Many workloads produce small writes (log lines, protocol frames, serialized records).
//! Without buffering, each small write becomes a separate `io_uring` submission.
//! `BufWriter` accumulates writes into an internal buffer and flushes them as larger
//! I/O operations.
//!
//! # Flushing on drop
//!
//! **`BufWriter` does NOT flush on drop.** Because flushing requires an async I/O
//! operation, it cannot be performed in a synchronous `Drop` implementation. Always
//! call [`flush`](BufWriter::flush) explicitly before dropping the writer to ensure
//! all buffered data reaches the underlying writer.
//!
//! # Example
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::utils::buf_writer::BufWriter;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let file = rivio::fs::File::create("output.log").await?;
//!     let mut writer = BufWriter::new(file);
//!
//!     // Multiple small writes are batched into fewer io_uring submissions
//!     writer.write(b"[INFO] request handled\n").await?;
//!
//!     // Flush to ensure data is written before dropping
//!     writer.flush().await?;
//!     Ok(())
//! }
//! ```

use bytes::{Buf, BufMut};

use crate::io::AsyncWrite;
use crate::memory::io::IoBuffer;
use crate::{Error, Result};

/// Default buffer capacity in bytes (8 KiB), matching `std::io::BufWriter`.
const DEFAULT_CAPACITY: usize = 8192;

/// Buffered writer that accumulates small writes and flushes as larger `io_uring` operations.
///
/// `BufWriter<W>` wraps any [`AsyncWrite`] implementor and maintains an internal
/// [`IoBuffer`]. Small writes are copied into the buffer; when the buffer is full or
/// [`flush`](Self::flush) is called, the entire buffer is written to the underlying
/// writer in a single operation.
///
/// # Offset tracking
///
/// `BufWriter` tracks a file offset that advances with each flush. For files, this
/// means sequential writes proceed from where the last flush ended. For sockets, pass
/// offset `0` (the default) since sockets ignore the offset parameter.
///
/// # Example: batched log writing
///
/// ```no_run
/// use rivio::prelude::*;
/// use rivio::utils::buf_writer::BufWriter;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let file = rivio::fs::File::create("events.log").await?;
///     let mut writer = BufWriter::new(file);
///     for i in 0..100 {
///         let line = format!("event {i}\n");
///         writer.write(line.as_bytes()).await?;
///     }
///     writer.flush().await?;
///     Ok(())
/// }
/// ```
pub struct BufWriter<W: AsyncWrite> {
    inner: Option<W>,
    buffer: Option<IoBuffer>,
    capacity: usize,
    offset: u64,
}

impl<W: AsyncWrite> BufWriter<W> {
    /// Creates a new `BufWriter` with the default capacity of 8 KiB.
    pub fn new(inner: W) -> Self {
        Self::with_capacity(DEFAULT_CAPACITY, inner)
    }

    /// Creates a new `BufWriter` with the specified buffer capacity.
    pub fn with_capacity(capacity: usize, inner: W) -> Self {
        Self {
            inner: Some(inner),
            buffer: Some(crate::alloc_io_buffer(capacity)),
            capacity,
            offset: 0,
        }
    }

    /// Returns a reference to the currently buffered (unflushed) data.
    pub fn buffer(&self) -> &[u8] {
        self.buffer.as_ref().map_or(&[], |b| b.chunk())
    }

    /// Consumes the writer, returning the underlying writer.
    ///
    /// Any unflushed data in the internal buffer is **discarded**. Call
    /// [`flush`](Self::flush) before this method if data must not be lost.
    ///
    /// # Panics
    ///
    /// Panics if `into_inner` has already been called.
    pub fn into_inner(mut self) -> W {
        self.buffer = None;
        self.inner.take().expect("writer already consumed")
    }

    /// Returns the current file offset that will be used for the next flush.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Writes all of `data` into the internal buffer, flushing full buffers as needed.
    ///
    /// This method fills the buffer from `data`, flushes once full, and repeats until
    /// all of `data` has been consumed. Full buffers are always flushed immediately to
    /// respect alignment requirements (e.g. direct I/O chunk sizes).
    ///
    /// # Errors
    ///
    /// Returns an error if a flush to the underlying writer fails.
    ///
    /// # Panics
    ///
    /// Panics if called while the internal buffer is in use by another operation.
    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        let mut remaining = data;
        while !remaining.is_empty() {
            let buffer = self.buffer.as_mut().expect("buffer taken during I/O");
            let to_copy = std::cmp::min(remaining.len(), buffer.remaining_mut());
            buffer.put_slice(&remaining[..to_copy]);
            remaining = &remaining[to_copy..];

            if buffer.remaining_mut() == 0 {
                self.flush().await?;
            }
        }
        Ok(())
    }

    /// Flushes the internal buffer to the underlying writer.
    ///
    /// This is a no-op if the buffer is empty.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying write operation fails.
    ///
    /// # Panics
    ///
    /// Panics if called while the internal buffer is in use by another operation.
    pub async fn flush(&mut self) -> Result<()> {
        let buffer = self.buffer.as_ref().expect("buffer taken during I/O");
        if !buffer.has_remaining() {
            return Ok(());
        }

        let mut buffer = self.buffer.take().expect("buffer taken during I/O");
        let inner = self.inner.as_ref().expect("writer already consumed");

        while buffer.has_remaining() {
            match inner.write(self.offset, buffer).await {
                Ok((returned, bytes_written)) => {
                    if bytes_written == 0 {
                        self.buffer = Some(returned);
                        return Err(error_stack::Report::new(Error::WriteZero));
                    }
                    self.offset += bytes_written;
                    buffer = returned;
                }
                Err(err) => {
                    self.buffer = Some(crate::alloc_io_buffer(self.capacity));
                    return Err(err);
                }
            }
        }

        buffer.reset();
        self.buffer = Some(buffer);
        Ok(())
    }
}

impl<W: AsyncWrite> Drop for BufWriter<W> {
    fn drop(&mut self) {
        if self.buffer.as_ref().is_some_and(Buf::has_remaining) {
            tracing::warn!(
                buffered_bytes = self.buffer.as_ref().map_or(0, Buf::remaining),
                "BufWriter dropped with unflushed data — call flush() before dropping"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use rivio_uring::Cqe;
    use rivio_uring::probe::UringOperation;

    use super::*;
    use crate::fs::File;
    use crate::utils::tests::{cqe_with_result, make_executor, sqe_addr_as_slice};

    /// Helper: creates a File suitable for testing (fd=0 from mock open).
    fn mock_file(executor: &crate::utils::tests::TestExecutor) -> File {
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async { File::open("/dev/null").await })
            .unwrap()
            .unwrap()
    }

    #[test_log::test]
    fn test_write_accumulates_in_buffer() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor
            .block_on(async {
                let mut writer = BufWriter::with_capacity(64, file);
                writer.write(b"hello").await.unwrap();
                assert_eq!(writer.buffer(), b"hello");
                writer.write(b" world").await.unwrap();
                assert_eq!(writer.buffer(), b"hello world");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_flush_sends_to_inner() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            let data = sqe_addr_as_slice(sqe);
            assert_eq!(data, b"hello");
            Some(cqe_with_result(5))
        });

        executor
            .block_on(async {
                let mut writer = BufWriter::with_capacity(64, file);
                writer.write(b"hello").await.unwrap();
                writer.flush().await.unwrap();
                assert_eq!(writer.buffer(), []);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_flush_empty_is_noop() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor
            .block_on(async {
                let mut writer = BufWriter::with_capacity(64, file);
                writer.flush().await.unwrap();
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_write_flushes_full_buffer() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            let data = sqe_addr_as_slice(sqe);
            assert_eq!(data, b"abcdefgh");
            Some(cqe_with_result(8))
        });

        executor
            .block_on(async {
                let mut writer = BufWriter::with_capacity(8, file);
                writer.write(b"abcdefgh").await.unwrap();
                assert_eq!(writer.buffer(), []);
                assert_eq!(writer.offset(), 8);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_write_large_data_multiple_flushes() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(i32::try_from(sqe.len).unwrap()))
        });
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(i32::try_from(sqe.len).unwrap()))
        });

        executor
            .block_on(async {
                let mut writer = BufWriter::with_capacity(8, file);
                writer.write(b"abcdefghijklmnopqrst").await.unwrap();
                assert_eq!(writer.buffer(), b"qrst");
                assert_eq!(writer.offset(), 16);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_offset_advances_on_flush() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(i32::try_from(sqe.len).unwrap()))
        });

        executor
            .block_on(async {
                let mut writer = BufWriter::with_capacity(64, file);
                assert_eq!(writer.offset(), 0);
                writer.write(b"12345").await.unwrap();
                writer.flush().await.unwrap();
                assert_eq!(writer.offset(), 5);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_into_inner() {
        let executor = make_executor();
        let file = mock_file(&executor);
        let writer = BufWriter::with_capacity(64, file);
        let _file = writer.into_inner();
    }
}
