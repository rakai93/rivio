//! Buffered reader that wraps an [`AsyncRead`] to reduce `io_uring` submissions.
//!
//! Many protocols and file formats require reading small amounts of data at a time
//! (line-by-line, field-by-field). Without buffering, each small read becomes a separate
//! `io_uring` submission. `BufReader` issues larger reads into an internal buffer and serves
//! subsequent small reads from that buffer.
//!
//! # Example
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::utils::buf_reader::BufReader;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let file = rivio::fs::File::open("data.txt").await?;
//!     let mut reader = BufReader::new(file);
//!
//!     // Read a line at a time — only issues io_uring reads when the buffer is exhausted
//!     let mut line = String::new();
//!     reader.read_line(&mut line).await?;
//!     Ok(())
//! }
//! ```

use bytes::Buf;

use crate::io::AsyncRead;
use crate::memory::io::IoBuffer;
use crate::{Error, Result};

/// Default buffer capacity in bytes (8 KiB), matching `std::io::BufReader`.
const DEFAULT_CAPACITY: usize = 8192;

/// Buffered reader that issues larger reads and serves smaller reads from an internal buffer.
///
/// `BufReader<R>` wraps any [`AsyncRead`] implementor and maintains an internal [`IoBuffer`].
/// When the buffer is empty and more data is requested, it issues a single large read via the
/// underlying reader, then serves subsequent small reads from the buffered data without
/// additional `io_uring` submissions.
///
/// # Offset tracking
///
/// `BufReader` tracks a file offset that advances with each kernel read. For files, this
/// means sequential reads proceed from where the last one left off. For sockets, pass
/// offset `0` (the default) since sockets ignore the offset parameter.
///
/// # Example: line-by-line reading
///
/// ```no_run
/// use rivio::prelude::*;
/// use rivio::utils::buf_reader::BufReader;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let file = rivio::fs::File::open("log.txt").await?;
///     let mut reader = BufReader::new(file);
///     let mut line = String::new();
///     while reader.read_line(&mut line).await? > 0 {
///         println!("{line}");
///         line.clear();
///     }
///     Ok(())
/// }
/// ```
pub struct BufReader<R: AsyncRead> {
    inner: R,
    buffer: Option<IoBuffer>,
    capacity: usize,
    offset: u64,
}

impl<R: AsyncRead> BufReader<R> {
    /// Creates a new `BufReader` with the default capacity of 8 KiB.
    pub fn new(inner: R) -> Self {
        Self::with_capacity(DEFAULT_CAPACITY, inner)
    }

    /// Creates a new `BufReader` with the specified buffer capacity.
    pub fn with_capacity(capacity: usize, inner: R) -> Self {
        Self {
            inner,
            buffer: Some(crate::alloc_io_buffer(capacity)),
            capacity,
            offset: 0,
        }
    }

    /// Returns a reference to the currently buffered data.
    ///
    /// This returns the bytes that have been read from the underlying reader but not yet
    /// consumed via [`consume`](Self::consume) or higher-level read methods.
    pub fn buffer(&self) -> &[u8] {
        self.buffer.as_ref().map_or(&[], |b| b.chunk())
    }

    /// Consumes the wrapper, returning the underlying reader.
    ///
    /// Any data remaining in the internal buffer is discarded.
    pub fn into_inner(self) -> R {
        self.inner
    }

    /// Returns the current file offset that will be used for the next kernel read.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Fills the internal buffer if it is empty, then returns a slice of available data.
    ///
    /// If the buffer already contains unconsumed data, this returns immediately without
    /// issuing an I/O operation. Otherwise it reads from the underlying reader.
    ///
    /// Returns an empty slice on EOF.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying read operation fails.
    ///
    /// # Panics
    ///
    /// Panics if called while the buffer is in use by another operation (should not happen
    /// in normal single-threaded usage).
    pub async fn fill_buf(&mut self) -> Result<&[u8]> {
        let buffer = self.buffer.as_ref().expect("buffer taken during I/O");
        if !buffer.has_remaining() {
            let mut buffer = self.buffer.take().expect("buffer taken during I/O");
            buffer.reset();

            match self.inner.read(self.offset, buffer).await {
                Ok(returned) => {
                    let bytes_read = returned.remaining();
                    self.offset += bytes_read as u64;
                    self.buffer = Some(returned);
                }
                Err(err) => {
                    self.buffer = Some(crate::alloc_io_buffer(self.capacity));
                    return Err(err);
                }
            }
        }
        Ok(self
            .buffer
            .as_ref()
            .expect("buffer taken during I/O")
            .chunk())
    }

    /// Marks `n` bytes as consumed from the internal buffer.
    ///
    /// Subsequent calls to [`fill_buf`](Self::fill_buf) or read methods will skip these bytes.
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds the number of currently buffered bytes.
    pub fn consume(&mut self, n: usize) {
        self.buffer
            .as_mut()
            .expect("buffer taken during I/O")
            .advance(n);
    }

    /// Reads exactly `buf.len()` bytes into `buf`, filling the internal buffer as needed.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnexpectedEof`] if EOF is reached before `buf` is filled.
    pub async fn read_exact(&mut self, buf: &mut [u8]) -> Result<()> {
        let mut filled = 0;
        while filled < buf.len() {
            let available = self.fill_buf().await?;
            if available.is_empty() {
                return Err(error_stack::Report::new(Error::UnexpectedEof));
            }
            let to_copy = std::cmp::min(available.len(), buf.len() - filled);
            buf[filled..filled + to_copy].copy_from_slice(&available[..to_copy]);
            self.consume(to_copy);
            filled += to_copy;
        }
        Ok(())
    }

    /// Reads bytes until `delimiter` is found or EOF, appending them to `buf`.
    ///
    /// The delimiter byte is included in `buf` if found. Returns the number of bytes
    /// appended (including the delimiter), or `0` on immediate EOF.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying read operation fails.
    pub async fn read_until(&mut self, delimiter: u8, buf: &mut Vec<u8>) -> Result<usize> {
        let mut total = 0;
        loop {
            let available = self.fill_buf().await?;
            if available.is_empty() {
                return Ok(total);
            }
            if let Some(pos) = available.iter().position(|&b| b == delimiter) {
                buf.extend_from_slice(&available[..=pos]);
                let consumed = pos + 1;
                self.consume(consumed);
                total += consumed;
                return Ok(total);
            }
            let len = available.len();
            buf.extend_from_slice(available);
            self.consume(len);
            total += len;
        }
    }

    /// Reads a line (until `\n` or EOF), appending it to `buf`.
    ///
    /// The newline character is included in `buf` if found. Returns the number of bytes
    /// appended, or `0` on immediate EOF.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying read fails or if the read bytes are not valid UTF-8.
    pub async fn read_line(&mut self, buf: &mut String) -> Result<usize> {
        let mut bytes = Vec::new();
        let n = self.read_until(b'\n', &mut bytes).await?;
        if n == 0 {
            return Ok(0);
        }
        match std::str::from_utf8(&bytes) {
            Ok(s) => {
                buf.push_str(s);
                Ok(n)
            }
            Err(_) => Err(error_stack::Report::new(Error::InvalidUtf8)),
        }
    }
}

#[cfg(test)]
mod tests {
    use rivio_uring::Cqe;
    use rivio_uring::probe::UringOperation;

    use super::*;
    use crate::fs::File;
    use crate::utils::tests::{copy_into_sqe_addr, cqe_with_result, make_executor};

    /// Helper: creates a File suitable for testing (fd=0 from mock open).
    fn mock_file(executor: &crate::utils::tests::TestExecutor) -> File {
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async { File::open("/dev/null").await })
            .unwrap()
            .unwrap()
    }

    #[test_log::test]
    fn test_fill_buf_returns_data() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello world"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let data = reader.fill_buf().await.unwrap();
                assert_eq!(data, b"hello world");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_consume_advances_buffer() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello world"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                reader.fill_buf().await.unwrap();
                reader.consume(6);
                assert_eq!(reader.buffer(), b"world");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_fill_buf_refills_when_exhausted() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"first"))
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"second"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let data = reader.fill_buf().await.unwrap();
                assert_eq!(data, b"first");
                reader.consume(5);

                let data = reader.fill_buf().await.unwrap();
                assert_eq!(data, b"second");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_fill_buf_eof() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_op(UringOperation::Read, cqe_with_result(0));

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let data = reader.fill_buf().await.unwrap();
                assert_eq!(data, []);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_exact_within_buffer() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello world"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let mut buf = [0u8; 5];
                reader.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"hello");
                assert_eq!(reader.buffer(), b" world");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_exact_spanning_fills() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"abc"))
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"defgh"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(8, file);
                let mut buf = [0u8; 7];
                reader.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"abcdefg");
                assert_eq!(reader.buffer(), b"h");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_exact_eof_error() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"abc"))
        });
        executor.expect_op(UringOperation::Read, cqe_with_result(0));

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let mut buf = [0u8; 10];
                let err = reader.read_exact(&mut buf).await.unwrap_err();
                assert!(
                    err.current_context().to_string().contains("unexpected end"),
                    "expected UnexpectedEof error"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_until_delimiter_found() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello\nworld"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let mut buf = Vec::new();
                let n = reader.read_until(b'\n', &mut buf).await.unwrap();
                assert_eq!(n, 6);
                assert_eq!(&buf, b"hello\n");
                assert_eq!(reader.buffer(), b"world");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_until_delimiter_spans_fills() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"no delim"))
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"iter\nrest"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(16, file);
                let mut buf = Vec::new();
                let n = reader.read_until(b'\n', &mut buf).await.unwrap();
                assert_eq!(n, 13); // "no delim" (8) + "iter\n" (5)
                assert_eq!(&buf, b"no delimiter\n");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_until_eof() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"no newline"))
        });
        executor.expect_op(UringOperation::Read, cqe_with_result(0));

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let mut buf = Vec::new();
                let n = reader.read_until(b'\n', &mut buf).await.unwrap();
                assert_eq!(n, 10);
                assert_eq!(&buf, b"no newline");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_line() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"first line\nsecond"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let mut line = String::new();
                let n = reader.read_line(&mut line).await.unwrap();
                assert_eq!(n, 11);
                assert_eq!(line, "first line\n");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_read_line_eof() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_op(UringOperation::Read, cqe_with_result(0));

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                let mut line = String::new();
                let n = reader.read_line(&mut line).await.unwrap();
                assert_eq!(n, 0);
                assert_eq!(line, "");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_offset_advances() {
        let executor = make_executor();
        let file = mock_file(&executor);

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"12345"))
        });

        executor
            .block_on(async {
                let mut reader = BufReader::with_capacity(64, file);
                assert_eq!(reader.offset(), 0);
                reader.fill_buf().await.unwrap();
                assert_eq!(reader.offset(), 5);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_into_inner() {
        let executor = make_executor();
        let file = mock_file(&executor);
        let reader = BufReader::with_capacity(64, file);
        let _file = reader.into_inner();
    }
}
