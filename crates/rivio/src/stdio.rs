//! Asynchronous standard I/O handles.
//!
//! This module provides async access to standard input, output, and error streams
//! via `io_uring`'s `IORING_OP_READ` and `IORING_OP_WRITE`. Unlike traditional async
//! runtimes that offload stdio to a blocking thread pool, rivio submits operations
//! directly to `io_uring` — the kernel handles any blocking internally without stalling
//! the submission thread.
//!
//! # Types
//!
//! - [`Stdin`] — async handle to standard input (fd 0), implements [`AsyncRead`]
//! - [`Stdout`] — async handle to standard output (fd 1), implements [`AsyncWrite`]
//! - [`Stderr`] — async handle to standard error (fd 2), implements [`AsyncWrite`]
//!
//! # Design
//!
//! These types are **non-owning**: they never close the underlying file descriptor on drop.
//! Standard I/O fds are process-global resources and must remain open. Each call to
//! [`stdin()`], [`stdout()`], or [`stderr()`] returns an independent handle — users who need
//! shared access can wrap in `Rc`.
//!
//! Because these types implement the standard rivio I/O traits, they compose naturally
//! with any generic code over [`AsyncRead`] / [`AsyncWrite`].
//!
//! # Offset Handling
//!
//! For pipes and terminals (the common case for stdio), the offset parameter is ignored
//! by the kernel — pass `0`. For redirected files (e.g. `./program < file.txt`), the
//! offset enables seekable behavior.
//!
//! # Examples
//!
//! ## Writing to stdout
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::stdio;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let out = stdio::stdout();
//!     out.write_all(0, &b"hello, world!\n"[..]).await?;
//!     rivio::Result::Ok(())
//! })??;
//! # Ok(())
//! # }
//! ```
//!
//! ## Reading from stdin
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::stdio;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let input = stdio::stdin();
//!     let buffer = input.read(0, using_io_buffer_read(rivio::alloc_io_buffer(4096))).await?;
//!     // Process buffer contents...
//!     rivio::Result::Ok(())
//! })??;
//! # Ok(())
//! # }
//! ```

use std::os::fd::{AsRawFd, RawFd};

#[cfg(kernel_6_1)]
use std::fmt::Debug;

use rivio_uring::fd::Fd;
use rivio_uring::op::{IntoReadKind, IntoWriteKind, ReadKind, WriteKind};

#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, UsingGroup};

use crate::executor::Executor;
use crate::fs::file::{ReadFuture, WriteFuture};
use crate::io::{AsyncRead, AsyncWrite};

#[cfg(kernel_6_1)]
use crate::fs::file::ReadManyStream;

/// Async handle to standard input (fd 0).
///
/// This type provides async read access to stdin via `io_uring`. It is non-owning:
/// dropping a `Stdin` handle never closes fd 0.
///
/// Obtain a handle via [`stdin()`].
pub struct Stdin {
    fd: RawFd,
    executor: Executor,
}

/// Returns an async handle to standard input (fd 0).
///
/// Each call returns an independent handle. The handle is cheap to create
/// (no allocation or kernel registration) and never closes the underlying fd.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// use rivio::prelude::*;
/// use rivio::stdio;
///
/// # async fn example() -> rivio::Result<()> {
/// let input = stdio::stdin();
/// let buf = input.read(0, using_io_buffer_read(rivio::alloc_io_buffer(1024))).await?;
/// # Ok(())
/// # }
/// ```
pub fn stdin() -> Stdin {
    let executor = Executor::current().expect("`stdin()` called outside of an executor");
    Stdin {
        fd: libc::STDIN_FILENO,
        executor,
    }
}

impl Stdin {
    /// Creates a `Stdin` handle wrapping the given raw file descriptor.
    ///
    /// This is useful for testing or wrapping the read end of a pipe.
    /// The handle is non-owning: it never closes the fd on drop.
    ///
    /// # Panics
    ///
    /// Panics if called outside of an executor.
    pub fn from_raw_fd(fd: RawFd) -> Self {
        let executor =
            Executor::current().expect("`Stdin::from_raw_fd` called outside of an executor");
        Self { fd, executor }
    }

    /// Returns a [`Fd`] token for use in `io_uring` operations.
    #[inline]
    fn token(&self) -> Fd<'_> {
        Fd::raw(self.fd)
    }

    #[cfg(test)]
    fn from_parts(fd: RawFd, executor: Executor) -> Self {
        Self { fd, executor }
    }
}

impl std::fmt::Debug for Stdin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stdin")
            .field("fd", &self.fd)
            .finish_non_exhaustive()
    }
}

impl AsRawFd for Stdin {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl AsyncRead for Stdin {
    type ReadFuture<'s, K: ReadKind>
        = ReadFuture<'s, K>
    where
        Self: 's;

    #[cfg(kernel_6_1)]
    type ReadManyStream<'s, S: ProvidedBufferSource + Debug + Unpin + 'static>
        = ReadManyStream<'s, S>
    where
        Self: 's;

    fn read<K: IntoReadKind>(&self, offset: u64, kind: K) -> Self::ReadFuture<'_, K::Kind> {
        ReadFuture::new(
            self.executor.clone(),
            self.token(),
            offset,
            kind.into_read_kind(),
        )
    }

    #[cfg(kernel_6_1)]
    fn read_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        offset: u64,
        group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S> {
        ReadManyStream::new(self.executor.clone(), self.token(), offset, group)
    }
}

macro_rules! impl_write_handle {
    ($name:ident) => {
        impl $name {
            /// Creates a handle wrapping the given raw file descriptor.
            ///
            /// This is useful for testing or wrapping the write end of a pipe.
            /// The handle is non-owning: it never closes the fd on drop.
            ///
            /// # Panics
            ///
            /// Panics if called outside of an executor.
            pub fn from_raw_fd(fd: RawFd) -> Self {
                let executor = Executor::current().expect(concat!(
                    "`",
                    stringify!($name),
                    "::from_raw_fd` called outside of an executor"
                ));
                Self { fd, executor }
            }

            /// Returns a [`Fd`] token for use in `io_uring` operations.
            #[inline]
            fn token(&self) -> Fd<'_> {
                Fd::raw(self.fd)
            }

            #[cfg(test)]
            fn from_parts(fd: RawFd, executor: Executor) -> Self {
                Self { fd, executor }
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("fd", &self.fd)
                    .finish_non_exhaustive()
            }
        }

        impl AsRawFd for $name {
            #[inline]
            fn as_raw_fd(&self) -> RawFd {
                self.fd
            }
        }

        impl AsyncWrite for $name {
            type WriteFuture<'s, K: WriteKind>
                = WriteFuture<'s, K>
            where
                Self: 's;

            fn write<K: IntoWriteKind>(
                &self,
                offset: u64,
                kind: K,
            ) -> Self::WriteFuture<'_, K::Kind> {
                WriteFuture::new(
                    self.executor.clone(),
                    self.token(),
                    offset,
                    kind.into_write_kind(),
                )
            }
        }
    };
}

/// Async handle to standard output (fd 1).
///
/// This type provides async write access to stdout via `io_uring`. It is non-owning:
/// dropping a `Stdout` handle never closes fd 1.
///
/// Obtain a handle via [`stdout()`].
pub struct Stdout {
    fd: RawFd,
    executor: Executor,
}

/// Returns an async handle to standard output (fd 1).
///
/// Each call returns an independent handle. The handle is cheap to create
/// (no allocation or kernel registration) and never closes the underlying fd.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// use rivio::prelude::*;
/// use rivio::stdio;
///
/// # async fn example() -> rivio::Result<()> {
/// let out = stdio::stdout();
/// out.write_all(0, &b"hello\n"[..]).await?;
/// # Ok(())
/// # }
/// ```
pub fn stdout() -> Stdout {
    let executor = Executor::current().expect("`stdout()` called outside of an executor");
    Stdout {
        fd: libc::STDOUT_FILENO,
        executor,
    }
}

impl_write_handle!(Stdout);

/// Async handle to standard error (fd 2).
///
/// This type provides async write access to stderr via `io_uring`. It is non-owning:
/// dropping a `Stderr` handle never closes fd 2.
///
/// Obtain a handle via [`stderr()`].
pub struct Stderr {
    fd: RawFd,
    executor: Executor,
}

/// Returns an async handle to standard error (fd 2).
///
/// Each call returns an independent handle. The handle is cheap to create
/// (no allocation or kernel registration) and never closes the underlying fd.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// use rivio::prelude::*;
/// use rivio::stdio;
///
/// # async fn example() -> rivio::Result<()> {
/// let err = stdio::stderr();
/// err.write_all(0, &b"error occurred\n"[..]).await?;
/// # Ok(())
/// # }
/// ```
pub fn stderr() -> Stderr {
    let executor = Executor::current().expect("`stderr()` called outside of an executor");
    Stderr {
        fd: libc::STDERR_FILENO,
        executor,
    }
}

impl_write_handle!(Stderr);

#[cfg(test)]
mod tests {
    use rivio_uring::memory::cursor::Cursor;
    use rivio_uring::op::{using_buf, using_buf_mut};
    use rivio_uring::probe::UringOperation;

    use super::*;
    use crate::utils::tests::{TestExecutor, copy_into_sqe_addr, make_executor, sqe_addr_as_slice};

    fn make_stdin(executor: &TestExecutor) -> Stdin {
        Stdin::from_parts(libc::STDIN_FILENO, (*executor).clone())
    }

    fn make_stdout(executor: &TestExecutor) -> Stdout {
        Stdout::from_parts(libc::STDOUT_FILENO, (*executor).clone())
    }

    fn make_stderr(executor: &TestExecutor) -> Stderr {
        Stderr::from_parts(libc::STDERR_FILENO, (*executor).clone())
    }

    #[test_log::test]
    #[should_panic(expected = "`stdin()` called outside of an executor")]
    fn test_stdin_panics_outside_executor() {
        let _ = stdin();
    }

    #[test_log::test]
    #[should_panic(expected = "`stdout()` called outside of an executor")]
    fn test_stdout_panics_outside_executor() {
        let _ = stdout();
    }

    #[test_log::test]
    #[should_panic(expected = "`stderr()` called outside of an executor")]
    fn test_stderr_panics_outside_executor() {
        let _ = stderr();
    }

    #[test_log::test]
    fn test_stdin_as_raw_fd() {
        let executor = make_executor();
        executor
            .block_on(async {
                let input = stdin();
                assert_eq!(input.as_raw_fd(), 0, "stdin should be fd 0");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stdout_as_raw_fd() {
        let executor = make_executor();
        executor
            .block_on(async {
                let out = stdout();
                assert_eq!(out.as_raw_fd(), 1, "stdout should be fd 1");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stderr_as_raw_fd() {
        let executor = make_executor();
        executor
            .block_on(async {
                let err = stderr();
                assert_eq!(err.as_raw_fd(), 2, "stderr should be fd 2");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stdin_read() {
        let executor = make_executor();
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello"))
        });

        executor
            .block_on(async {
                let input = make_stdin(&executor);
                let buf = Cursor::new(vec![0u8; 16]);
                let result = input
                    .read(0, using_buf_mut(buf))
                    .await
                    .expect("read should succeed");
                assert_eq!(result.as_ref(), b"hello", "should read expected data");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stdout_write() {
        let executor = make_executor();
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            let data = sqe_addr_as_slice(sqe);
            assert_eq!(data, b"world", "write should contain expected data");
            Some(crate::utils::tests::cqe_with_result(
                i32::try_from(data.len()).expect("data length exceeds i32::MAX"),
            ))
        });

        executor
            .block_on(async {
                let out = make_stdout(&executor);
                out.write(0, using_buf(b"world".as_slice()))
                    .await
                    .expect("write should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stderr_write() {
        let executor = make_executor();
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            let data = sqe_addr_as_slice(sqe);
            assert_eq!(data, b"error msg", "write should contain expected data");
            Some(crate::utils::tests::cqe_with_result(
                i32::try_from(data.len()).expect("data length exceeds i32::MAX"),
            ))
        });

        executor
            .block_on(async {
                let err = make_stderr(&executor);
                err.write(0, using_buf(b"error msg".as_slice()))
                    .await
                    .expect("write should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stdout_write_all_handles_partial_write() {
        let executor = make_executor();

        // First write returns only 3 bytes written (partial)
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(crate::utils::tests::cqe_with_result(3))
        });
        // Second write completes the remaining 2 bytes
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            let data = sqe_addr_as_slice(sqe);
            assert_eq!(data, b"lo", "second write should contain remaining bytes");
            Some(crate::utils::tests::cqe_with_result(
                i32::try_from(data.len()).expect("data length exceeds i32::MAX"),
            ))
        });

        executor
            .block_on(async {
                let out = make_stdout(&executor);
                out.write_all(0, &b"hello"[..])
                    .await
                    .expect("write_all should succeed");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stdin_debug_format() {
        let executor = make_executor();
        executor
            .block_on(async {
                let input = stdin();
                let debug = format!("{input:?}");
                assert!(
                    debug.contains("Stdin"),
                    "debug output should contain type name"
                );
                assert!(debug.contains("fd: 0"), "debug output should show fd 0");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stdout_debug_format() {
        let executor = make_executor();
        executor
            .block_on(async {
                let out = stdout();
                let debug = format!("{out:?}");
                assert!(
                    debug.contains("Stdout"),
                    "debug output should contain type name"
                );
                assert!(debug.contains("fd: 1"), "debug output should show fd 1");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_multiple_stdin_handles() {
        let executor = make_executor();
        executor
            .block_on(async {
                let a = stdin();
                let b = stdin();
                assert_eq!(
                    a.as_raw_fd(),
                    b.as_raw_fd(),
                    "both handles should wrap fd 0"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_drop_does_not_close_fd() {
        let executor = make_executor();
        // Enable strict mode — any unexpected op would panic
        executor.expect_sqe(|sqe| {
            // Only allow Read ops (from the notifier), reject anything else
            if sqe.opcode == UringOperation::Read {
                return None; // skip notifier reads
            }
            panic!(
                "unexpected operation {:?} submitted (stdio drop should not close fd)",
                sqe.opcode
            );
        });

        executor
            .block_on(async {
                let input = make_stdin(&executor);
                let out = make_stdout(&executor);
                let err = make_stderr(&executor);
                drop(input);
                drop(out);
                drop(err);
                // If we reach here without panic, no close was submitted
            })
            .expect("block_on should succeed");
    }
}
