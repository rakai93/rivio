//! Zero-copy data transfer via `splice(2)` and a higher-level [`sendfile`] helper.
//!
//! # Overview
//!
//! The [`splice`] function transfers data between two file descriptors without
//! copying through user space. At least one side must be a pipe. The common
//! use case is zero-copy file serving:
//!
//! 1. Splice from a file into a pipe (kernel copies page references)
//! 2. Splice from the pipe into a socket (kernel sends directly from page cache)
//!
//! The [`sendfile`] helper encapsulates this pattern, creating a temporary pipe
//! and driving the transfer loop.
//!
//! When the destination socket has kTLS enabled, the kernel transparently
//! encrypts the data — achieving zero-copy encrypted file serving.

use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Future;
use pin_project::pin_project;
use rivio_uring::fd::{AsFd, Fd};
use rivio_uring::op::{Splice, SpliceFlags};

use crate::Result;
use crate::executor::Executor;
use crate::fs::IoDescriptor;
use crate::op_future::OpFuture;
use crate::pipe::pipe;

/// Default chunk size used by [`sendfile`].
///
/// The Linux kernel default pipe capacity is 64 KiB (16 pages). We use 1 MiB
/// to reduce the number of splice round-trips for large files while remaining
/// reasonable in memory usage.
const SENDFILE_CHUNK_SIZE: u32 = 1024 * 1024;

/// Future for a single [`Splice`] operation.
///
/// Returned by the free function [`splice`]. Resolves to the number of bytes
/// actually transferred.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SpliceFuture<'a> {
    #[pin]
    f: OpFuture<Splice>,
    _lifetime: PhantomData<&'a ()>,
}

impl<'a> SpliceFuture<'a> {
    fn new(
        executor: Executor,
        fd_in: Fd<'a>,
        off_in: i64,
        fd_out: Fd<'a>,
        off_out: i64,
        nbytes: u32,
        flags: SpliceFlags,
    ) -> Self {
        // SAFETY: The lifetime 'a ties this future to the fd owners, guaranteeing
        // both fds outlive the operation.
        let fd_in = unsafe { fd_in.erase_lifetime() };
        // SAFETY: Same as above — 'a guarantees fd_out's owner outlives this future.
        let fd_out = unsafe { fd_out.erase_lifetime() };
        Self {
            f: OpFuture::new(
                executor,
                Splice::new(fd_in, off_in, fd_out, off_out, nbytes, flags),
            ),
            _lifetime: PhantomData,
        }
    }
}

impl Future for SpliceFuture<'_> {
    type Output = Result<u32>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

/// Submits a single splice operation transferring up to `nbytes` between two
/// file descriptors.
///
/// At least one of `src` or `dest` must be a pipe. See the
/// [`splice(2)` man page](https://www.man7.org/linux/man-pages/man2/splice.2.html)
/// for offset semantics.
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn splice<'a>(
    src: &'a impl AsFd,
    off_in: i64,
    dest: &'a impl AsFd,
    off_out: i64,
    nbytes: u32,
    flags: SpliceFlags,
) -> SpliceFuture<'a> {
    let executor = Executor::current().expect("`splice` called outside of an executor");
    SpliceFuture::new(
        executor,
        src.as_fd(),
        off_in,
        dest.as_fd(),
        off_out,
        nbytes,
        flags,
    )
}

/// Transfers exactly `nbytes` between two file descriptors, retrying on short
/// splices.
///
/// Loops [`splice`] until `nbytes` total bytes have been transferred or the
/// source signals EOF (splice returns 0). When `off_in` is non-negative (a file
/// offset), it is advanced by the number of bytes transferred on each iteration.
/// When `off_in` is `-1` (pipe), it is left as-is since the kernel tracks the
/// pipe position internally.
///
/// Returns the total number of bytes transferred. A return value less than
/// `nbytes` indicates EOF was reached before all bytes could be transferred.
///
/// # Deadlock warning
///
/// Do **not** use this to fill a pipe from a file when `nbytes` may exceed the
/// pipe capacity (typically 64 KiB). The kernel will block waiting for pipe
/// space that nobody is draining. Use a single [`splice`] call for file→pipe,
/// then `splice_all` for pipe→destination.
///
/// Safe use cases:
/// - **Pipe → socket/file**: the destination can always accept more data.
/// - **File → pipe** when `nbytes ≤ pipe capacity`: guaranteed to fit.
///
/// # Errors
///
/// Returns an error if any individual splice operation fails (e.g. broken pipe,
/// connection reset).
///
/// # Panics
///
/// Panics if called outside of an executor.
pub async fn splice_all(
    src: &impl AsFd,
    off_in: i64,
    dest: &impl AsFd,
    off_out: i64,
    nbytes: u32,
    flags: SpliceFlags,
) -> Result<u32> {
    let mut transferred: u32 = 0;
    let mut current_off_in = off_in;
    let mut current_off_out = off_out;

    while transferred < nbytes {
        let remaining = nbytes - transferred;
        let n = splice(src, current_off_in, dest, current_off_out, remaining, flags).await?;
        if n == 0 {
            break;
        }
        transferred += n;
        if current_off_in >= 0 {
            current_off_in += i64::from(n);
        }
        if current_off_out >= 0 {
            current_off_out += i64::from(n);
        }
    }

    Ok(transferred)
}

/// Transfers file contents to a destination using zero-copy splice through a pipe.
///
/// This is the `io_uring` equivalent of `sendfile(2)`. The data flows:
/// `src → pipe → dest` without ever being copied into user space. When the
/// destination socket has kTLS enabled, the kernel encrypts the data
/// transparently.
///
/// When `src` reports [`IoRequirements`](crate::memory::io::IoRequirements)
/// (e.g. a [`DioFile`](crate::fs::DioFile)), the transfer loop automatically
/// aligns splice chunk sizes to the device block size and handles the tail
/// correctly: the last block is read in full from the file, but only the
/// remaining bytes are forwarded to the destination.
///
/// Returns the total number of bytes transferred.
///
/// # Arguments
///
/// - `src` — source (typically a file) to read from.
/// - `dest` — destination (typically a socket) to write to.
/// - `offset` — byte offset within the source to start reading from.
/// - `len` — total number of bytes to transfer.
///
/// # Errors
///
/// Returns an error if pipe creation fails or if any splice operation fails
/// (e.g. broken pipe, connection reset).
///
/// # Panics
///
/// Panics if called outside of an executor.
pub async fn sendfile(
    src: &impl IoDescriptor,
    dest: &impl AsFd,
    offset: u64,
    len: u64,
) -> Result<u64> {
    #[allow(clippy::cast_possible_truncation)] // block sizes always fit in u32
    let block_size = src
        .io_requirements()
        .and_then(|req| req.minimum_write_size)
        .map_or(1u32, |p| p.get() as u32);

    let (pipe_read, pipe_write) = pipe()?;
    let mut remaining = len;
    let mut file_offset = offset;

    while remaining > 0 {
        #[allow(clippy::cast_possible_truncation)]
        let chunk = remaining.min(u64::from(SENDFILE_CHUNK_SIZE)) as u32;

        // For DIO sources, the file→pipe splice must use a block-aligned size.
        // When `chunk` is smaller than `block_size` (the tail), we read a full
        // block but only forward `remaining` bytes from the pipe to the dest.
        let file_splice_size = round_up_to(chunk, block_size);
        let forward_size = chunk;

        let splice_flags = if remaining > u64::from(forward_size) {
            SpliceFlags::MORE
        } else {
            SpliceFlags::default()
        };

        // Single splice from source into the pipe. Do NOT use splice_all here:
        // if chunk > pipe capacity the retry loop would deadlock (pipe full,
        // nobody draining). Accept whatever the kernel transfers in one go.
        #[allow(clippy::cast_possible_wrap)] // file offsets fit in i64
        let to_pipe = splice(
            src,
            file_offset as i64,
            &pipe_write,
            -1,
            file_splice_size,
            SpliceFlags::default(),
        )
        .await?;

        if to_pipe == 0 {
            break;
        }

        // Forward at most `forward_size` bytes from pipe to dest. When we
        // over-read due to block alignment, the excess stays in the pipe and
        // is discarded when the pipe is closed.
        let actual_forward = to_pipe.min(forward_size);

        // Drain the pipe into the destination, retrying on short splices.
        // This is safe: the destination is a socket/file that can always accept
        // more data without external help.
        let from_pipe = splice_all(&pipe_read, -1, dest, -1, actual_forward, splice_flags).await?;

        debug_assert_eq!(
            from_pipe, actual_forward,
            "pipe→dest splice should transfer all requested bytes"
        );
        file_offset += u64::from(from_pipe);
        remaining -= u64::from(from_pipe);
    }

    let _ = pipe_write.close().await;
    let _ = pipe_read.close().await;

    Ok(len - remaining)
}

/// Rounds `value` up to the next multiple of `align`. If `value` is already
/// aligned, it is returned unchanged. `align` must be a power of two.
#[inline]
fn round_up_to(value: u32, align: u32) -> u32 {
    debug_assert!(align.is_power_of_two());
    (value + align - 1) & !(align - 1)
}

/// Future returned by [`SocketMethods::sendfile`](crate::net::socket::SocketMethods::sendfile).
#[must_use = "futures do nothing unless polled"]
pub struct SendfileFuture<'a>(Pin<Box<dyn Future<Output = Result<u64>> + 'a>>);

impl<'a> SendfileFuture<'a> {
    /// Creates a new sendfile future.
    pub(crate) fn new(
        src: &'a impl IoDescriptor,
        dest: &'a impl AsFd,
        offset: u64,
        len: u64,
    ) -> Self {
        Self(Box::pin(sendfile(src, dest, offset, len)))
    }
}

impl Future for SendfileFuture<'_> {
    type Output = Result<u64>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.0.as_mut().poll(cx)
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_wrap)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use rivio_uring::Cqe;
    use rivio_uring::probe::UringOperation;

    use crate::memory::io::IoRequirements;
    use crate::utils::PowerOfTwo;
    use crate::utils::tests::{cqe_with_result, make_executor};

    use super::*;

    /// Mock `IoDescriptor` that reports custom requirements.
    struct MockDioSource {
        file: crate::fs::File,
        block_size: u32,
    }

    impl AsFd for MockDioSource {
        fn as_fd(&self) -> Fd<'_> {
            self.file.as_fd()
        }
    }

    impl IoDescriptor for MockDioSource {
        fn io_requirements(&self) -> Option<IoRequirements> {
            Some(IoRequirements {
                alignment: None,
                // SAFETY: block_size is always a power of two in tests
                minimum_write_size: Some(unsafe {
                    PowerOfTwo::new_unchecked(self.block_size as usize)
                }),
            })
        }
    }

    /// Adds Close expectations to cover pipe and file cleanup.
    fn expect_closes(executor: &crate::utils::tests::TestExecutor, count: usize) {
        for _ in 0..count {
            executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        }
    }

    #[test_log::test]
    fn test_round_up_to_already_aligned() {
        assert_eq!(round_up_to(4096, 4096), 4096);
        assert_eq!(round_up_to(8192, 512), 8192);
        assert_eq!(round_up_to(0, 512), 0);
    }

    #[test_log::test]
    fn test_round_up_to_needs_rounding() {
        assert_eq!(round_up_to(1, 512), 512);
        assert_eq!(round_up_to(511, 512), 512);
        assert_eq!(round_up_to(513, 512), 1024);
        assert_eq!(round_up_to(3000, 4096), 4096);
        assert_eq!(round_up_to(4097, 4096), 8192);
    }

    #[test_log::test]
    fn test_round_up_to_align_one() {
        assert_eq!(round_up_to(0, 1), 0);
        assert_eq!(round_up_to(1, 1), 1);
        assert_eq!(round_up_to(999, 1), 999);
    }

    #[test_log::test]
    fn test_splice_submits_operation() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(100))
        });
        expect_closes(&executor, 3);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let (pipe_read, pipe_write) = pipe().unwrap();
                let n = splice(&file, 0, &pipe_write, -1, 100, SpliceFlags::default()).await;
                assert_eq!(n.unwrap(), 100);
                pipe_read.close().await.unwrap();
                pipe_write.close().await.unwrap();
                file.close().await.unwrap();
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_splice_all_retries_on_short_splice() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(60))
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(40))
        });
        expect_closes(&executor, 3);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let (pipe_read, pipe_write) = pipe().unwrap();
                let n =
                    splice_all(&pipe_read, -1, &pipe_write, -1, 100, SpliceFlags::default()).await;
                assert_eq!(n.unwrap(), 100);
                pipe_read.close().await.unwrap();
                pipe_write.close().await.unwrap();
                file.close().await.unwrap();
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_splice_all_stops_at_eof() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(50))
        });
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(0))
        });
        expect_closes(&executor, 3);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let (pipe_read, pipe_write) = pipe().unwrap();
                let n =
                    splice_all(&pipe_read, -1, &pipe_write, -1, 100, SpliceFlags::default()).await;
                assert_eq!(
                    n.unwrap(),
                    50,
                    "should stop at EOF and return partial count"
                );
                pipe_read.close().await.unwrap();
                pipe_write.close().await.unwrap();
                file.close().await.unwrap();
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_splice_all_pipe_offset_stays_minus_one() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);

        let offsets = Rc::new(Cell::new(Vec::new()));
        let offsets_clone = offsets.clone();

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            let mut v = offsets_clone.take();
            v.push(sqe.off as i64);
            offsets_clone.set(v);
            Some(cqe_with_result(30))
        });

        let offsets_clone2 = offsets.clone();
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            let mut v = offsets_clone2.take();
            v.push(sqe.off as i64);
            offsets_clone2.set(v);
            Some(cqe_with_result(20))
        });

        expect_closes(&executor, 3);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let (pipe_read, pipe_write) = pipe().unwrap();
                let n =
                    splice_all(&pipe_read, -1, &pipe_write, -1, 50, SpliceFlags::default()).await;
                assert_eq!(n.unwrap(), 50);
                pipe_read.close().await.unwrap();
                pipe_write.close().await.unwrap();
                file.close().await.unwrap();
            })
            .unwrap();

        let captured = offsets.take();
        assert_eq!(
            captured,
            vec![-1, -1],
            "pipe offset should remain -1 across retries"
        );
    }

    #[test_log::test]
    fn test_sendfile_normal_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        // file→pipe splice
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(100))
        });
        // pipe→dest splice
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(100))
        });
        // sendfile internal pipe closes (2) + test closes dest_read, dest_write, file (3)
        expect_closes(&executor, 5);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let (dest_read, dest_write) = pipe().unwrap();
                let n = sendfile(&file, &dest_write, 0, 100).await;
                assert_eq!(n.unwrap(), 100);
                dest_read.close().await.unwrap();
                dest_write.close().await.unwrap();
                file.close().await.unwrap();
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_sendfile_dio_rounds_up_chunk_size() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);

        let splice_sizes = Rc::new(Cell::new(Vec::new()));
        let sizes_clone = splice_sizes.clone();

        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            let mut v = sizes_clone.take();
            v.push(sqe.len);
            sizes_clone.set(v);
            Some(cqe_with_result(512))
        });

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(sqe.len as i32))
        });

        expect_closes(&executor, 5);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let src = MockDioSource {
                    file,
                    block_size: 512,
                };
                let (dest_read, dest_write) = pipe().unwrap();
                let n = sendfile(&src, &dest_write, 0, 300).await;
                assert_eq!(n.unwrap(), 300);
                dest_read.close().await.unwrap();
                dest_write.close().await.unwrap();
                src.file.close().await.unwrap();
            })
            .unwrap();

        let captured = splice_sizes.take();
        assert_eq!(
            captured,
            vec![512],
            "file→pipe splice should use block-aligned size (300 rounded up to 512)"
        );
    }

    #[test_log::test]
    fn test_sendfile_dio_forwards_only_remaining_bytes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);

        let forward_sizes = Rc::new(Cell::new(Vec::new()));

        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(4096))
        });

        let fwd_clone = forward_sizes.clone();
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            let mut v = fwd_clone.take();
            v.push(sqe.len);
            fwd_clone.set(v);
            Some(cqe_with_result(sqe.len as i32))
        });

        expect_closes(&executor, 5);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let src = MockDioSource {
                    file,
                    block_size: 4096,
                };
                let (dest_read, dest_write) = pipe().unwrap();
                let n = sendfile(&src, &dest_write, 0, 1000).await;
                assert_eq!(n.unwrap(), 1000);
                dest_read.close().await.unwrap();
                dest_write.close().await.unwrap();
                src.file.close().await.unwrap();
            })
            .unwrap();

        let captured = forward_sizes.take();
        assert_eq!(
            captured,
            vec![1000],
            "pipe→dest should forward only the requested 1000 bytes, not the full 4096 block"
        );
    }

    #[test_log::test]
    fn test_sendfile_stops_at_eof() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Splice {
                return None;
            }
            Some(cqe_with_result(0))
        });
        expect_closes(&executor, 5);
        executor
            .block_on(async {
                let file = crate::fs::File::open("/dev/null").await.unwrap();
                let (dest_read, dest_write) = pipe().unwrap();
                let n = sendfile(&file, &dest_write, 0, 1000).await;
                assert_eq!(n.unwrap(), 0, "sendfile should return 0 on immediate EOF");
                dest_read.close().await.unwrap();
                dest_write.close().await.unwrap();
                file.close().await.unwrap();
            })
            .unwrap();
    }
}
