//! Asynchronous directory listing.
//!
//! This module provides [`read_dir`], which opens a directory and returns a [`ReadDir`]
//! stream yielding one [`DirEntry`] per entry. The directory is opened asynchronously via
//! `io_uring` (`IORING_OP_OPENAT` with `O_DIRECTORY`), and entries are read using the
//! `getdents64` syscall.
//!
//! `getdents64` is technically blocking, but in practice it reads from the kernel's dentry
//! cache and returns near-instantly for local filesystems. This is the same approach used by
//! glommio, monoio, and tokio-uring — there is no native `IORING_OP_GETDENTS` in mainline
//! Linux.
//!
//! The `.` and `..` entries are automatically skipped, matching the behavior of
//! [`std::fs::read_dir`].

use std::{
    ffi::{OsStr, OsString},
    os::{fd::AsRawFd, unix::ffi::OsStrExt},
    path::{Path, PathBuf},
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{Stream, stream::FusedStream};
use pin_project::pin_project;
use rivio_uring::op::{Open, OpenFlags, OpenMode};

use crate::{
    Result,
    executor::{Executor, WeakExecutor},
    fd_table::FdSlot,
    op_future::OpFuture,
};

const BUF_SIZE: usize = 8192;

/// Opens a directory and returns a stream of its entries.
///
/// The `.` and `..` entries are automatically skipped.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Errors
///
/// Returns an error if the path does not exist, is not a directory, or cannot be opened.
///
/// # Examples
///
/// ```no_run
/// use rivio::prelude::*;
/// use rivio::fs::read_dir;
/// use futures_util::StreamExt;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let mut entries = read_dir("/tmp").await?;
///     while let Some(entry) = entries.next().await {
///         let entry = entry?;
///         println!("{:?} {:?}", entry.file_type(), entry.file_name());
///     }
///     Ok(())
/// }
/// ```
pub fn read_dir(path: impl AsRef<Path>) -> ReadDirFuture {
    let executor = Executor::current().expect("`read_dir` called outside of an executor");
    ReadDirFuture::new(executor, path.as_ref())
}

/// Future returned by [`read_dir`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct ReadDirFuture {
    dir_path: PathBuf,
    #[pin]
    f: OpFuture<Open>,
}

impl ReadDirFuture {
    fn new(executor: Executor, path: &Path) -> Self {
        let flags = OpenFlags::READ_ONLY | OpenFlags::DIRECTORY;
        Self {
            dir_path: path.to_path_buf(),
            f: OpFuture::new(executor, Open::new(path, flags, OpenMode::empty())),
        }
    }
}

impl std::future::Future for ReadDirFuture {
    type Output = Result<ReadDir>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        let mut this = self.project();
        match this.f.as_mut().poll(cx) {
            Poll::Ready(Ok(fd)) => {
                let executor = this.f.executor();
                let slot = executor.register_fd(fd.as_raw_fd());
                Poll::Ready(Ok(ReadDir {
                    dir_path: std::mem::take(this.dir_path),
                    executor: executor.downgrade(),
                    slot,
                    buf: Buf::new(),
                    exhausted: false,
                }))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A stream of directory entries.
///
/// Created by [`read_dir`]. Yields one [`DirEntry`] per entry in the directory,
/// excluding `.` and `..`.
///
/// Call [`close()`](Self::close) to explicitly close the directory file descriptor,
/// or wrap in [`CloseGuard`](crate::close_guard::CloseGuard) for cancellation-safe patterns.
/// Dropping without an explicit close will still close the fd but emits a warning.
pub struct ReadDir {
    dir_path: PathBuf,
    executor: WeakExecutor,
    slot: FdSlot,
    buf: Buf,
    exhausted: bool,
}

impl Stream for ReadDir {
    type Item = Result<DirEntry>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            // Try to parse the next entry from the buffer.
            if !this.buf.is_empty() {
                let entry = this.buf.parse_entry(&this.dir_path);
                // Skip `.` and `..`
                let name = entry.file_name();
                if name == "." || name == ".." {
                    continue;
                }
                return Poll::Ready(Some(Ok(entry)));
            }

            // Buffer is exhausted — refill from the kernel.
            if this.exhausted {
                return Poll::Ready(None);
            }

            let n = this.buf.fill(this.slot.as_raw_fd())?;
            if n == 0 {
                this.exhausted = true;
                return Poll::Ready(None);
            }
        }
    }
}

impl FusedStream for ReadDir {
    fn is_terminated(&self) -> bool {
        self.exhausted && self.buf.is_empty()
    }
}

impl ReadDir {
    /// Closes the directory file descriptor.
    ///
    /// # Panics
    ///
    /// Panics if the executor that opened this directory is already gone.
    #[inline]
    pub fn close(self) -> crate::fs::file::CloseFuture {
        let executor = self
            .executor
            .upgrade()
            .expect("`ReadDir::close` called but executor is already gone");
        crate::fs::file::CloseFuture::from_op_future(executor.close_fd(self.slot))
    }
}

impl crate::close_guard::SilentClose for ReadDir {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(self.close()).detach();
    }
}

/// A single directory entry.
///
/// Provides access to the entry's file name, type, inode number, and full path.
#[derive(Debug, Clone)]
pub struct DirEntry {
    dir_path: PathBuf,
    name: OsString,
    file_type: FileType,
    inode: u64,
}

impl DirEntry {
    /// Returns the file name of this entry (without the directory path prefix).
    #[inline]
    pub fn file_name(&self) -> &OsStr {
        &self.name
    }

    /// Returns the file type of this entry.
    ///
    /// May return [`FileType::Unknown`] on some filesystems (e.g. older ext2) that
    /// do not store type information in directory entries. In that case, call `statx`
    /// on the entry's path to determine the type.
    #[inline]
    pub fn file_type(&self) -> FileType {
        self.file_type
    }

    /// Returns the inode number of this entry.
    #[inline]
    pub fn inode(&self) -> u64 {
        self.inode
    }

    /// Returns the full path of this entry (directory path joined with the file name).
    #[inline]
    pub fn path(&self) -> PathBuf {
        self.dir_path.join(&self.name)
    }
}

/// The type of a file system entry.
///
/// Corresponds to the `d_type` field of `linux_dirent64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileType {
    /// Regular file (`DT_REG`).
    Regular,
    /// Directory (`DT_DIR`).
    Directory,
    /// Symbolic link (`DT_LNK`).
    Symlink,
    /// Named pipe / FIFO (`DT_FIFO`).
    Fifo,
    /// Unix domain socket (`DT_SOCK`).
    Socket,
    /// Block device (`DT_BLK`).
    BlockDevice,
    /// Character device (`DT_CHR`).
    CharDevice,
    /// Unknown type (`DT_UNKNOWN`).
    ///
    /// Some filesystems do not store type information in directory entries.
    /// Use `statx` on the entry's path to determine the actual type.
    Unknown,
}

impl From<u8> for FileType {
    fn from(d_type: u8) -> Self {
        match d_type {
            libc::DT_REG => Self::Regular,
            libc::DT_DIR => Self::Directory,
            libc::DT_LNK => Self::Symlink,
            libc::DT_FIFO => Self::Fifo,
            libc::DT_SOCK => Self::Socket,
            libc::DT_BLK => Self::BlockDevice,
            libc::DT_CHR => Self::CharDevice,
            _ => Self::Unknown,
        }
    }
}

/// Fixed-size buffer with position and fill tracking for parsing `linux_dirent64` entries.
struct Buf {
    data: Box<[u8; BUF_SIZE]>,
    pos: usize,
    filled: usize,
}

impl Buf {
    fn new() -> Self {
        Self {
            data: Box::new([0u8; BUF_SIZE]),
            pos: 0,
            filled: 0,
        }
    }

    /// Returns the unparsed portion of the buffer.
    fn remaining(&self) -> &[u8] {
        &self.data[self.pos..self.filled]
    }

    /// Returns `true` if all valid data has been consumed.
    fn is_empty(&self) -> bool {
        self.pos >= self.filled
    }

    /// Advances the parse position by `n` bytes.
    fn advance(&mut self, n: usize) {
        self.pos += n;
    }

    /// Fills the buffer by calling `getdents64`. Returns the number of bytes read.
    fn fill(&mut self, fd: std::os::fd::RawFd) -> Result<usize> {
        // SAFETY: `fd` is a valid directory file descriptor opened with O_DIRECTORY.
        // `self.data` points to BUF_SIZE bytes of writable memory that remains valid
        // for the duration of the syscall (synchronous call, no kernel-retained pointer).
        let ret =
            unsafe { libc::syscall(libc::SYS_getdents64, fd, self.data.as_mut_ptr(), BUF_SIZE) };

        #[allow(clippy::cast_possible_truncation)]
        // libc::syscall returns i64; the result fits in i32 (at most BUF_SIZE = 8192 on
        // success, or a small negative errno on failure).
        let n = crate::blocking_syscall(ret as i32)?;

        #[allow(clippy::cast_sign_loss)]
        // n is guaranteed non-negative by blocking_syscall (negative values become Err).
        let n = n as usize;
        self.pos = 0;
        self.filled = n;
        Ok(n)
    }

    /// Parses one `linux_dirent64` entry from the current position.
    ///
    /// # Panics
    ///
    /// Panics if the buffer is empty (caller must check `is_empty()` first).
    fn parse_entry(&mut self, dir_path: &Path) -> DirEntry {
        // linux_dirent64 layout:
        //   u64  d_ino      (offset 0)
        //   i64  d_off      (offset 8)
        //   u16  d_reclen   (offset 16)
        //   u8   d_type     (offset 18)
        //   char d_name[]   (offset 19, null-terminated)
        const MIN_ENTRY_SIZE: usize = 19 + 1; // header + at least one name byte (null)

        let buf = self.remaining();
        assert!(!buf.is_empty(), "parse_entry called on empty buffer");
        assert!(
            buf.len() >= MIN_ENTRY_SIZE,
            "buffer too small for a linux_dirent64 entry"
        );

        // SAFETY: We read from a kernel-filled getdents64 buffer. The kernel guarantees
        // each entry has a valid d_reclen that does not exceed the filled region, fields
        // are naturally aligned (linux_dirent64 is packed by the kernel), and d_name is
        // null-terminated within d_reclen bytes.
        let d_ino = u64::from_ne_bytes(buf[0..8].try_into().expect("slice is 8 bytes"));
        let d_reclen =
            u16::from_ne_bytes(buf[16..18].try_into().expect("slice is 2 bytes")) as usize;
        let d_type = buf[18];

        // d_name starts at offset 19 and is null-terminated within d_reclen.
        let name_bytes = &buf[19..d_reclen];
        let name_end = name_bytes
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(name_bytes.len());
        let name = OsStr::from_bytes(&name_bytes[..name_end]).to_owned();

        self.advance(d_reclen);

        DirEntry {
            dir_path: dir_path.to_path_buf(),
            name,
            file_type: FileType::from(d_type),
            inode: d_ino,
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use rivio_uring::probe::UringOperation;

    use crate::close_guard::SilentClose;
    use crate::utils::tests::{cqe_with_result, make_executor};

    use super::*;

    #[test_log::test]
    fn test_file_type_from_dtype_regular() {
        assert_eq!(FileType::from(libc::DT_REG), FileType::Regular);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_directory() {
        assert_eq!(FileType::from(libc::DT_DIR), FileType::Directory);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_symlink() {
        assert_eq!(FileType::from(libc::DT_LNK), FileType::Symlink);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_fifo() {
        assert_eq!(FileType::from(libc::DT_FIFO), FileType::Fifo);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_socket() {
        assert_eq!(FileType::from(libc::DT_SOCK), FileType::Socket);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_block_device() {
        assert_eq!(FileType::from(libc::DT_BLK), FileType::BlockDevice);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_char_device() {
        assert_eq!(FileType::from(libc::DT_CHR), FileType::CharDevice);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_unknown() {
        assert_eq!(FileType::from(libc::DT_UNKNOWN), FileType::Unknown);
    }

    #[test_log::test]
    fn test_file_type_from_dtype_unrecognized_value() {
        assert_eq!(FileType::from(255), FileType::Unknown);
    }

    #[test_log::test]
    fn test_dir_entry_accessors() {
        let entry = DirEntry {
            dir_path: PathBuf::from("/tmp"),
            name: OsString::from("hello.txt"),
            file_type: FileType::Regular,
            inode: 42,
        };
        assert_eq!(entry.file_name(), "hello.txt");
        assert_eq!(entry.file_type(), FileType::Regular);
        assert_eq!(entry.inode(), 42);
        assert_eq!(entry.path(), Path::new("/tmp/hello.txt"));
    }

    #[test_log::test]
    fn test_dir_entry_path_returns_joined_path() {
        let entry = DirEntry {
            dir_path: PathBuf::from("/var/log"),
            name: OsString::from("syslog"),
            file_type: FileType::Regular,
            inode: 100,
        };
        assert_eq!(entry.path(), Path::new("/var/log/syslog"));
    }

    /// Helper: builds a `linux_dirent64` byte sequence for testing.
    fn make_dirent(d_ino: u64, d_off: i64, d_type: u8, name: &[u8]) -> Vec<u8> {
        // d_reclen must be aligned to 8 bytes (kernel alignment guarantee).
        let raw_len = 19 + name.len() + 1; // header + name + null terminator
        let d_reclen = (raw_len + 7) & !7; // align up to 8
        let mut buf = vec![0u8; d_reclen];
        buf[0..8].copy_from_slice(&d_ino.to_ne_bytes());
        buf[8..16].copy_from_slice(&d_off.to_ne_bytes());
        #[allow(clippy::cast_possible_truncation)]
        // d_reclen is at most 19 + 255 + 1 = 275, fits in u16.
        let reclen = d_reclen as u16;
        buf[16..18].copy_from_slice(&reclen.to_ne_bytes());
        buf[18] = d_type;
        buf[19..19 + name.len()].copy_from_slice(name);
        // null terminator is already 0 from vec initialization
        buf
    }

    #[test_log::test]
    fn test_buf_parse_single_entry() {
        let dirent = make_dirent(123, 1, libc::DT_REG, b"file.txt");
        let mut buf = Buf::new();
        buf.data[..dirent.len()].copy_from_slice(&dirent);
        buf.filled = dirent.len();

        let entry = buf.parse_entry(Path::new("/tmp"));
        assert_eq!(entry.file_name(), "file.txt");
        assert_eq!(entry.file_type(), FileType::Regular);
        assert_eq!(entry.inode(), 123);
        assert_eq!(entry.path(), Path::new("/tmp/file.txt"));
        assert!(buf.is_empty(), "buffer should be exhausted after one entry");
    }

    #[test_log::test]
    fn test_buf_parse_multiple_entries() {
        let entry1 = make_dirent(1, 1, libc::DT_DIR, b"subdir");
        let entry2 = make_dirent(2, 2, libc::DT_LNK, b"link");

        let mut buf = Buf::new();
        let total = entry1.len() + entry2.len();
        buf.data[..entry1.len()].copy_from_slice(&entry1);
        buf.data[entry1.len()..total].copy_from_slice(&entry2);
        buf.filled = total;

        let e1 = buf.parse_entry(Path::new("/var"));
        assert_eq!(e1.file_name(), "subdir");
        assert_eq!(e1.file_type(), FileType::Directory);

        let e2 = buf.parse_entry(Path::new("/var"));
        assert_eq!(e2.file_name(), "link");
        assert_eq!(e2.file_type(), FileType::Symlink);

        assert!(buf.is_empty());
    }

    #[test_log::test]
    fn test_buf_is_empty_initially() {
        let buf = Buf::new();
        assert!(buf.is_empty());
    }

    #[test_log::test]
    fn test_buf_remaining_after_partial_advance() {
        let dirent1 = make_dirent(1, 1, libc::DT_REG, b"a");
        let dirent2 = make_dirent(2, 2, libc::DT_REG, b"b");
        let total = dirent1.len() + dirent2.len();

        let mut buf = Buf::new();
        buf.data[..dirent1.len()].copy_from_slice(&dirent1);
        buf.data[dirent1.len()..total].copy_from_slice(&dirent2);
        buf.filled = total;

        buf.advance(dirent1.len());
        assert_eq!(buf.remaining().len(), dirent2.len());
        assert!(!buf.is_empty());
    }

    #[test_log::test]
    fn test_dot_entries_skipped_in_stream() {
        // Build a buffer with `.`, `..`, and `real_file` entries.
        let dot = make_dirent(1, 1, libc::DT_DIR, b".");
        let dotdot = make_dirent(2, 2, libc::DT_DIR, b"..");
        let real = make_dirent(3, 3, libc::DT_REG, b"real_file");

        let total = dot.len() + dotdot.len() + real.len();
        let mut buf = Buf::new();
        let mut offset = 0;
        buf.data[offset..offset + dot.len()].copy_from_slice(&dot);
        offset += dot.len();
        buf.data[offset..offset + dotdot.len()].copy_from_slice(&dotdot);
        offset += dotdot.len();
        buf.data[offset..offset + real.len()].copy_from_slice(&real);
        buf.filled = total;

        let mut stream = ReadDir {
            dir_path: PathBuf::from("/test"),
            executor: WeakExecutor::new(),
            slot: FdSlot::dangling(),
            buf,
            exhausted: true, // prevent refill attempts
        };

        let executor = make_executor();
        executor
            .block_on(async {
                let entry = stream.next().await;
                let entry = entry.expect("should yield an entry").expect("should be Ok");
                assert_eq!(entry.file_name(), "real_file");
                assert_eq!(entry.file_type(), FileType::Regular);

                let next = stream.next().await;
                assert!(next.is_none(), "stream should be exhausted");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_stream_returns_none_when_exhausted() {
        let buf = Buf::new(); // empty buffer
        let mut stream = ReadDir {
            dir_path: PathBuf::from("/empty"),
            executor: WeakExecutor::new(),
            slot: FdSlot::dangling(),
            buf,
            exhausted: true,
        };

        let executor = make_executor();
        executor
            .block_on(async {
                let result = stream.next().await;
                assert!(
                    result.is_none(),
                    "empty exhausted stream should return None"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_fused_stream_is_terminated() {
        let stream = ReadDir {
            dir_path: PathBuf::from("/test"),
            executor: WeakExecutor::new(),
            slot: FdSlot::dangling(),
            buf: Buf::new(),
            exhausted: true,
        };
        assert!(stream.is_terminated());
    }

    #[test_log::test]
    fn test_fused_stream_not_terminated_with_data() {
        let dirent = make_dirent(1, 1, libc::DT_REG, b"file");
        let mut buf = Buf::new();
        buf.data[..dirent.len()].copy_from_slice(&dirent);
        buf.filled = dirent.len();

        let stream = ReadDir {
            dir_path: PathBuf::from("/test"),
            executor: WeakExecutor::new(),
            slot: FdSlot::dangling(),
            buf,
            exhausted: false,
        };
        assert!(!stream.is_terminated());
    }

    #[test_log::test]
    fn test_read_dir_future_creation() {
        let executor = make_executor();
        executor
            .block_on(async {
                // Just test that the future can be created inside an executor context.
                let _fut = read_dir("/tmp");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_close_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Close, cqe_with_result(0));
        executor
            .block_on(async {
                let exec = Executor::current().expect("inside executor");
                let slot = exec.register_fd(-1);
                let rd = ReadDir {
                    dir_path: PathBuf::from("/test"),
                    executor: exec.downgrade(),
                    slot,
                    buf: Buf::new(),
                    exhausted: true,
                };
                let result = rd.close().await;
                assert!(result.is_ok(), "close should succeed with mock executor");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_close_silently_does_not_panic() {
        let executor = make_executor();
        executor
            .block_on(async {
                let exec = Executor::current().expect("inside executor");
                let slot = exec.register_fd(-1);
                let rd = ReadDir {
                    dir_path: PathBuf::from("/test"),
                    executor: exec.downgrade(),
                    slot,
                    buf: Buf::new(),
                    exhausted: true,
                };
                rd.close_silently();
            })
            .expect("block_on should succeed");
    }
}
