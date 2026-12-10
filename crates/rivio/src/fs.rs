//! Asynchronous file system operations built on top of `io_uring`.
//!
//! This module provides asynchronous file I/O types and utilities. All types are `!Send`
//! and `!Sync` — they are bound to the executor thread they were created on, following
//! the thread-per-core design of the runtime.
//!
//! # Types
//!
//! - [`File`] — a handle to an opened file. Supports random-access reads, writes, sync,
//!   truncate, and metadata queries.
//! - [`DioFile`] — a [`File`] opened with `O_DIRECT`, bypassing the kernel page cache.
//!   Required for direct I/O (DIO), which demands aligned buffers and access sizes.
//! - [`OpenOptions`] — builder for specifying how a file should be opened.
//!
//! # Stream and Sink Wrappers
//!
//! Higher-level adapters that implement `futures_util::Stream` and `futures_util::Sink`:
//!
//! - [`FileSink`] — writes a file sequentially using write-behind concurrency.
//!   Automatically issues fsync and ftruncate on close. Generic over the file type;
//!   [`DioFileSink`] is a type alias for `FileSink<DioFile, B>`.
//! - [`FileStream`] — reads a file sequentially using read-ahead concurrency.
//!   Generic over the file type; [`DioFileStream`] is a type alias for
//!   `FileStream<DioFile>`.
//!
//! # Device Information
//!
//! The [`device`] submodule exposes [`device::Device`], which represents the block-level
//! parameters (block size, alignment) of the underlying storage device. This information
//! is used internally by [`DioFile`] to allocate correctly aligned buffers.

use std::path::Path;

pub use rivio_uring::op::{OpenFlags, OpenMode};

use crate::executor::Executor;
use crate::memory::io::IoRequirements;

pub mod device;
pub mod dio_file;
pub use dio_file::DioFile;
pub mod file_sink;
pub use file_sink::{DioFileSink, FileSink};
pub mod file_stream;
pub use file_stream::{DioFileStream, FileStream};
pub mod file;
pub use file::File;
pub mod ops;
pub use ops::*;
pub mod read_dir;
pub use read_dir::{DirEntry, FileType, ReadDir, ReadDirFuture, read_dir};
pub mod read_write;
pub use read_write::{ReadTarget, WriteSource, read, write};

/// A file descriptor that optionally carries I/O requirements (e.g. block alignment for DIO).
///
/// Types implementing this trait can be used with zero-copy transfer functions like
/// [`sendfile`](crate::zerocopy::sendfile). The runtime uses the reported requirements
/// to adjust transfer chunk sizes and handle alignment constraints transparently.
pub trait IoDescriptor: rivio_uring::fd::AsFd {
    /// Returns the I/O requirements of the underlying device, if any.
    ///
    /// Returns `None` for regular files and sockets (no alignment constraints).
    /// Returns `Some(...)` for direct I/O files where splice operations must respect
    /// block alignment.
    fn io_requirements(&self) -> Option<IoRequirements> {
        None
    }
}

/// Options that describe how a file should be opened.
#[must_use]
#[allow(clippy::struct_excessive_bools)]
#[derive(Default, Clone, Copy)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    create: bool,
    truncate: bool,
    append: bool,
    custom_flags: OpenFlags,
    mode: OpenMode,
}

impl OpenOptions {
    /// Returns default open options for reading files.
    #[inline]
    pub fn for_reading() -> Self {
        Self {
            read: true,
            ..Default::default()
        }
    }

    /// Returns default open options for writing files.
    ///
    /// The returned options include `write`, `create` and `truncate` flags.
    #[inline]
    pub fn for_creating() -> Self {
        Self {
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        }
    }

    /// Sets whether the file is opened for reading or not.
    #[inline]
    pub fn read(mut self, read: bool) -> Self {
        self.read = read;
        self
    }

    /// Sets whether the file is opened for writing or not.
    #[inline]
    pub fn write(mut self, write: bool) -> Self {
        self.write = write;
        self
    }

    /// Sets whether a new file should be created if it does not exist.
    #[inline]
    pub fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    /// Sets whether an existing file should be truncated to zero length.
    #[inline]
    pub fn truncate(mut self, truncate: bool) -> Self {
        self.truncate = truncate;
        self
    }

    /// Sets whether new data should be appended at the end of an existing file.
    #[inline]
    pub fn append(mut self, append: bool) -> Self {
        self.append = append;
        self
    }

    /// Sets additional flags to be used when opening a file.
    #[inline]
    pub fn custom_flags(mut self, flags: OpenFlags) -> Self {
        self.custom_flags = flags;
        self
    }

    /// Adds additional flags to be used when opening a file.
    #[inline]
    pub fn add_custom_flags(mut self, flags: OpenFlags) -> Self {
        self.custom_flags.insert(flags);
        self
    }

    /// Sets the permissions of a file.
    #[inline]
    pub fn mode(mut self, mode: OpenMode) -> Self {
        self.mode = mode;
        self
    }

    /// Returns the open flags based on this object's configuration.
    #[inline]
    #[must_use]
    pub fn flags(&self) -> OpenFlags {
        let mut flags = match (self.read, self.write) {
            (false, false) => OpenFlags::empty(),
            (true, false) => OpenFlags::READ_ONLY,
            (false, true) => OpenFlags::WRITE_ONLY,
            (true, true) => OpenFlags::READ_WRITE,
        };
        if self.create {
            flags |= OpenFlags::CREATE;
        }
        if self.truncate {
            flags |= OpenFlags::TRUNCATE;
        }
        if self.append {
            flags |= OpenFlags::APPEND;
        }
        flags | self.custom_flags
    }

    /// Opens a file based on the configuration values in this object.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    pub fn open(self, path: impl AsRef<Path>) -> file::OpenFuture {
        let executor =
            Executor::current().expect("`OpenOptions::open` called outside of an executor");
        file::OpenFuture::new(executor, path, self.flags(), self.mode)
    }

    /// Opens a direct I/O file based on the configuration values in this object.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    pub fn open_dio(self, path: impl AsRef<Path>) -> dio_file::OpenFuture {
        let executor =
            Executor::current().expect("`OpenOptions::open_dio` called outside of an executor");
        dio_file::OpenFuture::new(executor, path, self.flags(), self.mode)
    }
}

#[cfg(test)]
mod tests {
    use crate::utils::tests::make_executor;

    use super::*;

    #[test_log::test]
    fn test_open_options_for_reading() {
        let options = OpenOptions::for_reading();
        assert_eq!(options.flags(), OpenFlags::READ_ONLY);
    }

    #[test_log::test]
    fn test_open_options_for_creating() {
        let options = OpenOptions::for_creating();
        assert_eq!(
            options.flags(),
            OpenFlags::WRITE_ONLY | OpenFlags::CREATE | OpenFlags::TRUNCATE
        );
    }

    #[rstest::rstest]
    #[case::read_only(true, false, false, false, false, OpenFlags::READ_ONLY)]
    #[case::write_only(false, true, false, false, false, OpenFlags::WRITE_ONLY)]
    #[case::read_write(true, true, false, false, false, OpenFlags::READ_WRITE)]
    #[case::write_create(false, true, true, false, false, OpenFlags::WRITE_ONLY | OpenFlags::CREATE)]
    #[case::write_truncate(false, true, false, true, false, OpenFlags::WRITE_ONLY | OpenFlags::TRUNCATE)]
    #[case::write_append(false, true, false, false, true, OpenFlags::WRITE_ONLY | OpenFlags::APPEND)]
    #[case::write_create_truncate(false, true, true, true, false, OpenFlags::WRITE_ONLY | OpenFlags::CREATE | OpenFlags::TRUNCATE)]
    #[case::read_write_create_truncate(true, true, true, true, false, OpenFlags::READ_WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE)]
    #[test_log::test]
    fn test_open_options(
        #[case] read: bool,
        #[case] write: bool,
        #[case] create: bool,
        #[case] truncate: bool,
        #[case] append: bool,
        #[case] expected: OpenFlags,
    ) {
        let options = OpenOptions::default()
            .read(read)
            .write(write)
            .create(create)
            .truncate(truncate)
            .append(append);
        assert_eq!(options.flags(), expected);
    }

    #[test_log::test]
    fn test_open_options_set_custom_flags() {
        let options = OpenOptions::default()
            .custom_flags(OpenFlags::ASYNC)
            .custom_flags(OpenFlags::CLOSE_ON_EXIT);
        assert_eq!(options.flags(), OpenFlags::CLOSE_ON_EXIT);
    }

    #[test_log::test]
    fn test_open_options_add_custom_flags() {
        let options = OpenOptions::default()
            .add_custom_flags(OpenFlags::ASYNC)
            .add_custom_flags(OpenFlags::CLOSE_ON_EXIT);
        assert_eq!(options.flags(), OpenFlags::ASYNC | OpenFlags::CLOSE_ON_EXIT);
    }

    #[test_log::test]
    fn test_open_options_mode_is_set() {
        let mode = OpenMode::from_bits_retain(0o644);
        let options = OpenOptions::default().read(true).mode(mode);
        assert_eq!(
            options.flags(),
            OpenFlags::READ_ONLY,
            "flags should not include mode bits"
        );
        // mode is stored separately, verify the round-trip through open() inside executor
        // (just test that the builder compiles and stores mode)
        let mode2 = OpenMode::from_bits_retain(0o600);
        let options2 = OpenOptions::for_creating().mode(mode2);
        // flags should remain unchanged
        assert_eq!(
            options2.flags(),
            OpenFlags::WRITE_ONLY | OpenFlags::CREATE | OpenFlags::TRUNCATE,
            "mode() should not affect flags"
        );
    }

    #[test_log::test]
    fn test_open_options_open_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                // Create the future but do not await it - just test that open() can be called
                // inside an executor context (exercises the Executor::current() path)
                let options = OpenOptions::for_reading();
                let _fut = options.open("/dev/null");
                // future is dropped without awaiting — tests that future creation works
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_open_options_open_dio_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                // Create the DIO open future but do not await it
                let options = OpenOptions::for_reading();
                let _fut = options.open_dio("/dev/null");
                // future is dropped without awaiting
            })
            .expect("block_on should succeed");
    }
}
