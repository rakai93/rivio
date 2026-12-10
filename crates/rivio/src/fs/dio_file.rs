use std::{
    borrow::Borrow,
    ops::Deref,
    path::Path,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::{FutureExt, future::LocalBoxFuture};
use pin_project::pin_project;
#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, UsingGroup};
use rivio_uring::{
    memory::provided_buffer::Group,
    op::{
        IntoReadKind, IntoWriteKind, OpenFlags, OpenMode, ReadKind, StatxFlags, StatxMask,
        WriteKind,
    },
};

use crate::{
    Result,
    executor::Executor,
    io::{AsyncRead, AsyncWrite},
    memory::io::{IoBuffer, IoMemory, IoRequirements},
};

#[cfg(kernel_6_1)]
use super::file::ReadManyStream;
use super::{
    File, OpenOptions,
    device::Device,
    file::{self, CloseFuture},
};

/// A handle to an opened file using direct I/O mode.
///
/// A file opened in direct I/O mode bypasses the kernel's page cache.
/// While this is mostly only useful in special cases, it may greatly improve I/O performance
/// if used right and in the correct scenario.
///
/// This struct dereferences to [`File`], so the usual API is still available. However,
/// care should be taken when reading or writing data, see the documentation on
/// [`DioFile::alloc_dio_buffer`] for details. While all types of buffers are still accepted
/// by [`DioFile::read`] and [`DioFile::write`], the operations might fail if alignment
/// requirements are not fulfilled. Therefore, it is highly recommended to use buffers
/// created by [`DioFile::alloc_dio_buffer`].
///
/// # Example
///
/// The example below shows simple usage of a [`DioFile`] object:
///
/// ```
/// # use std::io::Write;
/// use rivio::{prelude::*, fs::DioFile};
///
/// # fn f() -> Result<(), Box<dyn std::error::Error>> {
/// # let mut file = tempfile::NamedTempFile::new()?;
/// # file.write_all(b"foo")?;
/// # let path = file.path();
/// let executor = Executor::new()?;
/// let result = executor.block_on(async {
///     let file = DioFile::open(path).await?;
///     file.read(0, file.alloc_dio_buffer(64)).await
/// })??;
/// assert_eq!(result.as_ref(), b"foo");
/// # Ok(())
/// # }
/// # f().expect("failed to run example");
/// ```
///
/// # Minimal write size
///
/// When writing a file using direct I/O, only entire blocks can be written.
/// This means that attempting to write buffers whose size is not a multiple of
/// the device's logical block size will result in errors. The buffer returned by
/// [`DioFile::alloc_dio_buffer`] is configured to fill the remaining memory
/// with zeroes to ensure only full blocks are written. Therefore, users are
/// advised to use the following practices when performing direct I/O write operations:
///
/// * Respect the number of written bytes returned by [`DioFile::write`] as this number
///   might be higher than what was written into the buffer. In this case, unexpected zeros
///   have been written into the file and should be taken care of.
/// * To avoid the additional zeroes, it is recommended to ensure that write buffers
///   are always completely filled with data.
/// * If unintended zeroes were written, e.g. because the amount of data that should be
///   written is not divisble by the block size, the file should be truncated to the expected
///   length afterwards.
///
/// # Cloning
///
/// As [`DioFile`] is just a wrapper around [`File`], the same behavior regarding cloning
/// and closing applies here. Check the documentation on [`File`] for details.
#[derive(Debug)]
pub struct DioFile {
    file: File,
    device: Device,
}

impl DioFile {
    /// Open a file using the default open options and direct I/O mode.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn open(path: impl AsRef<Path>) -> OpenFuture {
        let executor = Executor::current().expect("`File::open` called outside of an executor");
        let options = OpenOptions::for_reading();
        OpenFuture::new(executor, path, options.flags(), options.mode)
    }

    /// Open a file using the default write options and direct I/O mode.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub fn create(path: impl AsRef<Path>) -> OpenFuture {
        let executor = Executor::current().expect("`File::create` called outside of an executor");
        let options = OpenOptions::for_creating();
        OpenFuture::new(executor, path, options.flags(), options.mode)
    }

    /// Creates an empty options object that can be used to configure how a file should be opened.
    ///
    /// This is a convenience method to access the [`OpenOptions`] type. The result
    /// is *not* configured in any way, instead the builder method [`OpenOptions::open_dio`]
    /// must be used.
    #[inline]
    pub fn options() -> OpenOptions {
        OpenOptions::default()
    }

    /// Returns information about the device the file is located on.
    #[inline]
    pub fn device(&self) -> Device {
        self.device
    }

    /// Consumes this `DioFile` and returns the underlying [`File`].
    #[inline]
    pub fn into_file(self) -> File {
        self.file
    }

    /// Closes this file.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    pub fn close(self) -> CloseFuture {
        self.file.close()
    }

    /// Returns I/O requirements of the device backing this direct I/O file.
    ///
    /// Whenever buffers are allocated that are used to read or write data using this file,
    /// the buffers must fulfil those requirements. I/O buffers that are allocated using
    /// [`DioFile::alloc_dio_buffer`] or [`DioFile::alloc_dio_group`] automatically
    /// apply those requirements.
    ///
    /// Those requirements include:
    ///
    /// * Memory alignment: The buffer's memory is aligned to the device's logical block size.
    /// * Minimum write size: When writing data, the [`IoBuffer`] also ensures that it is entirely
    ///   filled with zeros before a write operation is submitted. See the struct's documentation
    ///   on why this is necessary.
    pub fn io_requirements(&self) -> IoRequirements {
        (&self.device).into()
    }

    /// Allocates a direct I/O buffer that is best suited for read and write operations from or to this file.
    ///
    /// Internally, this method tries to allocate a chunk from the executor's registered memory.
    /// Althought it is not necessary to use this type of buffer, it might improve I/O performance.
    ///
    /// # Direct I/O
    ///
    /// The buffer returned by this method is guaranteed to respect the device's alignment requirements.
    /// See [`DioFile::io_requirements`].
    pub fn alloc_dio_buffer(&self, len: usize) -> IoBuffer {
        IoBuffer::alloc_from_current(len, Some(self.io_requirements()))
    }

    /// Allocates a new provided buffer group that respects this file's I/O requirements.
    ///
    /// # Direct I/O
    ///
    /// The group returned by this method is guaranteed to respect the device's alignment requirements.
    /// See [`DioFile::io_requirements`].
    ///
    /// Therefore users cannot directly specify the total allocation size. Instead, the total allocation
    /// size as well as the exact chunk size is computed based on the given numbers and I/O requirements.
    ///
    /// # Panics
    ///
    /// This method panics if there is no
    pub fn alloc_dio_group(
        &self,
        min_allocation_size: usize,
        min_chunk_size: u32,
    ) -> Group<IoMemory> {
        let executor = self
            .executor()
            .upgrade()
            .expect("`DioFile::alloc_dio_group` called but executor is already gone");
        let mut groups = executor.provided_buffer_groups_mut();

        groups.alloc_group_with_requirements(
            min_allocation_size,
            min_chunk_size,
            self.io_requirements(),
        )
    }

    /// Creates a [`DioFile`] from an existing [`File`] and [`Device`].
    ///
    /// Only available in tests to allow constructing a [`DioFile`] without going through
    /// the open path, which requires a real kernel for device lookup.
    #[cfg(test)]
    pub(crate) fn from_file_and_device(file: File, device: Device) -> Self {
        Self { file, device }
    }
}

impl crate::close_guard::SilentClose for DioFile {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(self.close()).detach();
    }
}

impl AsyncRead for DioFile {
    type ReadFuture<'s, K: ReadKind>
        = <File as AsyncRead>::ReadFuture<'s, K>
    where
        Self: 's;
    #[cfg(kernel_6_1)]
    type ReadManyStream<'s, S: ProvidedBufferSource + std::fmt::Debug + Unpin + 'static>
        = ReadManyStream<'s, S>
    where
        Self: 's;

    /// Reads data from the given offset into the buffer.
    ///
    /// Ownership of the buffer is passed into this method because it is transferred to the kernel
    /// for a read operation. It will be returned by the future.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    fn read<K: IntoReadKind>(&self, offset: u64, kind: K) -> Self::ReadFuture<'_, K::Kind> {
        self.file.read(offset, kind)
    }

    /// TODO
    #[cfg(kernel_6_1)]
    fn read_many<S: ProvidedBufferSource + std::fmt::Debug + Unpin + 'static>(
        &self,
        _offset: u64,
        _group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S> {
        todo!("not yet supported")
    }
}

impl AsyncWrite for DioFile {
    type WriteFuture<'s, K: WriteKind>
        = <File as AsyncWrite>::WriteFuture<'s, K>
    where
        Self: 's;

    /// Writes data from the given buffer into the file at the given offset.
    ///
    /// Ownership of the buffer is passed into this method because it is transferred to the kernel
    /// for a write operation. It will be returned by the future.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    fn write<K: IntoWriteKind>(&self, offset: u64, kind: K) -> Self::WriteFuture<'_, K::Kind> {
        self.file.write(offset, kind)
    }
}

impl Deref for DioFile {
    type Target = File;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl Borrow<File> for DioFile {
    #[inline]
    fn borrow(&self) -> &File {
        &self.file
    }
}

impl AsRef<File> for DioFile {
    #[inline]
    fn as_ref(&self) -> &File {
        &self.file
    }
}

impl From<DioFile> for File {
    #[inline]
    fn from(value: DioFile) -> Self {
        value.file
    }
}

impl rivio_uring::fd::AsFd for DioFile {
    #[inline]
    fn as_fd(&self) -> rivio_uring::fd::Fd<'_> {
        self.file.as_fd()
    }
}

impl super::IoDescriptor for DioFile {
    #[inline]
    fn io_requirements(&self) -> Option<crate::memory::io::IoRequirements> {
        Some(Self::io_requirements(self))
    }
}

/// Future returned by [`File::open`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct OpenFuture {
    f: LocalBoxFuture<'static, Result<(File, Device)>>,
}

impl OpenFuture {
    #[inline]
    pub fn new(
        executor: Executor,
        path: impl AsRef<Path>,
        mut flags: OpenFlags,
        mode: OpenMode,
    ) -> Self {
        let path = path.as_ref().to_path_buf();
        flags.insert(OpenFlags::DIRECT);

        let f = async move {
            let file = file::OpenFuture::new(executor, path, flags, mode).await?;
            let statx = file
                .statx(StatxFlags::EMPTY_PATH, StatxMask::default())
                .await?;
            let device = Device::get(statx.device_major(), statx.device_minor(), None).await?;
            Ok((file, device))
        }
        .boxed_local();
        Self { f }
    }
}

impl Future for OpenFuture {
    type Output = Result<DioFile>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.f.as_mut().poll(cx) {
            Poll::Ready(Ok((file, device))) => Poll::Ready(Ok(DioFile { file, device })),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Borrow as _;

    use bytes::BufMut as _;
    use rivio_uring::{
        Cqe,
        op::{using_buf, using_buf_mut},
        probe::UringOperation,
    };

    use super::{Device, DioFile};
    use crate::{
        fs::OpenFlags,
        io::{AsyncRead, AsyncWrite},
        prelude::Cursor,
        utils::PowerOfTwo,
        utils::tests::{copy_into_sqe_addr, cqe_with_result, make_executor, sqe_addr_as_slice},
    };

    fn make_test_device() -> Device {
        Device {
            alignment_offset: None,
            // SAFETY: 4096 is a power of two
            physical_block_size: unsafe { PowerOfTwo::new_unchecked(4096) },
            // SAFETY: 512 is a power of two
            logical_block_size: unsafe { PowerOfTwo::new_unchecked(512) },
            minimum_io_size: None,
            optimal_io_size: None,
        }
    }

    async fn open_mock_dio_file() -> DioFile {
        let file = crate::fs::File::open("/dev/null")
            .await
            .expect("open should succeed");
        DioFile::from_file_and_device(file, make_test_device())
    }

    #[test_log::test]
    fn test_options_returns_default() {
        let opts = DioFile::options();
        assert_eq!(
            opts.flags(),
            OpenFlags::empty(),
            "DioFile::options() should return default OpenOptions with empty flags"
        );
    }

    #[test_log::test]
    fn test_device_accessor() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                assert_eq!(
                    dio_file.device().logical_block_size.get(),
                    512,
                    "device() should return the device the DioFile was created with"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_io_requirements_matches_device() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let req = dio_file.io_requirements();
                assert_eq!(
                    req.alignment.map(PowerOfTwo::get),
                    Some(512),
                    "io_requirements alignment should match device logical_block_size"
                );
                assert_eq!(
                    req.minimum_write_size.map(PowerOfTwo::get),
                    Some(512),
                    "io_requirements minimum_write_size should match device logical_block_size"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_alloc_dio_buffer_has_write_capacity() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let buf = dio_file.alloc_dio_buffer(512);
                assert!(
                    buf.remaining_mut() >= 512,
                    "alloc_dio_buffer should allocate at least 512 bytes of write capacity"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_deref_exposes_file_methods() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                // Deref to File: flags() is a File method
                assert_eq!(
                    dio_file.flags(),
                    OpenFlags::READ_ONLY,
                    "deref to File should expose flags()"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_borrow_as_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let file: &crate::fs::File = dio_file.borrow();
                assert_eq!(
                    file.flags(),
                    OpenFlags::READ_ONLY,
                    "File converted from DioFile should retain the original flags"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_into_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let file = dio_file.into_file();
                assert_eq!(
                    file.flags(),
                    OpenFlags::READ_ONLY,
                    "into_file should return the underlying File with original flags"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_from_converts_to_file() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let file = crate::fs::File::from(dio_file);
                assert_eq!(
                    file.flags(),
                    OpenFlags::READ_ONLY,
                    "File converted from DioFile should retain the original flags"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_close_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Close, Cqe::ZEROED);
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let result = dio_file.close().await;
                assert!(
                    result.is_ok(),
                    "DioFile::close should succeed with mock executor"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_read_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"Hello World"))
        });
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let buffer = Cursor::new(vec![0u8; 64]);
                let result = dio_file
                    .read(0, using_buf_mut(buffer))
                    .await
                    .expect("DioFile::read should succeed with mock executor");
                assert_eq!(
                    result.as_ref(),
                    b"Hello World",
                    "read buffer should contain the data written by the mock kernel"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "write buffer should contain the data passed to DioFile::write"
            );
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let dio_file = open_mock_dio_file().await;
                let result = dio_file.write(0, using_buf(b"hello".as_slice())).await;
                assert!(
                    result.is_ok(),
                    "DioFile::write should succeed with mock executor"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_open_uses_cached_device() {
        // The mock Statx returns a zeroed statx struct, so device_major=0 and device_minor=0.
        // Pre-populate the cache for (0, 0) so Device::get returns immediately without
        // touching /sys/dev/block/.
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                Device::add(0, 0, make_test_device()).await;
                let dio_file = DioFile::open("/dev/null")
                    .await
                    .expect("open should succeed with cached device");
                assert_eq!(
                    dio_file.device().logical_block_size.get(),
                    512,
                    "open should expose the cached device"
                );
                assert!(
                    dio_file.flags().contains(OpenFlags::DIRECT),
                    "open should set the DIRECT flag"
                );
                assert!(
                    dio_file.flags().contains(OpenFlags::READ_ONLY),
                    "open should set the READ_ONLY flag"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_create_uses_cached_device() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                Device::add(0, 0, make_test_device()).await;
                let dio_file = DioFile::create("/dev/null")
                    .await
                    .expect("create should succeed with cached device");
                assert_eq!(
                    dio_file.device().logical_block_size.get(),
                    512,
                    "create should expose the cached device"
                );
                assert!(
                    dio_file.flags().contains(OpenFlags::DIRECT),
                    "create should set the DIRECT flag"
                );
                assert!(
                    dio_file.flags().contains(OpenFlags::WRITE_ONLY),
                    "create should set the WRITE_ONLY flag"
                );
            })
            .expect("block_on should succeed");
    }
}
