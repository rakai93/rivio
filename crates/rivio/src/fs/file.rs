use std::{
    fmt::Debug,
    marker::PhantomData,
    ops::RangeBounds,
    os::fd::{AsRawFd, RawFd},
    path::Path,
    pin::Pin,
    slice,
    task::{Context, Poll},
};

use cfg_if::cfg_if;
use error_stack::Report;
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio_uring::{
    OpKey,
    fd::Fd,
    op::{
        Close, Fallocate, Fsync, IntoReadKind, IntoWriteKind, Op, OpResult, Open, OpenFlags,
        OpenMode, Read, ReadKind, Statx, StatxResult, StoresOp, Write, WriteKind,
    },
};

#[cfg(kernel_6_1)]
use futures_util::Stream;
#[cfg(kernel_6_1)]
use futures_util::stream::FusedStream;
#[cfg(kernel_6_9)]
use rivio_uring::op::Ftruncate;
#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, ReadMultishot, UsingGroup};

use crate::{
    Error, Result,
    executor::{Executor, WeakExecutor},
    fd_table::FdSlot,
    io::{AsyncRead, AsyncWrite},
    memory::io::IoBuffer,
    op_chain::{ChainableOps, OpPtrs},
    op_future::{OpFuture, RecoverableOpFuture},
    recoverable::RecoverableFuture,
};

#[cfg(kernel_6_1)]
use crate::op_stream::OpStream;

use super::OpenOptions;

pub use rivio_uring::op::{FallocateMode, FsyncFlags, StatxFlags, StatxMask};

/// A handle to an opened file.
///
/// Once opened, data can be read from or written to the file asynchronously.
/// Multiple operations are supported concurrently, this is reflected in the [`File`] API
/// by using `&self` as receiver on all methods.
///
/// # Example
///
/// The example below shows simple usage of a [`File`] object:
///
/// ```
/// # use std::io::Write;
/// use rivio::{prelude::*, fs::File};
///
/// # fn f() -> Result<(), Box<dyn std::error::Error>> {
/// # let mut file = tempfile::NamedTempFile::new()?;
/// # file.write_all(b"foo")?;
/// # let path = file.path();
/// let executor = Executor::new()?;
/// let result = executor.block_on(async {
///     let file = File::open(path).await?;
///     let buffer = Cursor::new(vec![0u8; 64]);
///     file.read(0, buffer).await
/// })??;
/// assert_eq!(result.as_ref(), &b"foo"[..]);
/// # Ok(())
/// # }
/// # f().expect("failed to run example");
/// ```
///
/// Writing data is done via [`write_all`](crate::io::AsyncWrite::write_all), which handles
/// partial writes automatically:
///
/// ```no_run
/// use rivio::{prelude::*, fs::File};
///
/// # fn f() -> Result<(), Box<dyn std::error::Error>> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let file = File::options()
///         .write(true).create(true)
///         .open("/tmp/example.txt").await?;
///     file.write_all(0, &b"hello world"[..]).await?;
///     file.close().await
/// })??;
/// # Ok(())
/// # }
/// ```
///
/// # Registered memory
///
/// While allocating a buffer on demand on the system heap works just fine,
/// I/O performance can greatly increase if the rivio executor uses registered buffers.
///
/// The [`File::alloc_io_buffer`] helper can be used to allocate from this registered
/// memory, if it is available:
///
/// ```
/// # use std::io::Write;
/// use rivio::{prelude::*, fs::File};
///
/// # fn f() -> Result<(), Box<dyn std::error::Error>> {
/// # let mut file = tempfile::NamedTempFile::new()?;
/// # file.write_all(b"foo")?;
/// # let path = file.path();
/// let executor = Executor::builder()
///     .io_memory(2 * 1024 * 1024)
///     .build()?;
/// let result = executor.block_on(async {
///     let file = File::open(path).await?;
///     let buffer = file.alloc_io_buffer(64);
///     assert!(buffer.is_io_memory());
///     file.read(0, buffer).await
/// })??;
/// assert_eq!(result.as_ref(), b"foo");
/// # Ok(())
/// # }
/// # f().expect("failed to run example");
/// ```
///
/// The usage of [`File::alloc_io_buffer`] is recommended in any case because it falls back
/// to allocating from the system heap if there in no registered memory available.
///
/// # Closing
///
/// Every file handle should be closed using [`File::close`]. If the file is dropped
/// without an explicit close, the fd table will attempt an asynchronous close and
/// emit a diagnostic warning.
#[derive(derive_more::Debug)]
pub struct File {
    #[debug(skip)]
    executor: WeakExecutor,
    flags: OpenFlags,
    slot: FdSlot,
}

impl File {
    /// Creates a new file object by wrapping the given raw file descriptor.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the file descriptor is valid.
    ///
    /// # Panics
    ///
    /// This method panics if called outside of an executor.
    #[inline]
    pub unsafe fn from_raw_fd(raw_fd: RawFd) -> Self {
        let executor =
            Executor::current().expect("`File::from_raw_fd` called outside of an executor");
        // SAFETY: Same safety requirements as this method
        unsafe { Self::from_raw_fd_and_executor(executor.downgrade(), raw_fd) }
    }

    /// Creates a new file object by wrapping the given raw file descriptor.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the file descriptor is valid.
    #[inline]
    pub(crate) unsafe fn from_raw_fd_and_executor(executor: WeakExecutor, raw_fd: RawFd) -> Self {
        let exec = executor.upgrade().expect("executor gone");
        let slot = exec.register_fd(raw_fd);
        Self {
            executor,
            flags: OpenFlags::empty(),
            slot,
        }
    }

    /// Promotes this file's descriptor to a fixed file for improved I/O performance.
    ///
    /// After promotion, all I/O operations on this file will use `IOSQE_FIXED_FILE`,
    /// avoiding per-operation `fget`/`fput` overhead in the kernel.
    ///
    /// # Errors
    ///
    /// Returns an error if kernel registration fails.
    ///
    /// # Panics
    ///
    /// Panics if the executor is already gone.
    pub fn promote_to_fixed(&mut self) -> Result<()> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::promote_to_fixed` called but executor is already gone");
        executor.promote_fd_to_fixed(&mut self.slot)
    }

    /// Open a file using the default open options.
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

    /// Open a file using the default write options.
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
    /// is *not* configured in any way, instead the builder method [`OpenOptions::open`]
    /// must be used.
    #[inline]
    pub fn options() -> OpenOptions {
        OpenOptions::default()
    }

    /// Returns a reference to the weak executor to which this file belongs.
    #[inline]
    pub(crate) fn executor(&self) -> &WeakExecutor {
        &self.executor
    }

    /// Returns the flags that were used to open this file.
    #[inline]
    pub fn flags(&self) -> OpenFlags {
        self.flags
    }

    /// Queries stats for this file.
    ///
    /// The given flags are adapted to ensure the ``statx`` call queries data from this file.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    pub fn statx(&self, mut flags: StatxFlags, mask: StatxMask) -> StatxFuture<'static> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::statx` called but executor is already gone");
        flags.insert(StatxFlags::EMPTY_PATH);
        StatxFuture::new(executor, self.slot.token(), None::<&Path>, flags, mask)
    }

    /// Allocates size on disk for this file.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    pub fn fallocate(
        &self,
        mode: FallocateMode,
        offset: u64,
        len: u64,
    ) -> FallocateFuture<'static> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::fallocate` called but executor is already gone");
        FallocateFuture::new(executor, self.slot.token(), mode, offset, len)
    }

    /// Truncates the file on disk.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    pub fn ftruncate(&self, len: u64) -> FtruncateFuture<'static> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::ftruncate` called but executor is already gone");
        FtruncateFuture::new(executor, self.slot.token(), len)
    }

    /// Perform a file synchronization.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    pub fn fsync<R: RangeBounds<u64> + Debug + 'static>(
        &self,
        flags: FsyncFlags,
        range: R,
    ) -> FsyncFuture<'static, R> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::fsync` called but executor is already gone");
        FsyncFuture::new(executor, self.slot.token(), flags, range)
    }

    /// Closes this file.
    ///
    /// # Panics
    ///
    /// This method panics if the executor that was used to create this file is already gone.
    #[inline]
    pub fn close(self) -> CloseFuture {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::close` called but executor is already gone");
        CloseFuture::from_op_future(executor.close_fd(self.slot))
    }

    /// Allocates an I/O buffer that is best suited for read and write operations from or to this file.
    ///
    /// Internally, this method tries to allocate a chunk from the executor's registered memory.
    /// Althought it is not necessary to use this type of buffer, it might improve I/O performance.
    ///
    /// # Panics
    ///
    /// This method panics if the internally determined alignment is invalid.
    pub fn alloc_io_buffer(&self, len: usize) -> IoBuffer {
        IoBuffer::alloc_from_current(len, None)
    }
}

impl crate::close_guard::SilentClose for File {
    #[inline]
    fn close_silently(self) {
        let _ = Box::pin(self.close()).detach();
    }
}

impl AsyncRead for File {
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
        let executor = self
            .executor
            .upgrade()
            .expect("`File::read` called but executor is already gone");
        ReadFuture::new(executor, self.slot.token(), offset, kind.into_read_kind())
    }

    #[cfg(kernel_6_1)]
    fn read_many<S: ProvidedBufferSource + Debug + Unpin + 'static>(
        &self,
        offset: u64,
        group: UsingGroup<S>,
    ) -> Self::ReadManyStream<'_, S> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::read_many` called but executor is already gone");
        ReadManyStream::new(executor, self.slot.token(), offset, group)
    }
}

impl AsyncWrite for File {
    type WriteFuture<'s, K: WriteKind>
        = WriteFuture<'s, K>
    where
        Self: 's;

    fn write<K: IntoWriteKind>(&self, offset: u64, kind: K) -> Self::WriteFuture<'_, K::Kind> {
        let executor = self
            .executor
            .upgrade()
            .expect("`File::write` called but executor is already gone");
        WriteFuture::new(executor, self.slot.token(), offset, kind.into_write_kind())
    }
}

impl AsRawFd for File {
    fn as_raw_fd(&self) -> std::os::unix::prelude::RawFd {
        self.slot.as_raw_fd()
    }
}

impl rivio_uring::fd::AsFd for File {
    #[inline]
    fn as_fd(&self) -> Fd<'_> {
        self.slot.token()
    }
}

impl AsRef<File> for File {
    #[inline]
    fn as_ref(&self) -> &File {
        self
    }
}

impl super::IoDescriptor for File {}

/// Future returned by [`File::open`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct OpenFuture {
    executor: Executor,
    flags: OpenFlags,
    #[pin]
    f: OpFuture<Open>,
}

impl OpenFuture {
    #[inline]
    pub fn new(
        executor: Executor,
        path: impl AsRef<Path>,
        flags: OpenFlags,
        mode: OpenMode,
    ) -> Self {
        Self {
            executor: executor.clone(),
            flags,
            f: OpFuture::new(executor, Open::new(path.as_ref(), flags, mode)),
        }
    }
}

impl Future for OpenFuture {
    type Output = Result<File>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        let mut this = self.project();
        match this.f.as_mut().poll(cx) {
            Poll::Ready(Ok(fd)) => {
                let slot = this.executor.register_fd(fd.as_raw_fd());
                Poll::Ready(Ok(File {
                    executor: this.executor.downgrade(),
                    flags: *this.flags,
                    slot,
                }))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl ChainableOps for OpenFuture {
    type Ok = File;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        &self.executor
    }
}

impl FusedFuture for OpenFuture {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`File::statx`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct StatxFuture<'a> {
    #[pin]
    f: OpFuture<Statx>,
    _lifetime: PhantomData<&'a ()>,
}

impl StatxFuture<'_> {
    #[inline]
    pub fn new(
        executor: Executor,
        fd: Fd<'_>,
        path: Option<impl AsRef<Path>>,
        flags: StatxFlags,
        mask: StatxMask,
    ) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(
                executor,
                Statx::new(
                    fd,
                    path.map(|path| path.as_ref().to_path_buf()),
                    flags,
                    mask,
                ),
            ),
            _lifetime: PhantomData,
        }
    }
}

impl Future for StatxFuture<'_> {
    type Output = Result<StatxResult>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl ChainableOps for StatxFuture<'_> {
    type Ok = StatxResult;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl FusedFuture for StatxFuture<'_> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`File::fallocate`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct FallocateFuture<'a> {
    #[pin]
    f: OpFuture<Fallocate>,
    _lifetime: PhantomData<&'a ()>,
}

impl FallocateFuture<'_> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, mode: FallocateMode, offset: u64, len: u64) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Fallocate::new(fd, mode, offset, len)),
            _lifetime: PhantomData,
        }
    }
}

impl Future for FallocateFuture<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl ChainableOps for FallocateFuture<'_> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl FusedFuture for FallocateFuture<'_> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Holds the data needed for the blocking `ftruncate(2)` fallback when
/// `IORING_OP_FTRUNCATE` is unavailable (kernel < 6.9).
#[cfg(not(kernel_6_9))]
struct BlockingFtruncate {
    raw_fd: std::os::fd::RawFd,
    len: i64,
}

/// Future returned by [`File::ftruncate`].
///
/// On kernels >= 6.9, this uses `IORING_OP_FTRUNCATE` via `io_uring` and implements
/// [`ChainableOps`]. On older kernels, falls back to a synchronous `ftruncate(2)` syscall
/// and does not support chaining.
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct FtruncateFuture<'a> {
    #[cfg(kernel_6_9)]
    #[pin]
    f: OpFuture<Ftruncate>,
    #[cfg(not(kernel_6_9))]
    f: BlockingFtruncate,
    _lifetime: PhantomData<&'a ()>,
}

impl FtruncateFuture<'_> {
    /// Creates a new ftruncate future.
    ///
    /// # Panics
    ///
    /// Panics if `len` exceeds `i64::MAX` (on kernels < 6.9 which use the blocking fallback).
    #[inline]
    #[allow(clippy::needless_pass_by_value)] // executor is consumed in the kernel_6_9 branch
    pub fn new(executor: Executor, fd: Fd<'_>, len: u64) -> Self {
        cfg_if! {
            if #[cfg(kernel_6_9)] {
                // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
                // guaranteeing the fd outlives the operation.
                let fd = unsafe { fd.erase_lifetime() };
                Self {
                    f: OpFuture::new(executor, Ftruncate::new(fd, len)),
                    _lifetime: PhantomData,
                }
            } else {
                let _ = executor;
                let len = i64::try_from(len).expect("file length exceeds i64::MAX");
                Self {
                    f: BlockingFtruncate { raw_fd: fd.as_raw_fd(), len },
                    _lifetime: PhantomData,
                }
            }
        }
    }
}

impl Future for FtruncateFuture<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if! {
            if #[cfg(kernel_6_9)] {
                self.project().f.poll(cx)
            } else {
                let _ = cx;
                let this = self.project();
                // SAFETY: raw_fd is a valid file descriptor obtained from a File.
                let ret = unsafe { libc::ftruncate(this.f.raw_fd, this.f.len) };
                crate::blocking_syscall(ret)?;
                Poll::Ready(Ok(()))
            }
        }
    }
}

#[cfg(kernel_6_9)]
impl ChainableOps for FtruncateFuture<'_> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`File::fsync`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct FsyncFuture<'a, R>
where
    R: RangeBounds<u64>,
    R: Debug,
    R: 'static,
{
    #[pin]
    f: OpFuture<Fsync<R>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<R: RangeBounds<u64> + Debug + 'static> FsyncFuture<'_, R> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, flags: FsyncFlags, range: R) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Fsync::new(fd, flags, range)),
            _lifetime: PhantomData,
        }
    }
}

impl<R: RangeBounds<u64> + Debug + 'static> Future for FsyncFuture<'_, R> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<R: RangeBounds<u64> + Debug + 'static> ChainableOps for FsyncFuture<'_, R> {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<R: RangeBounds<u64> + Debug + 'static> FusedFuture for FsyncFuture<'_, R> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`File::read`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct ReadFuture<'a, K>
where
    K: ReadKind,
{
    #[pin]
    f: OpFuture<Read<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: ReadKind> ReadFuture<'_, K> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, offset: u64, kind: K) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Read::new(fd, offset, kind)),
            _lifetime: PhantomData,
        }
    }
}

impl<K: ReadKind> Future for ReadFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: ReadKind> ChainableOps for ReadFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: ReadKind> FusedFuture for ReadFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<'a, K: ReadKind> RecoverableFuture for ReadFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableReadFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableReadFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`ReadFuture`] adapter that preserves the read buffer on error.
///
/// Created by [`ReadFuture::recoverable`]. On success the result is the same as
/// [`ReadFuture`]. On error, the buffer can be reclaimed via [`rivio_uring::op::OpError::into_recoverable`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableReadFuture<'a, K: ReadKind> {
    #[pin]
    f: RecoverableOpFuture<Read<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: ReadKind> Future for RecoverableReadFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: ReadKind> FusedFuture for RecoverableReadFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<Read<K>>` which implements StoresOp.
unsafe impl<K: ReadKind> StoresOp for RecoverableReadFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

impl<K: ReadKind> RecoverableReadFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: ReadKind> ChainableOps for RecoverableReadFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Stream returned by [`File::read_many`].
#[cfg(kernel_6_1)]
#[pin_project]
#[must_use = "streams do nothing unless polled"]
pub struct ReadManyStream<'a, S: ProvidedBufferSource + Debug + Unpin + 'static> {
    #[pin]
    f: OpStream<ReadMultishot<S>>,
    _lifetime: PhantomData<&'a ()>,
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> ReadManyStream<'_, S> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, offset: u64, group: UsingGroup<S>) -> Self {
        // SAFETY: The lifetime 'a binds this stream to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpStream::new(executor, ReadMultishot::new(fd, offset, group)),
            _lifetime: PhantomData,
        }
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> Stream for ReadManyStream<'_, S> {
    type Item = Result<S::Buffer>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().f.poll_next(cx)
    }
}

#[cfg(kernel_6_1)]
impl<S: ProvidedBufferSource + Debug + Unpin + 'static> FusedStream for ReadManyStream<'_, S> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Future returned by [`File::write`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct WriteFuture<'a, K>
where
    K: WriteKind,
{
    #[pin]
    f: OpFuture<Write<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: WriteKind> WriteFuture<'_, K> {
    #[inline]
    pub fn new(executor: Executor, fd: Fd<'_>, offset: u64, kind: K) -> Self {
        // SAFETY: The lifetime 'a binds this future to the FdSlot owner,
        // guaranteeing the fd outlives the operation.
        let fd = unsafe { fd.erase_lifetime() };
        Self {
            f: OpFuture::new(executor, Write::new(fd, offset, kind)),
            _lifetime: PhantomData,
        }
    }
}

impl<K: WriteKind> Future for WriteFuture<'_, K> {
    type Output = Result<K::Ok>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: WriteKind> ChainableOps for WriteFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: WriteKind> FusedFuture for WriteFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

impl<'a, K: WriteKind> RecoverableFuture for WriteFuture<'a, K> {
    type Ok = K::Ok;
    type Recoverable = K;
    type WithRecovery = RecoverableWriteFuture<'a, K>;

    #[inline]
    fn recoverable(self) -> Self::WithRecovery {
        RecoverableWriteFuture {
            f: self.f.recoverable(),
            _lifetime: PhantomData,
        }
    }
}

/// A [`WriteFuture`] adapter that preserves the write buffer on error.
///
/// Created by [`WriteFuture::recoverable`]. On success the result is the same as
/// [`WriteFuture`]. On error, the buffer can be reclaimed via [`rivio_uring::op::OpError::into_recoverable`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RecoverableWriteFuture<'a, K: WriteKind> {
    #[pin]
    f: RecoverableOpFuture<Write<K>>,
    _lifetime: PhantomData<&'a ()>,
}

impl<K: WriteKind> Future for RecoverableWriteFuture<'_, K> {
    type Output = OpResult<K::Ok, K, Report<Error>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl<K: WriteKind> FusedFuture for RecoverableWriteFuture<'_, K> {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

// SAFETY: Projects through `#[pin] f: RecoverableOpFuture<Write<K>>` which implements StoresOp.
unsafe impl<K: WriteKind> StoresOp for RecoverableWriteFuture<'_, K> {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        self.project().f.op_mut()
    }
}

impl<K: WriteKind> RecoverableWriteFuture<'_, K> {
    /// Collects the raw operation pointer for linked submission.
    ///
    /// # Safety
    ///
    /// The returned pointer is only valid while `self` is pinned.
    #[inline]
    pub unsafe fn collect_op_ptrs(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    /// Stores an operation key assigned by linked submission.
    #[inline]
    pub fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    /// Returns the executor this future is bound to.
    #[inline]
    pub fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl<K: WriteKind> ChainableOps for RecoverableWriteFuture<'_, K> {
    type Ok = K::Ok;

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Delegates to the inner future which upholds the same contract.
        unsafe { self.project().f.collect_op_ptrs(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

/// Future returned by [`File::close`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct CloseFuture {
    #[pin]
    f: OpFuture<Close>,
}

impl CloseFuture {
    #[inline]
    pub(crate) fn from_op_future(f: OpFuture<Close>) -> Self {
        Self { f }
    }

    /// Detaches the close, allowing it to complete in the background.
    ///
    /// See [`OpFuture::detach`] for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full.
    #[inline]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        // SAFETY: self is Pin<Box<...>> — heap-stable address.
        let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
        if let Some((index, executor)) = detach_info {
            let erased: Pin<Box<dyn StoresOp>> = self;
            executor.detach_slot(index, erased);
        }
        Ok(())
    }
}

// SAFETY: Projects through `#[pin] f: OpFuture<Close>` which implements StoresOp.
unsafe impl StoresOp for CloseFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for CloseFuture {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        self.project().f.poll(cx)
    }
}

impl ChainableOps for CloseFuture {
    type Ok = ();

    #[inline]
    unsafe fn collect_op_ptrs_and_mark_submitted(self: Pin<&mut Self>, out: &mut OpPtrs) {
        // SAFETY: Caller guarantees self remains pinned (contract of `collect_op_ptrs`).
        unsafe { self.project().f.collect_op_ptrs_and_mark_submitted(out) };
    }

    #[inline]
    fn store_op_keys(self: Pin<&mut Self>, keys: &mut slice::Iter<'_, OpKey>) {
        self.project().f.store_op_keys(keys);
    }

    #[inline]
    fn executor(&self) -> &Executor {
        self.f.executor()
    }
}

impl FusedFuture for CloseFuture {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::os::fd::AsRawFd as _;
    use std::rc::Rc;

    #[cfg(kernel_6_1)]
    use crate::executor::Executor;
    use bytes::{Buf as _, BufMut as _};
    #[cfg(kernel_6_1)]
    use futures_util::StreamExt as _;
    #[cfg(kernel_6_1)]
    use rivio_uring::op::using_group;
    use rivio_uring::{
        Cqe,
        op::{FallocateMode, FsyncFlags, StatxFlags, StatxMask, using_buf, using_buf_mut},
        probe::UringOperation,
    };

    use super::{File, OpenFlags};
    use crate::{
        io::{AsyncRead, AsyncWrite},
        prelude::Cursor,
        recoverable::RecoverableFuture,
        utils::tests::{copy_into_sqe_addr, cqe_with_result, make_executor, sqe_addr_as_slice},
    };

    async fn open_mock_file() -> File {
        File::open("/dev/null")
            .await
            .expect("open should succeed with mock executor")
    }

    #[test_log::test]
    fn test_options_returns_empty_flags() {
        let opts = File::options();
        assert_eq!(
            opts.flags(),
            OpenFlags::empty(),
            "File::options() should return default OpenOptions with empty flags"
        );
    }

    #[test_log::test]
    fn test_open_sets_read_only_flag() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                assert_eq!(
                    file.flags(),
                    OpenFlags::READ_ONLY,
                    "File::open should set READ_ONLY flag"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_create_sets_write_flags() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = File::create("/dev/null")
                    .await
                    .expect("create should succeed with mock executor");
                assert_eq!(
                    file.flags(),
                    OpenFlags::WRITE_ONLY | OpenFlags::CREATE | OpenFlags::TRUNCATE,
                    "File::create should set WRITE_ONLY | CREATE | TRUNCATE flags"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_alloc_io_buffer_returns_correct_capacity() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let buf = file.alloc_io_buffer(128);
                assert_eq!(
                    buf.remaining_mut(),
                    128,
                    "alloc_io_buffer should allocate a buffer with 128 bytes of write capacity"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_as_raw_fd_returns_mock_fd() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                assert_eq!(
                    file.as_raw_fd(),
                    0,
                    "as_raw_fd should return 0 (mock retval for open)"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_from_raw_fd_wraps_given_fd() {
        let executor = make_executor();
        executor
            .block_on(async {
                let real_file = std::fs::File::open("/dev/null").expect("should open /dev/null");
                let expected_raw = real_file.as_raw_fd();
                let raw_fd = std::os::fd::IntoRawFd::into_raw_fd(real_file);
                // SAFETY: raw_fd is a valid /dev/null file descriptor owned by us
                let file = unsafe { File::from_raw_fd(raw_fd) };
                assert_eq!(
                    file.as_raw_fd(),
                    expected_raw,
                    "from_raw_fd should wrap the given fd"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_statx_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Statx, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.statx(StatxFlags::empty(), StatxMask::empty()).await;
                assert!(result.is_ok(), "statx should succeed with mock executor");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_fallocate_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Fallocate, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.fallocate(FallocateMode::empty(), 0, 4096).await;
                assert!(
                    result.is_ok(),
                    "fallocate should succeed with mock executor"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[cfg(kernel_6_9)]
    fn test_ftruncate_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Ftruncate, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.ftruncate(0).await;
                assert!(
                    result.is_ok(),
                    "ftruncate should succeed with mock executor"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    #[cfg(not(kernel_6_9))]
    fn test_ftruncate_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                // Use a real tmpfile so the libc::ftruncate syscall succeeds.
                // We use from_raw_fd with the real fd rather than File::open which
                // goes through the mock uring and returns fd=0.
                let tmp = tempfile::NamedTempFile::new().expect("should create tempfile");
                let raw_fd = std::os::fd::AsRawFd::as_raw_fd(&tmp);
                // SAFETY: raw_fd is a valid fd owned by tmp which outlives this block
                let file = unsafe { File::from_raw_fd(raw_fd) };
                let result = file.ftruncate(0).await;
                assert!(
                    result.is_ok(),
                    "ftruncate fallback should succeed on a real fd: {:?}",
                    result.unwrap_err()
                );
                // Forget the File so it doesn't try to close fd via uring
                std::mem::forget(file);
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_fsync_completes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_op(UringOperation::Fsync, Cqe::ZEROED);
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.fsync(FsyncFlags::empty(), ..).await;
                assert!(result.is_ok(), "fsync should succeed with mock executor");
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
                let file = open_mock_file().await;
                let result = file.close().await;
                assert!(result.is_ok(), "close should succeed with mock executor");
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
                let file = open_mock_file().await;
                let buffer = Cursor::new(vec![0u8; 64]);
                let result = file
                    .read(0, using_buf_mut(buffer))
                    .await
                    .expect("read should succeed with mock executor");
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
                b"hello world",
                "write buffer should contain the data passed to file.write"
            );
            Some(cqe_with_result(11))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.write(0, using_buf(b"hello world".as_slice())).await;
                assert!(result.is_ok(), "write should succeed with mock executor");
            })
            .expect("block_on should succeed");
    }

    #[cfg(kernel_6_1)]
    #[test_log::test]
    fn test_read_many_terminates_on_empty_read() {
        let executor = make_executor();
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let group = Executor::current()
                    .unwrap()
                    .provided_buffer_groups_mut()
                    .alloc_group(4096, 512);
                let mut stream = std::pin::pin!(file.read_many(0, using_group(&group)));
                // Mock completes with Cqe::ZEROED → 0 bytes, no MORE flag → stream yields one
                // empty buffer then ends
                let buffer = stream
                    .as_mut()
                    .next()
                    .await
                    .expect("read_many should yield one item from the mock CQE")
                    .expect("read many stream should succeed");
                assert_eq!(
                    buffer.remaining(),
                    0,
                    "read_many with empty CQE should yield a zero-byte buffer"
                );
                let item2 = stream.as_mut().next().await;
                assert!(
                    item2.is_none(),
                    "read_many should be done after the empty completion"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_all_full_write() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "write_all should pass the full buffer to write"
            );
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let buf = file
                    .write_all(0, b"hello".as_slice())
                    .await
                    .expect("write_all should succeed");
                assert!(
                    !buf.has_remaining(),
                    "buffer should be fully consumed after write_all"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_all_partial_writes() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        // First write: only 3 of 5 bytes written
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"hello",
                "first write should see full buffer"
            );
            Some(cqe_with_result(3))
        });
        // Second write: remaining 2 bytes
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            assert_eq!(
                sqe_addr_as_slice(sqe),
                b"lo",
                "second write should see remaining bytes"
            );
            Some(cqe_with_result(2))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let buf = file
                    .write_all(0, b"hello".as_slice())
                    .await
                    .expect("write_all with partial writes should succeed");
                assert!(
                    !buf.has_remaining(),
                    "buffer should be fully consumed after write_all"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_all_offset_tracking() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);

        let observed_offset = Rc::new(Cell::new(0u64));
        let offset_clone = observed_offset.clone();
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            offset_clone.set(sqe.off);
            Some(cqe_with_result(3))
        });
        let offset_clone2 = observed_offset.clone();
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            offset_clone2.set(sqe.off);
            Some(cqe_with_result(2))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                file.write_all(100, b"hello".as_slice())
                    .await
                    .expect("write_all should succeed");
            })
            .expect("block_on should succeed");
        assert_eq!(
            observed_offset.get(),
            103,
            "second write should use offset 100 + 3 = 103"
        );
    }

    #[test_log::test]
    fn test_write_all_write_zero_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(0))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.write_all(0, b"hello".as_slice()).await;
                let err = result.expect_err("write_all should fail on zero-byte write");
                assert_eq!(
                    *err.current_context(),
                    crate::Error::WriteZero,
                    "error should be WriteZero"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_all_error_propagation() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(-5)) // EIO
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let result = file.write_all(0, b"hello".as_slice()).await;
                assert!(
                    result.is_err(),
                    "write_all should propagate I/O errors from write"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_all_empty_buffer() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        // No write expectation — write should never be called
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let buf: &[u8] = b"";
                let result = file
                    .write_all(0, buf)
                    .await
                    .expect("write_all with empty buffer should succeed immediately");
                assert_eq!(result.remaining(), 0, "empty buffer should still be empty");
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_recoverable_returns_buffer_on_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(-libc::EIO))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let data: &[u8] = b"important payload";
                let result = file.write(0, using_buf(data)).recoverable().await;
                let err = result.expect_err("write should fail with EIO");
                let recovered = err.into_recoverable();
                assert_eq!(
                    recovered.get_ref().unwrap().chunk(),
                    b"important payload",
                    "recovered buffer should contain the original data unchanged"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_write_recoverable_returns_buffer_on_success() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Write {
                return None;
            }
            Some(cqe_with_result(5))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let data: &[u8] = b"hello";
                let result = file.write(0, using_buf(data)).recoverable().await;
                let (buf, n) = result.expect("write should succeed");
                assert_eq!(n, 5);
                assert!(
                    buf.chunk().is_empty(),
                    "buffer should be fully advanced on success"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_read_recoverable_returns_buffer_on_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(cqe_with_result(-libc::EIO))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let buffer = Cursor::new(vec![0u8; 64]);
                let result = file.read(0, using_buf_mut(buffer)).recoverable().await;
                let err = result.expect_err("read should fail with EIO");
                let mut recovered = err.into_recoverable();
                assert_eq!(
                    recovered.take().unwrap().remaining_mut(),
                    64,
                    "recovered buffer should retain its original capacity"
                );
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_read_recoverable_returns_buffer_on_success() {
        let executor = make_executor();
        executor.expect_op(UringOperation::OpenAt, Cqe::ZEROED);
        executor.expect_sqe(|sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            Some(copy_into_sqe_addr(sqe, b"hello"))
        });
        executor
            .block_on(async {
                let file = open_mock_file().await;
                let buffer = Cursor::new(vec![0u8; 64]);
                let result = file.read(0, using_buf_mut(buffer)).recoverable().await;
                let buf = result.expect("read should succeed");
                assert_eq!(buf.as_ref(), b"hello");
            })
            .expect("block_on should succeed");
    }
}
