//! Asynchronous filesystem manipulation operations.
//!
//! This module provides free functions for common filesystem operations such as
//! renaming, removing, and creating files, directories, and links.
//!
//! On kernels >= 5.11, these operations use `io_uring` for fully asynchronous execution.
//! On older kernels, they fall back to blocking libc syscalls.

use std::{
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    slice,
    task::{Context, Poll},
};

#[cfg(not(kernel_5_11))]
use std::{ffi::CString, os::unix::ffi::OsStrExt};

use error_stack::ResultExt;
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio_uring::OpKey;
use rivio_uring::op::{Statx, StatxFlags, StatxMask};

#[cfg(kernel_5_11)]
use rivio_uring::op::{
    LinkAt, LinkFlags, MkdirAt, OpenMode, RenameAt, RenameFlags, SymlinkAt, UnlinkAt, UnlinkFlags,
};
#[cfg(kernel_5_11)]
use rivio_uring::op::{Op, StoresOp};

use crate::{
    Error, Result,
    executor::Executor,
    op_chain::{ChainableOps, OpPtrs},
    op_future::OpFuture,
};

/// Renames a file or directory from one path to another.
///
/// If `to` already exists, it is replaced. Both paths must reside on the
/// same filesystem.
///
/// This is the async equivalent of [`std::fs::rename`].
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> RenameFuture {
    let executor = Executor::current().expect("`rename` called outside of an executor");
    RenameFuture::new(executor, from.as_ref(), to.as_ref())
}

/// Future returned by [`rename`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RenameFuture {
    #[cfg(kernel_5_11)]
    #[pin]
    f: OpFuture<RenameAt>,
    #[cfg(not(kernel_5_11))]
    inner: BlockingRename,
    #[cfg(not(kernel_5_11))]
    terminated: bool,
}

impl RenameFuture {
    fn new(executor: Executor, from: &Path, to: &Path) -> Self {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                Self {
                    f: OpFuture::new(executor, RenameAt::new(from, to, RenameFlags::default())),
                }
            } else {
                drop(executor);
                Self { inner: BlockingRename::new(from, to), terminated: false }
            }
        }
    }

    /// Detaches the operation, ensuring it executes without awaiting.
    ///
    /// On kernels that support the `io_uring` operation, it is submitted to the ring
    /// and completes asynchronously. On older kernels, the syscall is performed
    /// synchronously before returning (unless it already executed via a prior poll).
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full (`io_uring` path only).
    #[allow(unused_mut)]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                // SAFETY: self is Pin<Box<...>> — heap-stable address.
                let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
                if let Some((index, executor)) = detach_info {
                    let erased: Pin<Box<dyn StoresOp>> = self;
                    executor.detach_slot(index, erased);
                }
                Ok(())
            } else {
                // On older kernels, no io_uring path — run the syscall synchronously.
                // The struct is Unpin on this path, so Pin<Box<Self>> auto-derefs.
                if !self.terminated {
                    let _ = self.inner.run();
                }
                Ok(())
            }
        }
    }
}

// SAFETY: Projects through `#[pin] f: OpFuture<RenameAt>` which implements StoresOp.
#[cfg(kernel_5_11)]
unsafe impl StoresOp for RenameFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for RenameFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                self.project().f.poll(cx)
            } else {
                let this = self.project();
                let _ = cx;
                *this.terminated = true;
                Poll::Ready(this.inner.run())
            }
        }
    }
}

#[cfg(kernel_5_11)]
impl ChainableOps for RenameFuture {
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

impl FusedFuture for RenameFuture {
    fn is_terminated(&self) -> bool {
        #[cfg(kernel_5_11)]
        {
            self.f.is_terminated()
        }
        #[cfg(not(kernel_5_11))]
        {
            self.terminated
        }
    }
}

#[cfg(not(kernel_5_11))]
struct BlockingRename {
    old_path: CString,
    new_path: CString,
}

#[cfg(not(kernel_5_11))]
impl BlockingRename {
    fn new(from: &Path, to: &Path) -> Self {
        Self {
            old_path: CString::new(from.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
            new_path: CString::new(to.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
        }
    }

    fn run(&self) -> Result<()> {
        // SAFETY: CString pointers are valid null-terminated strings.
        let ret = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                self.old_path.as_ptr(),
                libc::AT_FDCWD,
                self.new_path.as_ptr(),
                0,
            )
        };
        crate::blocking_syscall(ret)
            .map(|_| ())
            .attach("failed to rename file")
    }
}

/// Removes a file from the filesystem.
///
/// Returns an error if the path does not exist or is a directory.
/// To remove a directory, use [`remove_dir`] instead.
///
/// This is the async equivalent of [`std::fs::remove_file`].
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn remove_file(path: impl AsRef<Path>) -> RemoveFileFuture {
    let executor = Executor::current().expect("`remove_file` called outside of an executor");
    RemoveFileFuture::new(executor, path.as_ref())
}

/// Future returned by [`remove_file`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RemoveFileFuture {
    #[cfg(kernel_5_11)]
    #[pin]
    f: OpFuture<UnlinkAt>,
    #[cfg(not(kernel_5_11))]
    inner: BlockingUnlink,
    #[cfg(not(kernel_5_11))]
    terminated: bool,
}

impl RemoveFileFuture {
    fn new(executor: Executor, path: &Path) -> Self {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                Self {
                    f: OpFuture::new(executor, UnlinkAt::new(path, UnlinkFlags::default())),
                }
            } else {
                drop(executor);
                Self { inner: BlockingUnlink::new(path, 0), terminated: false }
            }
        }
    }

    /// Detaches the operation, ensuring it executes without awaiting.
    ///
    /// See [`RenameFuture::detach`] for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full (`io_uring` path only).
    #[allow(unused_mut)]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                // SAFETY: self is Pin<Box<...>> — heap-stable address.
                let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
                if let Some((index, executor)) = detach_info {
                    let erased: Pin<Box<dyn StoresOp>> = self;
                    executor.detach_slot(index, erased);
                }
                Ok(())
            } else {
                // On older kernels, no io_uring path — run the syscall synchronously.
                // The struct is Unpin on this path, so Pin<Box<Self>> auto-derefs.
                if !self.terminated {
                    let _ = self.inner.run();
                }
                Ok(())
            }
        }
    }
}

// SAFETY: Projects through `#[pin] f` which implements StoresOp.
#[cfg(kernel_5_11)]
unsafe impl StoresOp for RemoveFileFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for RemoveFileFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                self.project().f.poll(cx)
            } else {
                let this = self.project();
                let _ = cx;
                *this.terminated = true;
                Poll::Ready(this.inner.run())
            }
        }
    }
}

#[cfg(kernel_5_11)]
impl ChainableOps for RemoveFileFuture {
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

impl FusedFuture for RemoveFileFuture {
    fn is_terminated(&self) -> bool {
        #[cfg(kernel_5_11)]
        {
            self.f.is_terminated()
        }
        #[cfg(not(kernel_5_11))]
        {
            self.terminated
        }
    }
}

/// Removes an empty directory.
///
/// Returns an error if the directory does not exist or is not empty.
/// To remove a file, use [`remove_file`] instead.
///
/// This is the async equivalent of [`std::fs::remove_dir`].
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn remove_dir(path: impl AsRef<Path>) -> RemoveDirFuture {
    let executor = Executor::current().expect("`remove_dir` called outside of an executor");
    RemoveDirFuture::new(executor, path.as_ref())
}

/// Future returned by [`remove_dir`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct RemoveDirFuture {
    #[cfg(kernel_5_11)]
    #[pin]
    f: OpFuture<UnlinkAt>,
    #[cfg(not(kernel_5_11))]
    inner: BlockingUnlink,
    #[cfg(not(kernel_5_11))]
    terminated: bool,
}

impl RemoveDirFuture {
    fn new(executor: Executor, path: &Path) -> Self {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                Self {
                    f: OpFuture::new(executor, UnlinkAt::new(path, UnlinkFlags::REMOVEDIR)),
                }
            } else {
                drop(executor);
                Self { inner: BlockingUnlink::new(path, libc::AT_REMOVEDIR), terminated: false }
            }
        }
    }

    /// Detaches the operation, ensuring it executes without awaiting.
    ///
    /// See [`RenameFuture::detach`] for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full (`io_uring` path only).
    #[allow(unused_mut)]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                // SAFETY: self is Pin<Box<...>> — heap-stable address.
                let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
                if let Some((index, executor)) = detach_info {
                    let erased: Pin<Box<dyn StoresOp>> = self;
                    executor.detach_slot(index, erased);
                }
                Ok(())
            } else {
                // On older kernels, no io_uring path — run the syscall synchronously.
                // The struct is Unpin on this path, so Pin<Box<Self>> auto-derefs.
                if !self.terminated {
                    let _ = self.inner.run();
                }
                Ok(())
            }
        }
    }
}

// SAFETY: Projects through `#[pin] f` which implements StoresOp.
#[cfg(kernel_5_11)]
unsafe impl StoresOp for RemoveDirFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for RemoveDirFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                self.project().f.poll(cx)
            } else {
                let this = self.project();
                let _ = cx;
                *this.terminated = true;
                Poll::Ready(this.inner.run())
            }
        }
    }
}

#[cfg(kernel_5_11)]
impl ChainableOps for RemoveDirFuture {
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

impl FusedFuture for RemoveDirFuture {
    fn is_terminated(&self) -> bool {
        #[cfg(kernel_5_11)]
        {
            self.f.is_terminated()
        }
        #[cfg(not(kernel_5_11))]
        {
            self.terminated
        }
    }
}

#[cfg(not(kernel_5_11))]
struct BlockingUnlink {
    path: CString,
    flags: i32,
}

#[cfg(not(kernel_5_11))]
impl BlockingUnlink {
    fn new(path: &Path, flags: i32) -> Self {
        Self {
            path: CString::new(path.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
            flags,
        }
    }

    fn run(&self) -> Result<()> {
        // SAFETY: CString pointer is a valid null-terminated string.
        let ret = unsafe { libc::unlinkat(libc::AT_FDCWD, self.path.as_ptr(), self.flags) };
        crate::blocking_syscall(ret)
            .map(|_| ())
            .attach("failed to unlink path")
    }
}

/// Creates a new, empty directory at the given path.
///
/// The directory is created with permissions `0o777`, subject to the
/// process umask. Returns an error if the directory already exists or
/// the parent directory does not exist.
///
/// To create a directory and all its missing parents, use [`create_dir_all`].
///
/// This is the async equivalent of [`std::fs::create_dir`].
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn create_dir(path: impl AsRef<Path>) -> CreateDirFuture {
    let executor = Executor::current().expect("`create_dir` called outside of an executor");
    CreateDirFuture::new(executor, path.as_ref())
}

/// Future returned by [`create_dir`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct CreateDirFuture {
    #[cfg(kernel_5_11)]
    #[pin]
    f: OpFuture<MkdirAt>,
    #[cfg(not(kernel_5_11))]
    inner: BlockingMkdir,
    #[cfg(not(kernel_5_11))]
    terminated: bool,
}

impl CreateDirFuture {
    fn new(executor: Executor, path: &Path) -> Self {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                Self {
                    f: OpFuture::new(
                        executor,
                        MkdirAt::new(path, OpenMode::from_bits_retain(0o777)),
                    ),
                }
            } else {
                drop(executor);
                Self { inner: BlockingMkdir::new(path), terminated: false }
            }
        }
    }

    /// Detaches the operation, ensuring it executes without awaiting.
    ///
    /// See [`RenameFuture::detach`] for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full (`io_uring` path only).
    #[allow(unused_mut)]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                // SAFETY: self is Pin<Box<...>> — heap-stable address.
                let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
                if let Some((index, executor)) = detach_info {
                    let erased: Pin<Box<dyn StoresOp>> = self;
                    executor.detach_slot(index, erased);
                }
                Ok(())
            } else {
                // On older kernels, no io_uring path — run the syscall synchronously.
                // The struct is Unpin on this path, so Pin<Box<Self>> auto-derefs.
                if !self.terminated {
                    let _ = self.inner.run();
                }
                Ok(())
            }
        }
    }
}

// SAFETY: Projects through `#[pin] f` which implements StoresOp.
#[cfg(kernel_5_11)]
unsafe impl StoresOp for CreateDirFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for CreateDirFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                self.project().f.poll(cx)
            } else {
                let this = self.project();
                let _ = cx;
                *this.terminated = true;
                Poll::Ready(this.inner.run())
            }
        }
    }
}

#[cfg(kernel_5_11)]
impl ChainableOps for CreateDirFuture {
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

impl FusedFuture for CreateDirFuture {
    fn is_terminated(&self) -> bool {
        #[cfg(kernel_5_11)]
        {
            self.f.is_terminated()
        }
        #[cfg(not(kernel_5_11))]
        {
            self.terminated
        }
    }
}

#[cfg(not(kernel_5_11))]
struct BlockingMkdir {
    path: CString,
}

#[cfg(not(kernel_5_11))]
impl BlockingMkdir {
    fn new(path: &Path) -> Self {
        Self {
            path: CString::new(path.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
        }
    }

    fn run(&self) -> Result<()> {
        // SAFETY: CString pointer is a valid null-terminated string.
        let ret = unsafe { libc::mkdirat(libc::AT_FDCWD, self.path.as_ptr(), 0o777) };
        crate::blocking_syscall(ret)
            .map(|_| ())
            .attach("failed to create directory")
    }
}

/// Creates a symbolic link at `link` pointing to `original`.
///
/// The `original` path is stored as-is in the symlink and is not required
/// to exist at the time of creation.
///
/// This is the async equivalent of [`std::os::unix::fs::symlink`].
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn symlink(original: impl AsRef<Path>, link: impl AsRef<Path>) -> SymlinkFuture {
    let executor = Executor::current().expect("`symlink` called outside of an executor");
    SymlinkFuture::new(executor, original.as_ref(), link.as_ref())
}

/// Future returned by [`symlink`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SymlinkFuture {
    #[cfg(kernel_5_11)]
    #[pin]
    f: OpFuture<SymlinkAt>,
    #[cfg(not(kernel_5_11))]
    inner: BlockingSymlink,
    #[cfg(not(kernel_5_11))]
    terminated: bool,
}

impl SymlinkFuture {
    fn new(executor: Executor, original: &Path, link: &Path) -> Self {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                Self {
                    f: OpFuture::new(executor, SymlinkAt::new(original, link)),
                }
            } else {
                drop(executor);
                Self { inner: BlockingSymlink::new(original, link), terminated: false }
            }
        }
    }

    /// Detaches the operation, ensuring it executes without awaiting.
    ///
    /// See [`RenameFuture::detach`] for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full (`io_uring` path only).
    #[allow(unused_mut)]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                // SAFETY: self is Pin<Box<...>> — heap-stable address.
                let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
                if let Some((index, executor)) = detach_info {
                    let erased: Pin<Box<dyn StoresOp>> = self;
                    executor.detach_slot(index, erased);
                }
                Ok(())
            } else {
                // On older kernels, no io_uring path — run the syscall synchronously.
                // The struct is Unpin on this path, so Pin<Box<Self>> auto-derefs.
                if !self.terminated {
                    let _ = self.inner.run();
                }
                Ok(())
            }
        }
    }
}

// SAFETY: Projects through `#[pin] f` which implements StoresOp.
#[cfg(kernel_5_11)]
unsafe impl StoresOp for SymlinkFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for SymlinkFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                self.project().f.poll(cx)
            } else {
                let this = self.project();
                let _ = cx;
                *this.terminated = true;
                Poll::Ready(this.inner.run())
            }
        }
    }
}

#[cfg(kernel_5_11)]
impl ChainableOps for SymlinkFuture {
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

impl FusedFuture for SymlinkFuture {
    fn is_terminated(&self) -> bool {
        #[cfg(kernel_5_11)]
        {
            self.f.is_terminated()
        }
        #[cfg(not(kernel_5_11))]
        {
            self.terminated
        }
    }
}

#[cfg(not(kernel_5_11))]
struct BlockingSymlink {
    target: CString,
    link_path: CString,
}

#[cfg(not(kernel_5_11))]
impl BlockingSymlink {
    fn new(original: &Path, link: &Path) -> Self {
        Self {
            target: CString::new(original.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
            link_path: CString::new(link.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
        }
    }

    fn run(&self) -> Result<()> {
        // SAFETY: CString pointers are valid null-terminated strings.
        let ret = unsafe {
            libc::symlinkat(
                self.target.as_ptr(),
                libc::AT_FDCWD,
                self.link_path.as_ptr(),
            )
        };
        crate::blocking_syscall(ret)
            .map(|_| ())
            .attach("failed to create symlink")
    }
}

/// Creates a new hard link on the filesystem.
///
/// The `link` path will refer to the same underlying file data as
/// `original`. Both paths will share the same inode; changes to one
/// are visible through the other.
///
/// This is the async equivalent of [`std::fs::hard_link`].
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn hard_link(original: impl AsRef<Path>, link: impl AsRef<Path>) -> HardLinkFuture {
    let executor = Executor::current().expect("`hard_link` called outside of an executor");
    HardLinkFuture::new(executor, original.as_ref(), link.as_ref())
}

/// Future returned by [`hard_link`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct HardLinkFuture {
    #[cfg(kernel_5_11)]
    #[pin]
    f: OpFuture<LinkAt>,
    #[cfg(not(kernel_5_11))]
    inner: BlockingLink,
    #[cfg(not(kernel_5_11))]
    terminated: bool,
}

impl HardLinkFuture {
    fn new(executor: Executor, original: &Path, link: &Path) -> Self {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                Self {
                    f: OpFuture::new(
                        executor,
                        LinkAt::new(original, link, LinkFlags::default()),
                    ),
                }
            } else {
                drop(executor);
                Self { inner: BlockingLink::new(original, link), terminated: false }
            }
        }
    }

    /// Detaches the operation, ensuring it executes without awaiting.
    ///
    /// See [`RenameFuture::detach`] for full semantics.
    ///
    /// # Errors
    ///
    /// Returns an error if the submission queue is full (`io_uring` path only).
    #[allow(unused_mut)]
    pub fn detach(mut self: Pin<Box<Self>>) -> Result<()> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                // SAFETY: self is Pin<Box<...>> — heap-stable address.
                let detach_info = unsafe { self.as_mut().project().f.prepare_detach()? };
                if let Some((index, executor)) = detach_info {
                    let erased: Pin<Box<dyn StoresOp>> = self;
                    executor.detach_slot(index, erased);
                }
                Ok(())
            } else {
                // On older kernels, no io_uring path — run the syscall synchronously.
                // The struct is Unpin on this path, so Pin<Box<Self>> auto-derefs.
                if !self.terminated {
                    let _ = self.inner.run();
                }
                Ok(())
            }
        }
    }
}

// SAFETY: Projects through `#[pin] f` which implements StoresOp.
#[cfg(kernel_5_11)]
unsafe impl StoresOp for HardLinkFuture {
    fn op_mut(self: Pin<&mut Self>) -> Pin<&mut dyn Op> {
        StoresOp::op_mut(self.project().f)
    }
}

impl Future for HardLinkFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        cfg_if::cfg_if! {
            if #[cfg(kernel_5_11)] {
                self.project().f.poll(cx)
            } else {
                let this = self.project();
                let _ = cx;
                *this.terminated = true;
                Poll::Ready(this.inner.run())
            }
        }
    }
}

#[cfg(kernel_5_11)]
impl ChainableOps for HardLinkFuture {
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

impl FusedFuture for HardLinkFuture {
    fn is_terminated(&self) -> bool {
        #[cfg(kernel_5_11)]
        {
            self.f.is_terminated()
        }
        #[cfg(not(kernel_5_11))]
        {
            self.terminated
        }
    }
}

#[cfg(not(kernel_5_11))]
struct BlockingLink {
    old_path: CString,
    new_path: CString,
}

#[cfg(not(kernel_5_11))]
impl BlockingLink {
    fn new(original: &Path, link: &Path) -> Self {
        Self {
            old_path: CString::new(original.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
            new_path: CString::new(link.as_os_str().as_bytes())
                .expect("path must not contain a null char"),
        }
    }

    fn run(&self) -> Result<()> {
        // SAFETY: CString pointers are valid null-terminated strings.
        let ret = unsafe {
            libc::linkat(
                libc::AT_FDCWD,
                self.old_path.as_ptr(),
                libc::AT_FDCWD,
                self.new_path.as_ptr(),
                0,
            )
        };
        crate::blocking_syscall(ret)
            .map(|_| ())
            .attach("failed to create hard link")
    }
}

/// Checks whether a path exists on the filesystem.
///
/// Returns `Ok(true)` if the path exists (file, directory, symlink, etc.)
/// and `Ok(false)` if it does not. Other I/O errors (e.g. permission
/// denied) are propagated as `Err`.
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn exists(path: impl AsRef<Path>) -> ExistsFuture {
    let executor = Executor::current().expect("`exists` called outside of an executor");
    ExistsFuture::new(executor, path.as_ref())
}

/// Future returned by [`exists`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct ExistsFuture {
    #[pin]
    f: OpFuture<Statx>,
}

impl ExistsFuture {
    fn new(executor: Executor, path: &Path) -> Self {
        use rivio_uring::fd::Fd;
        let fd = Fd::raw(libc::AT_FDCWD);
        Self {
            f: OpFuture::new(
                executor,
                Statx::new(
                    fd,
                    Some(path.as_os_str()),
                    StatxFlags::empty(),
                    StatxMask::TYPE,
                ),
            ),
        }
    }
}

impl Future for ExistsFuture {
    type Output = Result<bool>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        match self.project().f.poll(cx) {
            Poll::Ready(Ok(_)) => Poll::Ready(Ok(true)),
            Poll::Ready(Err(err)) => {
                if let Some(libc::ENOENT | libc::ENOTDIR) = err
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::raw_os_error)
                {
                    return Poll::Ready(Ok(false));
                }
                Poll::Ready(Err(err))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl ChainableOps for ExistsFuture {
    type Ok = bool;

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

impl FusedFuture for ExistsFuture {
    fn is_terminated(&self) -> bool {
        self.f.is_terminated()
    }
}

/// Resolves a path to its absolute, canonical form.
///
/// All intermediate symlinks are resolved and `.`/`..` components are normalized.
/// The final component must exist on the filesystem.
///
/// **Note:** This is a synchronous, blocking function. It performs one or more
/// `readlink` syscalls and cannot be offloaded to `io_uring` because the kernel
/// provides no async path for symlink resolution. For use in async contexts
/// where blocking is unacceptable, consider wrapping in a blocking task.
///
/// # Errors
///
/// Returns an error if any component of the path does not exist or is not
/// accessible, or if a symlink loop is detected.
///
/// # Examples
///
/// ```
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let canonical = rivio::fs::canonicalize(".")?;
///     assert!(canonical.is_absolute());
///     Ok(())
/// }
/// ```
pub fn canonicalize(path: impl AsRef<Path>) -> Result<PathBuf> {
    std::fs::canonicalize(path.as_ref())
        .map_err(|e| error_stack::Report::new(e).change_context(crate::Error::IO))
}

/// Recursively creates a directory and all of its missing parent directories.
///
/// If the directory already exists, this function succeeds silently.
///
/// This is the async equivalent of [`std::fs::create_dir_all`].
///
/// # Errors
///
/// Returns an error if any intermediate directory creation fails for a reason
/// other than the directory already existing.
///
/// # Panics
///
/// Panics if called outside of an executor.
pub async fn create_dir_all(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();

    // Find the deepest ancestor that already exists by walking up.
    // `components` will hold the suffix of path segments we need to create,
    // from outermost to innermost (we reverse before creating).
    let mut to_create = 0usize;
    {
        let mut current = path;
        loop {
            match try_mkdir(current).await {
                Ok(()) | Err(MkdirOutcome::AlreadyExists) => break,
                Err(MkdirOutcome::ParentMissing) => {
                    to_create += 1;
                    match current.parent() {
                        Some(p) if !p.as_os_str().is_empty() => current = p,
                        _ => break,
                    }
                }
                Err(MkdirOutcome::Other(err)) => return Err(err),
            }
        }
    }

    // Create missing directories from shallowest to deepest.
    // `path.ancestors().nth(n)` walks up n levels without allocating.
    for i in (0..to_create).rev() {
        let target = path.ancestors().nth(i).expect("ancestor count mismatch");
        match try_mkdir(target).await {
            Ok(()) | Err(MkdirOutcome::AlreadyExists) => {}
            Err(MkdirOutcome::Other(err)) => return Err(err),
            Err(MkdirOutcome::ParentMissing) => {
                // Race: parent disappeared between our check and create.
                // Propagate as an error.
                return Err(std::io::Error::from_raw_os_error(libc::ENOENT))
                    .change_context(Error::IO);
            }
        }
    }

    Ok(())
}

enum MkdirOutcome {
    AlreadyExists,
    ParentMissing,
    Other(error_stack::Report<Error>),
}

async fn try_mkdir(path: &Path) -> std::result::Result<(), MkdirOutcome> {
    match create_dir(path).await {
        Ok(()) => Ok(()),
        Err(err) => match err
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::raw_os_error)
        {
            Some(libc::EEXIST) => Err(MkdirOutcome::AlreadyExists),
            Some(libc::ENOENT) => Err(MkdirOutcome::ParentMissing),
            // Like std::fs::create_dir_all: if mkdir fails for any other
            // reason but the path is already a directory, treat as success.
            _ if path.is_dir() => Err(MkdirOutcome::AlreadyExists),
            _ => Err(MkdirOutcome::Other(err)),
        },
    }
}

#[cfg(test)]
mod tests {
    use crate::utils::tests::make_executor;

    use super::*;

    #[test_log::test]
    fn test_rename_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = rename("/tmp/a", "/tmp/b");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_remove_file_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = remove_file("/tmp/a");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_remove_dir_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = remove_dir("/tmp/a");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_create_dir_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = create_dir("/tmp/a");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_symlink_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = symlink("/tmp/target", "/tmp/link");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_hard_link_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = hard_link("/tmp/a", "/tmp/b");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_exists_creates_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let _fut = exists("/tmp/a");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_canonicalize_resolves_existing_path() {
        let dir = tempfile::tempdir().unwrap();
        let result = canonicalize(dir.path()).unwrap();
        assert!(result.is_absolute());
    }

    #[test_log::test]
    fn test_canonicalize_error_on_nonexistent() {
        let result = canonicalize("/nonexistent/path/that/does/not/exist");
        assert!(result.is_err());
    }

    #[cfg(kernel_5_11)]
    mod since_kernel_5_11 {
        use rivio_uring::probe::UringOperation;

        use crate::utils::tests::{cqe_with_result, make_executor};

        use super::super::*;

        #[test_log::test]
        fn test_rename_submits_correct_opcode() {
            let executor = make_executor();
            executor.expect_op(UringOperation::RenameAt, rivio_uring::Cqe::ZEROED);
            executor
                .block_on(async {
                    rename("/tmp/a", "/tmp/b").await.unwrap();
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_remove_file_submits_correct_opcode() {
            let executor = make_executor();
            executor.expect_op(UringOperation::UnlinkAt, rivio_uring::Cqe::ZEROED);
            executor
                .block_on(async {
                    remove_file("/tmp/a").await.unwrap();
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_create_dir_submits_correct_opcode() {
            let executor = make_executor();
            executor.expect_op(UringOperation::MkdirAt, rivio_uring::Cqe::ZEROED);
            executor
                .block_on(async {
                    create_dir("/tmp/a").await.unwrap();
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_symlink_submits_correct_opcode() {
            let executor = make_executor();
            executor.expect_op(UringOperation::SymlinkAt, rivio_uring::Cqe::ZEROED);
            executor
                .block_on(async {
                    symlink("/tmp/target", "/tmp/link").await.unwrap();
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_hard_link_submits_correct_opcode() {
            let executor = make_executor();
            executor.expect_op(UringOperation::LinkAt, rivio_uring::Cqe::ZEROED);
            executor
                .block_on(async {
                    hard_link("/tmp/a", "/tmp/b").await.unwrap();
                })
                .unwrap();
        }

        #[test_log::test]
        fn test_create_dir_all_succeeds_when_dir_already_exists() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_owned();

            let executor = make_executor();
            // mkdirat returns -EINVAL for the existing directory.
            executor.expect_op(UringOperation::MkdirAt, cqe_with_result(-libc::EINVAL));
            executor
                .block_on(async {
                    create_dir_all(&path).await.unwrap();
                })
                .unwrap();
        }
    }
}
