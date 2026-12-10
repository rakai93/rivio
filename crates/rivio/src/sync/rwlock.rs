//! Async reader-writer lock for protecting shared state across `.await` points.
//!
//! An [`RwLock`] allows multiple concurrent readers or a single exclusive writer.
//! Unlike `std::sync::RwLock`, this lock is designed for async code — holding it
//! across `.await` points is safe and expected.
//!
//! # Scheduling Policy
//!
//! This implementation uses **write-preferring** scheduling: when a writer is waiting,
//! new readers queue behind it. This prevents writer starvation in read-heavy workloads.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::sync::RwLock;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let lock = RwLock::new(vec![1, 2, 3]);
//!
//!     // Multiple concurrent readers are allowed.
//!     let r1 = lock.read().await;
//!     let r2 = lock.read().await;
//!     assert_eq!(&*r1, &[1, 2, 3]);
//!     assert_eq!(&*r2, &[1, 2, 3]);
//!     drop((r1, r2));
//!
//!     // Writers get exclusive access.
//!     let mut w = lock.write().await;
//!     w.push(4);
//!     assert_eq!(&*w, &[1, 2, 3, 4]);
//! })?;
//! # Ok(())
//! # }
//! ```

use std::cell::Cell;
use std::cell::UnsafeCell;
use std::future::Future;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_util::future::FusedFuture;
use pin_project::{pin_project, pinned_drop};
use static_assertions::assert_not_impl_any;

use crate::sync::waiter::{WaiterList, WaiterNode, WaiterPoll};

/// An async reader-writer lock for protecting shared state.
///
/// Allows multiple concurrent readers (`read`) or a single exclusive writer (`write`).
/// This type is `!Send` and `!Sync` — it uses no atomics and is designed for
/// single-threaded async code.
///
/// Uses write-preferring scheduling: when a writer is waiting, new `try_read` calls
/// return `None` and new `read()` futures queue behind the writer.
pub struct RwLock<T> {
    readers: Cell<usize>,
    writer: Cell<bool>,
    write_waiters: Cell<usize>,
    data: UnsafeCell<T>,
    read_waiters: WaiterList,
    writer_waiters: WaiterList,
    _marker: PhantomData<*const ()>,
}

assert_not_impl_any!(RwLock<()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for RwLock<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("RwLock");
        if self.writer.get() {
            d.field("data", &"<write-locked>");
        } else if self.readers.get() > 0 {
            d.field("data", &"<read-locked>");
        } else {
            // SAFETY: no active readers or writers, so no outstanding references.
            d.field("data", unsafe { &*self.data.get() });
        }
        d.field("readers", &self.readers.get());
        d.finish_non_exhaustive()
    }
}

impl<T> RwLock<T> {
    /// Creates a new reader-writer lock wrapping the given value.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::RwLock;
    ///
    /// let lock = RwLock::new(42);
    /// ```
    pub fn new(value: T) -> Self {
        Self {
            readers: Cell::new(0),
            writer: Cell::new(false),
            write_waiters: Cell::new(0),
            data: UnsafeCell::new(value),
            read_waiters: WaiterList::new(),
            writer_waiters: WaiterList::new(),
            _marker: PhantomData,
        }
    }

    /// Attempts to acquire a shared read lock without waiting.
    ///
    /// Returns `None` if a writer is active or a writer is waiting (write-preferring policy).
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::RwLock;
    ///
    /// let lock = RwLock::new(42);
    /// let guard = lock.try_read().unwrap();
    /// assert_eq!(*guard, 42);
    /// // Multiple readers are allowed concurrently.
    /// let guard2 = lock.try_read().unwrap();
    /// ```
    #[inline]
    pub fn try_read(&self) -> Option<RwLockReadGuard<'_, T>> {
        if self.writer.get() || self.write_waiters.get() > 0 {
            None
        } else {
            self.readers.set(self.readers.get() + 1);
            Some(RwLockReadGuard { lock: self })
        }
    }

    /// Attempts to acquire an exclusive write lock without waiting.
    ///
    /// Returns `None` if any readers or another writer are active.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::RwLock;
    ///
    /// let lock = RwLock::new(42);
    /// let mut guard = lock.try_write().unwrap();
    /// *guard = 99;
    /// ```
    #[inline]
    pub fn try_write(&self) -> Option<RwLockWriteGuard<'_, T>> {
        if self.writer.get() || self.readers.get() > 0 {
            None
        } else {
            self.writer.set(true);
            Some(RwLockWriteGuard { lock: self })
        }
    }

    /// Acquires a shared read lock, waiting if a writer is active or waiting.
    ///
    /// The returned future completes when the read lock has been acquired.
    /// Multiple readers may hold the lock concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::sync::RwLock;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let lock = RwLock::new(42);
    ///     let guard = lock.read().await;
    ///     assert_eq!(*guard, 42);
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn read(&self) -> ReadAcquire<'_, T> {
        ReadAcquire {
            lock: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires an exclusive write lock, waiting if readers or another writer are active.
    ///
    /// The returned future completes when the write lock has been acquired.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::sync::RwLock;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let lock = RwLock::new(42);
    ///     let mut guard = lock.write().await;
    ///     *guard = 99;
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn write(&self) -> WriteAcquire<'_, T> {
        self.write_waiters.set(self.write_waiters.get() + 1);
        WriteAcquire {
            lock: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires a shared read lock with owned access.
    ///
    /// The returned [`OwnedRwLockReadGuard`] is `'static` and holds an `Rc` to the lock,
    /// allowing it to be moved across `.await` points without lifetime constraints.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::RwLock;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let lock = Rc::new(RwLock::new(42));
    ///     let guard = lock.clone().read_owned().await;
    ///     assert_eq!(*guard, 42);
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn read_owned(self: Rc<Self>) -> ReadAcquireOwned<T> {
        ReadAcquireOwned {
            lock: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Acquires an exclusive write lock with owned access.
    ///
    /// The returned [`OwnedRwLockWriteGuard`] is `'static` and holds an `Rc` to the lock.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::prelude::*;
    /// use rivio::sync::RwLock;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let lock = Rc::new(RwLock::new(42));
    ///     let mut guard = lock.clone().write_owned().await;
    ///     *guard = 99;
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn write_owned(self: Rc<Self>) -> WriteAcquireOwned<T> {
        self.write_waiters.set(self.write_waiters.get() + 1);
        WriteAcquireOwned {
            lock: self,
            node: WaiterNode::new(),
            terminated: false,
        }
    }

    /// Attempts to acquire an owned shared read lock without waiting.
    ///
    /// The returned [`OwnedRwLockReadGuard`] is `'static` and holds an `Rc` to the lock.
    /// Returns `None` if a writer is active or waiting.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::sync::RwLock;
    ///
    /// let lock = Rc::new(RwLock::new(42));
    /// let guard = lock.clone().try_read_owned().unwrap();
    /// assert_eq!(*guard, 42);
    /// ```
    #[inline]
    pub fn try_read_owned(self: Rc<Self>) -> Option<OwnedRwLockReadGuard<T>> {
        if self.writer.get() || self.write_waiters.get() > 0 {
            None
        } else {
            self.readers.set(self.readers.get() + 1);
            Some(OwnedRwLockReadGuard { lock: self })
        }
    }

    /// Attempts to acquire an owned exclusive write lock without waiting.
    ///
    /// The returned [`OwnedRwLockWriteGuard`] is `'static` and holds an `Rc` to the lock.
    /// Returns `None` if any readers or another writer are active.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::rc::Rc;
    ///
    /// use rivio::sync::RwLock;
    ///
    /// let lock = Rc::new(RwLock::new(42));
    /// let mut guard = lock.clone().try_write_owned().unwrap();
    /// *guard = 99;
    /// ```
    #[inline]
    pub fn try_write_owned(self: Rc<Self>) -> Option<OwnedRwLockWriteGuard<T>> {
        if self.writer.get() || self.readers.get() > 0 {
            None
        } else {
            self.writer.set(true);
            Some(OwnedRwLockWriteGuard { lock: self })
        }
    }

    /// Consumes the lock and returns the inner value.
    ///
    /// This method does not require locking since consuming guarantees unique access.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::RwLock;
    ///
    /// let lock = RwLock::new(vec![1, 2, 3]);
    /// assert_eq!(lock.into_inner(), vec![1, 2, 3]);
    /// ```
    pub fn into_inner(self) -> T {
        self.data.into_inner()
    }

    /// Returns a mutable reference to the inner value.
    ///
    /// This method does not require locking since `&mut self` guarantees unique access.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::sync::RwLock;
    ///
    /// let mut lock = RwLock::new(42);
    /// *lock.get_mut() = 99;
    /// ```
    pub fn get_mut(&mut self) -> &mut T {
        self.data.get_mut()
    }

    /// Releases a read lock and wakes a waiting writer if no readers remain.
    ///
    /// When a writer is woken, the writer flag is pre-set to `true` so the writer
    /// "owns" the lock immediately (same pattern as Mutex's unlock).
    fn release_read(&self) {
        let count = self.readers.get() - 1;
        self.readers.set(count);
        if count == 0 && self.writer_waiters.wake_one() {
            self.writer.set(true);
        }
    }

    /// Releases a write lock and wakes waiting readers or the next writer.
    ///
    /// When waking readers, the reader count is pre-incremented for each woken reader.
    /// When waking a writer, the writer flag stays `true` (ownership transfers).
    fn release_write(&self) {
        // Write-preferring: if writers are waiting, transfer lock to next writer.
        // Otherwise, wake all waiting readers.
        if self.write_waiters.get() > 0 {
            // writer flag stays true — ownership transfers directly to the woken writer.
            if !self.writer_waiters.wake_one() {
                self.writer.set(false);
            }
        } else {
            self.writer.set(false);
            // Wake readers one at a time, pre-incrementing reader count for each.
            while self.read_waiters.wake_one() {
                self.readers.set(self.readers.get() + 1);
            }
        }
    }
}

/// RAII guard that releases the read lock when dropped.
///
/// Created by [`RwLock::read`] or [`RwLock::try_read`].
/// Provides shared (`Deref`) access to the protected data.
pub struct RwLockReadGuard<'a, T> {
    lock: &'a RwLock<T>,
}

assert_not_impl_any!(RwLockReadGuard<'_, ()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for RwLockReadGuard<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl<T> Deref for RwLockReadGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: Read guard guarantees no active writer; shared access is safe.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> Drop for RwLockReadGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.release_read();
    }
}

/// RAII guard that releases the write lock when dropped.
///
/// Created by [`RwLock::write`] or [`RwLock::try_write`].
/// Provides exclusive (`Deref` + `DerefMut`) access to the protected data.
pub struct RwLockWriteGuard<'a, T> {
    lock: &'a RwLock<T>,
}

assert_not_impl_any!(RwLockWriteGuard<'_, ()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for RwLockWriteGuard<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl<T> Deref for RwLockWriteGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: Write guard guarantees exclusive access.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> DerefMut for RwLockWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Write guard guarantees exclusive access.
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T> Drop for RwLockWriteGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.release_write();
    }
}

/// Owned RAII guard that releases the read lock when dropped.
///
/// Created by [`RwLock::read_owned`] or [`RwLock::try_read_owned`].
/// This guard is `'static` because it holds an [`Rc`] to the lock.
pub struct OwnedRwLockReadGuard<T> {
    lock: Rc<RwLock<T>>,
}

assert_not_impl_any!(OwnedRwLockReadGuard<()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for OwnedRwLockReadGuard<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl<T> Deref for OwnedRwLockReadGuard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: Read guard guarantees no active writer; shared access is safe.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> Drop for OwnedRwLockReadGuard<T> {
    fn drop(&mut self) {
        self.lock.release_read();
    }
}

/// Owned RAII guard that releases the write lock when dropped.
///
/// Created by [`RwLock::write_owned`] or [`RwLock::try_write_owned`].
/// This guard is `'static` because it holds an [`Rc`] to the lock.
pub struct OwnedRwLockWriteGuard<T> {
    lock: Rc<RwLock<T>>,
}

assert_not_impl_any!(OwnedRwLockWriteGuard<()>: Send, Sync);

impl<T: std::fmt::Debug> std::fmt::Debug for OwnedRwLockWriteGuard<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&**self, f)
    }
}

impl<T> Deref for OwnedRwLockWriteGuard<T> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: Write guard guarantees exclusive access.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> DerefMut for OwnedRwLockWriteGuard<T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: Write guard guarantees exclusive access.
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T> Drop for OwnedRwLockWriteGuard<T> {
    fn drop(&mut self) {
        self.lock.release_write();
    }
}

/// Future returned by [`RwLock::read`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct ReadAcquire<'a, T> {
    lock: &'a RwLock<T>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(ReadAcquire<'_, ()>: Send, Sync);

impl<'a, T> Future for ReadAcquire<'a, T> {
    type Output = RwLockReadGuard<'a, T>;

    #[allow(clippy::inline_always)] // uncontended fast path: two Cell checks
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !this.lock.writer.get() && this.lock.write_waiters.get() == 0 {
            this.lock.readers.set(this.lock.readers.get() + 1);
            *this.terminated = true;
            return Poll::Ready(RwLockReadGuard { lock: this.lock });
        }
        poll_read(this.lock, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for ReadAcquire<'_, T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl<T> PinnedDrop for ReadAcquire<'_, T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.lock.read_waiters.cancel(&this.node) {
            // Was notified but never polled to completion — release the read lock.
            this.lock.release_read();
        }
    }
}

/// Future returned by [`RwLock::write`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct WriteAcquire<'a, T> {
    lock: &'a RwLock<T>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(WriteAcquire<'_, ()>: Send, Sync);

impl<'a, T> Future for WriteAcquire<'a, T> {
    type Output = RwLockWriteGuard<'a, T>;

    #[allow(clippy::inline_always)] // uncontended fast path: two Cell checks
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !this.lock.writer.get() && this.lock.readers.get() == 0 {
            this.lock.writer.set(true);
            *this.terminated = true;
            this.lock
                .write_waiters
                .set(this.lock.write_waiters.get() - 1);
            return Poll::Ready(RwLockWriteGuard { lock: this.lock });
        }
        poll_write(this.lock, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for WriteAcquire<'_, T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl<T> PinnedDrop for WriteAcquire<'_, T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated {
            // Decrement write_waiters since this future is being dropped without completing.
            this.lock
                .write_waiters
                .set(this.lock.write_waiters.get() - 1);
        }
        if !*this.terminated && this.lock.writer_waiters.cancel(&this.node) {
            // Was notified but never polled to completion — writer flag was pre-set to true.
            // Release the write lock to wake the next waiter.
            this.lock.release_write();
        }
    }
}

/// Future returned by [`RwLock::read_owned`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct ReadAcquireOwned<T> {
    lock: Rc<RwLock<T>>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(ReadAcquireOwned<()>: Send, Sync);

impl<T> Future for ReadAcquireOwned<T> {
    type Output = OwnedRwLockReadGuard<T>;

    #[allow(clippy::inline_always)] // uncontended fast path: two Cell checks
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !this.lock.writer.get() && this.lock.write_waiters.get() == 0 {
            this.lock.readers.set(this.lock.readers.get() + 1);
            *this.terminated = true;
            return Poll::Ready(OwnedRwLockReadGuard {
                lock: this.lock.clone(),
            });
        }
        poll_read_owned(this.lock, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for ReadAcquireOwned<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl<T> PinnedDrop for ReadAcquireOwned<T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated && this.lock.read_waiters.cancel(&this.node) {
            this.lock.release_read();
        }
    }
}

/// Future returned by [`RwLock::write_owned`].
#[must_use = "futures do nothing unless polled"]
#[pin_project(PinnedDrop)]
pub struct WriteAcquireOwned<T> {
    lock: Rc<RwLock<T>>,
    #[pin]
    node: WaiterNode,
    terminated: bool,
}

assert_not_impl_any!(WriteAcquireOwned<()>: Send, Sync);

impl<T> Future for WriteAcquireOwned<T> {
    type Output = OwnedRwLockWriteGuard<T>;

    #[allow(clippy::inline_always)] // uncontended fast path: two Cell checks
    #[inline(always)]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        if !this.node.is_linked() && !this.lock.writer.get() && this.lock.readers.get() == 0 {
            this.lock.writer.set(true);
            *this.terminated = true;
            this.lock
                .write_waiters
                .set(this.lock.write_waiters.get() - 1);
            return Poll::Ready(OwnedRwLockWriteGuard {
                lock: this.lock.clone(),
            });
        }
        poll_write_owned(this.lock, &this.node, this.terminated, cx)
    }
}

impl<T> FusedFuture for WriteAcquireOwned<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

#[pinned_drop]
impl<T> PinnedDrop for WriteAcquireOwned<T> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if !*this.terminated {
            this.lock
                .write_waiters
                .set(this.lock.write_waiters.get() - 1);
        }
        if !*this.terminated && this.lock.writer_waiters.cancel(&this.node) {
            // Was notified but never polled to completion — writer flag was pre-set to true.
            this.lock.release_write();
        }
    }
}

#[inline(never)]
fn poll_read<'a, T>(
    lock: &'a RwLock<T>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<RwLockReadGuard<'a, T>> {
    match lock.read_waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            // Reader count was pre-incremented at wake time.
            *terminated = true;
            Poll::Ready(RwLockReadGuard { lock })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            lock.read_waiters.register(node, cx);
            Poll::Pending
        }
    }
}

#[inline(never)]
fn poll_write<'a, T>(
    lock: &'a RwLock<T>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<RwLockWriteGuard<'a, T>> {
    match lock.writer_waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            // Writer flag was pre-set to true at wake time.
            *terminated = true;
            lock.write_waiters.set(lock.write_waiters.get() - 1);
            Poll::Ready(RwLockWriteGuard { lock })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            lock.writer_waiters.register(node, cx);
            Poll::Pending
        }
    }
}

#[inline(never)]
fn poll_read_owned<T>(
    lock: &Rc<RwLock<T>>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<OwnedRwLockReadGuard<T>> {
    match lock.read_waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            // Reader count was pre-incremented at wake time.
            *terminated = true;
            Poll::Ready(OwnedRwLockReadGuard { lock: lock.clone() })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            lock.read_waiters.register(node, cx);
            Poll::Pending
        }
    }
}

#[inline(never)]
fn poll_write_owned<T>(
    lock: &Rc<RwLock<T>>,
    node: &WaiterNode,
    terminated: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<OwnedRwLockWriteGuard<T>> {
    match lock.writer_waiters.poll_node(node, cx) {
        WaiterPoll::Notified => {
            // Writer flag was pre-set to true at wake time.
            *terminated = true;
            lock.write_waiters.set(lock.write_waiters.get() - 1);
            Poll::Ready(OwnedRwLockWriteGuard { lock: lock.clone() })
        }
        WaiterPoll::Pending => Poll::Pending,
        WaiterPoll::Unregistered => {
            lock.writer_waiters.register(node, cx);
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;

    struct TestWaker {
        woken: AtomicBool,
    }

    impl TestWaker {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                woken: AtomicBool::new(false),
            })
        }

        fn waker(self: &Arc<Self>) -> Waker {
            Waker::from(self.clone())
        }

        fn was_woken(&self) -> bool {
            self.woken.swap(false, Ordering::Relaxed)
        }
    }

    impl Wake for TestWaker {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }
    }

    fn poll_once<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
        let mut cx = Context::from_waker(waker);
        fut.poll(&mut cx)
    }

    #[test_log::test]
    fn test_new() {
        let lock = RwLock::new(42);
        assert!(lock.try_read().is_some());
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_try_read_uncontended() {
        let lock = RwLock::new(42);
        let guard = lock.try_read().expect("should succeed");
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_try_write_uncontended() {
        let lock = RwLock::new(42);
        let mut guard = lock.try_write().expect("should succeed");
        *guard = 99;
        drop(guard);
        let r = lock.try_read().expect("should succeed");
        assert_eq!(*r, 99);
    }

    #[test_log::test]
    fn test_concurrent_readers() {
        let lock = RwLock::new(42);
        let r1 = lock.try_read().expect("first reader");
        let r2 = lock.try_read().expect("second reader");
        let r3 = lock.try_read().expect("third reader");
        assert_eq!(*r1, 42);
        assert_eq!(*r2, 42);
        assert_eq!(*r3, 42);
    }

    #[test_log::test]
    fn test_write_excludes_readers() {
        let lock = RwLock::new(42);
        let _w = lock.try_write().expect("should succeed");
        assert!(lock.try_read().is_none());
    }

    #[test_log::test]
    fn test_write_excludes_writers() {
        let lock = RwLock::new(42);
        let _w = lock.try_write().expect("should succeed");
        assert!(lock.try_write().is_none());
    }

    #[test_log::test]
    fn test_readers_exclude_writer() {
        let lock = RwLock::new(42);
        let _r = lock.try_read().expect("should succeed");
        assert!(lock.try_write().is_none());
    }

    #[test_log::test]
    fn test_read_guard_releases_on_drop() {
        let lock = RwLock::new(42);
        {
            let _r1 = lock.try_read().expect("should succeed");
            let _r2 = lock.try_read().expect("should succeed");
        }
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_write_guard_releases_on_drop() {
        let lock = RwLock::new(42);
        {
            let _w = lock.try_write().expect("should succeed");
        }
        assert!(lock.try_read().is_some());
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_into_inner() {
        let lock = RwLock::new(vec![1, 2, 3]);
        assert_eq!(lock.into_inner(), vec![1, 2, 3]);
    }

    #[test_log::test]
    fn test_get_mut() {
        let mut lock = RwLock::new(42);
        *lock.get_mut() = 99;
        let r = lock.try_read().unwrap();
        assert_eq!(*r, 99);
    }

    #[test_log::test]
    fn test_debug_unlocked() {
        let lock = RwLock::new(42);
        let s = format!("{lock:?}");
        assert!(s.contains("42"));
    }

    #[test_log::test]
    fn test_debug_read_locked() {
        let lock = RwLock::new(42);
        let _r = lock.try_read().unwrap();
        let s = format!("{lock:?}");
        assert!(s.contains("read-locked"));
    }

    #[test_log::test]
    fn test_debug_write_locked() {
        let lock = RwLock::new(42);
        let _w = lock.try_write().unwrap();
        let s = format!("{lock:?}");
        assert!(s.contains("write-locked"));
    }

    #[test_log::test]
    fn test_read_immediate() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(lock.read());
        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_write_immediate() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(lock.write());
        let mut guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        *guard = 99;
    }

    #[test_log::test]
    fn test_read_waits_for_writer() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let write_guard = lock.try_write().expect("should succeed");

        let mut fut = pin!(lock.read());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(write_guard);
        assert!(waker.was_woken());

        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_write_waits_for_reader() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let read_guard = lock.try_read().expect("should succeed");

        let mut fut = pin!(lock.write());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(read_guard);
        assert!(waker.was_woken());

        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready, got Pending"),
        };
        assert_eq!(*guard, 42);
    }

    #[test_log::test]
    fn test_write_waits_for_writer() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let write_guard = lock.try_write().expect("should succeed");

        let mut fut = pin!(lock.write());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(write_guard);
        assert!(waker.was_woken());

        match poll_once(fut.as_mut(), &w) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready, got Pending"),
        }
    }

    #[test_log::test]
    fn test_writer_wakes_readers() {
        let lock = RwLock::new(42);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let write_guard = lock.try_write().expect("should succeed");

        let mut fut1 = pin!(lock.read());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        let mut fut2 = pin!(lock.read());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        drop(write_guard);
        // Both readers should be woken.
        assert!(waker1.was_woken());
        assert!(waker2.was_woken());

        let r1 = match poll_once(fut1.as_mut(), &w1) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        let r2 = match poll_once(fut2.as_mut(), &w2) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert_eq!(*r1, 42);
        assert_eq!(*r2, 42);
    }

    #[test_log::test]
    fn test_writer_wakes_next_writer() {
        let lock = RwLock::new(42);
        let waker1 = TestWaker::new();
        let w1 = waker1.waker();
        let waker2 = TestWaker::new();
        let w2 = waker2.waker();

        let write_guard = lock.try_write().expect("should succeed");

        let mut fut1 = pin!(lock.write());
        assert!(poll_once(fut1.as_mut(), &w1).is_pending());

        let mut fut2 = pin!(lock.write());
        assert!(poll_once(fut2.as_mut(), &w2).is_pending());

        drop(write_guard);
        // Only first writer should be woken (FIFO).
        assert!(waker1.was_woken());
        assert!(!waker2.was_woken());

        let guard1 = match poll_once(fut1.as_mut(), &w1) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        drop(guard1);

        assert!(waker2.was_woken());
        match poll_once(fut2.as_mut(), &w2) {
            Poll::Ready(_) => {}
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test_log::test]
    fn test_write_preferring_policy() {
        let lock = RwLock::new(42);
        let waker_r = TestWaker::new();
        let wr = waker_r.waker();
        let waker_w = TestWaker::new();
        let ww = waker_w.waker();

        let read_guard = lock.try_read().expect("should succeed");

        // Writer queues up — this increments write_waiters.
        let mut wfut = pin!(lock.write());
        assert!(poll_once(wfut.as_mut(), &ww).is_pending());

        // New reader should be blocked due to write-preferring policy.
        assert!(lock.try_read().is_none());

        let mut rfut = pin!(lock.read());
        assert!(poll_once(rfut.as_mut(), &wr).is_pending());

        // Release the original reader — writer should be woken first.
        drop(read_guard);
        assert!(waker_w.was_woken());
        assert!(!waker_r.was_woken());

        let wguard = match poll_once(wfut.as_mut(), &ww) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        drop(wguard);

        // Now the waiting reader should be woken.
        assert!(waker_r.was_woken());
        let rguard = match poll_once(rfut.as_mut(), &wr) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert_eq!(*rguard, 42);
    }

    #[test_log::test]
    fn test_read_cancellation() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let write_guard = lock.try_write().expect("should succeed");

        {
            let mut fut = pin!(lock.read());
            assert!(poll_once(fut.as_mut(), &w).is_pending());
            // Drop the future — cancels it.
        }

        drop(write_guard);
        // Should be able to acquire the lock normally.
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_write_cancellation() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let read_guard = lock.try_read().expect("should succeed");

        {
            let mut fut = pin!(lock.write());
            assert!(poll_once(fut.as_mut(), &w).is_pending());
            // Drop the future — cancels it.
        }

        // write_waiters should be decremented, so try_read works.
        let r2 = lock.try_read().expect("should succeed after write cancel");
        assert_eq!(*r2, 42);

        drop(read_guard);
        drop(r2);
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_read_cancel_after_notified_releases() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let write_guard = lock.try_write().expect("should succeed");

        {
            let mut fut = pin!(lock.read());
            assert!(poll_once(fut.as_mut(), &w).is_pending());

            drop(write_guard);
            assert!(waker.was_woken());
            // Drop without polling to completion — notified but not consumed.
        }

        // The lock should be released properly.
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_write_cancel_after_notified_releases() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let read_guard = lock.try_read().expect("should succeed");

        {
            let mut fut = pin!(lock.write());
            assert!(poll_once(fut.as_mut(), &w).is_pending());

            drop(read_guard);
            assert!(waker.was_woken());
            // Drop without polling to completion.
        }

        // The lock should be released properly.
        assert!(lock.try_read().is_some());
        assert!(lock.try_write().is_some());
    }

    #[test_log::test]
    fn test_fused_read() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(lock.read());
        assert!(!fut.is_terminated());
        let _guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert!(fut.is_terminated());
    }

    #[test_log::test]
    fn test_fused_write() {
        let lock = RwLock::new(42);
        let waker = TestWaker::new();
        let w = waker.waker();

        let mut fut = pin!(lock.write());
        assert!(!fut.is_terminated());
        let _guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert!(fut.is_terminated());
    }

    #[test_log::test]
    fn test_try_read_owned() {
        let lock = Rc::new(RwLock::new(42));
        let guard = lock.clone().try_read_owned().expect("should succeed");
        assert_eq!(*guard, 42);
        // Second reader also allowed.
        let guard2 = lock.clone().try_read_owned().expect("should succeed");
        assert_eq!(*guard2, 42);
        drop(guard);
        drop(guard2);
        assert!(lock.clone().try_write_owned().is_some());
    }

    #[test_log::test]
    fn test_try_write_owned() {
        let lock = Rc::new(RwLock::new(42));
        let mut guard = lock.clone().try_write_owned().expect("should succeed");
        *guard = 99;
        assert!(lock.clone().try_read_owned().is_none());
        drop(guard);
        let r = lock.clone().try_read_owned().expect("should succeed");
        assert_eq!(*r, 99);
    }

    #[test_log::test]
    fn test_read_owned_future() {
        let lock = Rc::new(RwLock::new(42));
        let waker = TestWaker::new();
        let w = waker.waker();

        let write_guard = lock.clone().try_write_owned().expect("should succeed");

        let mut fut = pin!(lock.clone().read_owned());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(write_guard);
        assert!(waker.was_woken());

        let guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert_eq!(*guard, 42);
        // Verify it's 'static by boxing.
        let _boxed: Box<OwnedRwLockReadGuard<i32>> = Box::new(guard);
    }

    #[test_log::test]
    fn test_write_owned_future() {
        let lock = Rc::new(RwLock::new(42));
        let waker = TestWaker::new();
        let w = waker.waker();

        let read_guard = lock.clone().try_read_owned().expect("should succeed");

        let mut fut = pin!(lock.clone().write_owned());
        assert!(poll_once(fut.as_mut(), &w).is_pending());

        drop(read_guard);
        assert!(waker.was_woken());

        let mut guard = match poll_once(fut.as_mut(), &w) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        *guard = 99;
        let _boxed: Box<OwnedRwLockWriteGuard<i32>> = Box::new(guard);
    }

    #[test_log::test]
    fn test_multiple_readers_then_writer_then_readers() {
        let lock = RwLock::new(0u32);
        let waker_w = TestWaker::new();
        let ww = waker_w.waker();
        let waker_r = TestWaker::new();
        let wr = waker_r.waker();

        // Start with two readers.
        let r1 = lock.try_read().expect("first reader");
        let r2 = lock.try_read().expect("second reader");

        // Writer waits.
        let mut wfut = pin!(lock.write());
        assert!(poll_once(wfut.as_mut(), &ww).is_pending());

        // Reader waits behind writer (write-preferring).
        let mut rfut = pin!(lock.read());
        assert!(poll_once(rfut.as_mut(), &wr).is_pending());

        // Release first reader — writer still waiting.
        drop(r1);
        assert!(!waker_w.was_woken());

        // Release second reader — writer should be woken.
        drop(r2);
        assert!(waker_w.was_woken());

        let mut wguard = match poll_once(wfut.as_mut(), &ww) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        *wguard = 99;
        drop(wguard);

        // Reader should now be woken.
        assert!(waker_r.was_woken());
        let rguard = match poll_once(rfut.as_mut(), &wr) {
            Poll::Ready(g) => g,
            Poll::Pending => panic!("expected Ready"),
        };
        assert_eq!(*rguard, 99);
    }
}
