//! A single-producer, multi-consumer watch channel.
//!
//! A watch channel retains only the **latest** value. Receivers are notified
//! when the value changes and always observe the most recent state — there is
//! no queuing or backlog. Receivers that fall behind simply skip to the current
//! value.
//!
//! This makes watch channels ideal for:
//! - Sharing the latest configuration with all tasks
//! - Health/status propagation ("connected" / "disconnected")
//! - Graceful shutdown signaling
//! - Progress reporting (readers see current progress, not every intermediate update)
//!
//! # Holding `Ref` across `.await` points
//!
//! [`Sender::borrow`], [`Receiver::borrow`], and [`Receiver::borrow_and_update`]
//! return a [`Ref`] that holds an immutable borrow on the internal value. If a
//! `Ref` is held across an `.await` point and another task attempts to send a
//! new value, the send will **panic** (because it requires a mutable borrow).
//!
//! Use [`Receiver::get`] or [`Receiver::get_and_update`] when you need the value
//! across `.await` boundaries — these clone the value and release the borrow
//! immediately.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::channel::watch;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let (tx, mut rx) = watch::channel("hello");
//!     assert_eq!(*rx.borrow(), "hello");
//!
//!     tx.send("world").unwrap();
//!     rx.changed().await.unwrap();
//!     assert_eq!(*rx.borrow_and_update(), "world");
//!     Ok(())
//! }
//! ```

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use smallvec::SmallVec;

use super::{RecvError, SendError};

/// Creates a watch channel with an initial value.
///
/// Returns a [`Sender`] / [`Receiver`] pair. The receiver immediately sees
/// the initial value via [`Receiver::borrow`] or [`Receiver::get`], while
/// [`Receiver::changed`] will wait for the first update sent after creation.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::channel::watch;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let (tx, mut rx) = watch::channel(0u32);
///     assert_eq!(*rx.borrow(), 0);
///     tx.send(42).unwrap();
///     rx.changed().await.unwrap();
///     assert_eq!(*rx.borrow_and_update(), 42);
///     Ok(())
/// }
/// ```
pub fn channel<T>(initial: T) -> (Sender<T>, Receiver<T>) {
    let inner = Rc::new(Inner {
        value: RefCell::new(initial),
        version: Cell::new(0),
        closed: Cell::new(false),
        receiver_count: Cell::new(1),
        wakers: RefCell::new(SmallVec::new()),
    });
    (
        Sender {
            inner: inner.clone(),
        },
        Receiver { inner, version: 0 },
    )
}

/// The sending half of a watch channel.
///
/// There is exactly one sender per channel. New receivers can be created via
/// [`Sender::subscribe`]. When the sender is dropped, all receivers are
/// notified and subsequent calls to [`Receiver::changed`] return
/// [`RecvError`].
pub struct Sender<T> {
    inner: Rc<Inner<T>>,
}

impl<T> Sender<T> {
    /// Sends a new value, replacing the current one and waking all receivers.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] if all receivers have been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::watch;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx) = watch::channel(0);
    ///     tx.send(1).unwrap();
    ///     rx.changed().await.unwrap();
    ///     assert_eq!(*rx.borrow_and_update(), 1);
    ///     Ok(())
    /// }
    /// ```
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        if self.inner.receiver_count.get() == 0 {
            return Err(SendError(value));
        }
        *self.inner.value.borrow_mut() = value;
        self.inner.increment_version_and_wake();
        Ok(())
    }

    /// Modifies the value in place and notifies all receivers.
    ///
    /// Unlike [`send`](Sender::send), this method does not fail when there are
    /// no receivers — the modification is applied regardless.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::watch;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, rx) = watch::channel(vec![1, 2, 3]);
    ///     tx.send_modify(|v| v.push(4));
    ///     assert_eq!(*rx.borrow(), vec![1, 2, 3, 4]);
    ///     Ok(())
    /// }
    /// ```
    pub fn send_modify<F: FnOnce(&mut T)>(&self, f: F) {
        f(&mut self.inner.value.borrow_mut());
        self.inner.increment_version_and_wake();
    }

    /// Borrows the current value.
    ///
    /// This returns a [`Ref`] that holds an immutable borrow on the internal
    /// value. **Do not hold the returned `Ref` across `.await` points** — see
    /// the [module documentation](self) for details.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, _rx) = watch::channel("initial");
    /// assert_eq!(*tx.borrow(), "initial");
    /// tx.send("updated").unwrap();
    /// assert_eq!(*tx.borrow(), "updated");
    /// ```
    pub fn borrow(&self) -> Ref<'_, T> {
        Ref {
            inner: self.inner.value.borrow(),
        }
    }

    /// Creates a new [`Receiver`] subscribed to this channel.
    ///
    /// The new receiver starts at the current version, meaning
    /// [`Receiver::changed`] will wait for the next update — it will not fire
    /// immediately for the existing value.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::watch;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, _rx) = watch::channel(0);
    ///     let mut rx2 = tx.subscribe();
    ///     // rx2 starts at current version — has_changed is false
    ///     assert!(!rx2.has_changed());
    ///     tx.send(1).unwrap();
    ///     assert!(rx2.has_changed());
    ///     Ok(())
    /// }
    /// ```
    pub fn subscribe(&self) -> Receiver<T> {
        let count = self.inner.receiver_count.get();
        self.inner.receiver_count.set(count + 1);
        Receiver {
            inner: self.inner.clone(),
            version: self.inner.version.get(),
        }
    }

    /// Returns the number of active receivers.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, rx) = watch::channel(0);
    /// assert_eq!(tx.receiver_count(), 1);
    /// let rx2 = tx.subscribe();
    /// assert_eq!(tx.receiver_count(), 2);
    /// drop(rx);
    /// assert_eq!(tx.receiver_count(), 1);
    /// drop(rx2);
    /// assert_eq!(tx.receiver_count(), 0);
    /// ```
    pub fn receiver_count(&self) -> usize {
        self.inner.receiver_count.get()
    }

    /// Returns `true` if all receivers have been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, rx) = watch::channel(0);
    /// assert!(!tx.is_closed());
    /// drop(rx);
    /// assert!(tx.is_closed());
    /// ```
    pub fn is_closed(&self) -> bool {
        self.inner.receiver_count.get() == 0
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.inner.closed.set(true);
        for waker in self.inner.wakers.borrow_mut().drain(..) {
            waker.wake();
        }
    }
}

/// The receiving half of a watch channel.
///
/// Receivers observe the latest value via [`borrow`](Receiver::borrow) or
/// [`get`](Receiver::get), and can wait for updates with
/// [`changed`](Receiver::changed).
///
/// Cloning a receiver creates a new independent receiver at the same version.
pub struct Receiver<T> {
    inner: Rc<Inner<T>>,
    version: u64,
}

impl<T> Receiver<T> {
    /// Waits for the value to change.
    ///
    /// Returns `Ok(())` when the sender updates the value (version advances).
    /// After this returns, call [`borrow_and_update`](Receiver::borrow_and_update)
    /// or [`get_and_update`](Receiver::get_and_update) to read and acknowledge
    /// the new value.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError`] if the sender has been dropped and no new value is
    /// available.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::watch;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx) = watch::channel(0);
    ///     tx.send(1).unwrap();
    ///     rx.changed().await.unwrap();
    ///     assert_eq!(*rx.borrow_and_update(), 1);
    ///     Ok(())
    /// }
    /// ```
    pub fn changed(&mut self) -> Changed<'_, T> {
        Changed { receiver: self }
    }

    /// Borrows the current value without marking it as seen.
    ///
    /// After this call, [`has_changed`](Receiver::has_changed) still reflects
    /// whether the value has been updated since the last acknowledged read.
    ///
    /// **Do not hold the returned `Ref` across `.await` points** — see the
    /// [module documentation](self) for details.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, rx) = watch::channel(42);
    /// assert_eq!(*rx.borrow(), 42);
    /// tx.send(100).unwrap();
    /// assert_eq!(*rx.borrow(), 100);
    /// ```
    pub fn borrow(&self) -> Ref<'_, T> {
        Ref {
            inner: self.inner.value.borrow(),
        }
    }

    /// Borrows the current value and marks it as seen.
    ///
    /// After this call, [`has_changed`](Receiver::has_changed) returns `false`
    /// until the next update.
    ///
    /// **Do not hold the returned `Ref` across `.await` points** — see the
    /// [module documentation](self) for details.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, mut rx) = watch::channel(0);
    /// tx.send(5).unwrap();
    /// assert!(rx.has_changed());
    /// assert_eq!(*rx.borrow_and_update(), 5);
    /// assert!(!rx.has_changed());
    /// ```
    pub fn borrow_and_update(&mut self) -> Ref<'_, T> {
        self.version = self.inner.version.get();
        Ref {
            inner: self.inner.value.borrow(),
        }
    }

    /// Returns `true` if the value has changed since the last acknowledged read.
    ///
    /// A read is acknowledged by [`borrow_and_update`](Receiver::borrow_and_update)
    /// or [`get_and_update`](Receiver::get_and_update).
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, mut rx) = watch::channel(0);
    /// assert!(!rx.has_changed());
    /// tx.send(1).unwrap();
    /// assert!(rx.has_changed());
    /// rx.borrow_and_update();
    /// assert!(!rx.has_changed());
    /// ```
    pub fn has_changed(&self) -> bool {
        self.inner.version.get() != self.version
    }
}

impl<T: Clone> Receiver<T> {
    /// Clones and returns the current value.
    ///
    /// Unlike [`borrow`](Receiver::borrow), this method does not hold a
    /// reference to the internal state and is safe to use across `.await`
    /// points. The receiver's last-seen version is **not** updated.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, rx) = watch::channel(String::from("hello"));
    /// let value = rx.get();
    /// assert_eq!(value, "hello");
    /// ```
    pub fn get(&self) -> T {
        self.inner.value.borrow().clone()
    }

    /// Clones the current value and marks it as seen.
    ///
    /// This combines [`get`](Receiver::get) with acknowledging the value,
    /// so [`has_changed`](Receiver::has_changed) returns `false` afterwards.
    /// Safe to use across `.await` points.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::channel::watch;
    ///
    /// let (tx, mut rx) = watch::channel(0);
    /// tx.send(7).unwrap();
    /// assert!(rx.has_changed());
    /// let value = rx.get_and_update();
    /// assert_eq!(value, 7);
    /// assert!(!rx.has_changed());
    /// ```
    pub fn get_and_update(&mut self) -> T {
        self.version = self.inner.version.get();
        self.inner.value.borrow().clone()
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        let count = self.inner.receiver_count.get();
        self.inner.receiver_count.set(count + 1);
        Self {
            inner: self.inner.clone(),
            version: self.version,
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let count = self.inner.receiver_count.get();
        self.inner.receiver_count.set(count - 1);
    }
}

/// An immutable reference to the current value in a watch channel.
///
/// This type is returned by [`Sender::borrow`], [`Receiver::borrow`], and
/// [`Receiver::borrow_and_update`]. It holds an immutable borrow on the
/// channel's value.
///
/// **Do not hold across `.await` points.** Use [`Receiver::get`] or
/// [`Receiver::get_and_update`] instead when you need the value across async
/// boundaries.
pub struct Ref<'a, T> {
    inner: std::cell::Ref<'a, T>,
}

impl<T> Deref for Ref<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.inner
    }
}

/// Future returned by [`Receiver::changed`].
#[must_use = "futures do nothing unless polled"]
pub struct Changed<'a, T> {
    receiver: &'a mut Receiver<T>,
}

impl<T> Future for Changed<'_, T> {
    type Output = Result<(), RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let inner = &this.receiver.inner;

        if inner.version.get() != this.receiver.version {
            this.receiver.version = inner.version.get();
            return Poll::Ready(Ok(()));
        }

        if inner.closed.get() {
            return Poll::Ready(Err(RecvError));
        }

        let waker = cx.waker();
        let mut wakers = inner.wakers.borrow_mut();
        if !wakers.iter().any(|w| w.will_wake(waker)) {
            wakers.push(waker.clone());
        }

        Poll::Pending
    }
}

struct Inner<T> {
    value: RefCell<T>,
    version: Cell<u64>,
    closed: Cell<bool>,
    receiver_count: Cell<usize>,
    wakers: RefCell<SmallVec<[Waker; 4]>>,
}

impl<T> Inner<T> {
    fn increment_version_and_wake(&self) {
        self.version.set(self.version.get() + 1);
        for waker in self.wakers.borrow_mut().drain(..) {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::utils::tests::make_executor;

    use super::*;

    #[test_log::test]
    fn test_basic_send_and_changed() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(0);
                tx.send(42).unwrap();
                rx.changed().await.unwrap();
                assert_eq!(*rx.borrow_and_update(), 42);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_initial_value_visible() {
        let (_tx, rx) = channel(99);
        assert_eq!(
            *rx.borrow(),
            99,
            "initial value should be visible via borrow"
        );
    }

    #[test_log::test]
    fn test_get_clones_value() {
        let (tx, rx) = channel(String::from("hello"));
        assert_eq!(rx.get(), "hello");
        tx.send(String::from("world")).unwrap();
        assert_eq!(rx.get(), "world");
    }

    #[test_log::test]
    fn test_get_and_update_marks_seen() {
        let (tx, mut rx) = channel(0);
        tx.send(5).unwrap();
        assert!(
            rx.has_changed(),
            "should detect change before get_and_update"
        );
        let value = rx.get_and_update();
        assert_eq!(value, 5);
        assert!(
            !rx.has_changed(),
            "should not detect change after get_and_update"
        );
    }

    #[test_log::test]
    fn test_borrow_and_update_marks_seen() {
        let (tx, mut rx) = channel(0);
        tx.send(10).unwrap();
        assert!(
            rx.has_changed(),
            "should detect change before borrow_and_update"
        );
        assert_eq!(*rx.borrow_and_update(), 10);
        assert!(
            !rx.has_changed(),
            "should not detect change after borrow_and_update"
        );
    }

    #[test_log::test]
    fn test_borrow_without_update() {
        let (tx, rx) = channel(0);
        tx.send(7).unwrap();
        assert_eq!(*rx.borrow(), 7, "borrow should see the latest value");
        assert!(
            rx.has_changed(),
            "borrow alone should not mark value as seen"
        );
    }

    #[test_log::test]
    fn test_multiple_receivers() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx1) = channel(0);
                let mut rx2 = tx.subscribe();
                tx.send(1).unwrap();
                rx1.changed().await.unwrap();
                rx2.changed().await.unwrap();
                assert_eq!(*rx1.borrow_and_update(), 1);
                assert_eq!(*rx2.borrow_and_update(), 1);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_send_modify() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(vec![1, 2]);
                tx.send_modify(|v| v.push(3));
                rx.changed().await.unwrap();
                assert_eq!(*rx.borrow_and_update(), vec![1, 2, 3]);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_sender_dropped() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(0);
                drop(tx);
                let result = rx.changed().await;
                assert_eq!(
                    result,
                    Err(RecvError),
                    "should get RecvError when sender drops"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_send_no_receivers() {
        let (tx, rx) = channel(0);
        drop(rx);
        assert_eq!(
            tx.send(1),
            Err(SendError(1)),
            "send should fail when no receivers exist"
        );
    }

    #[test_log::test]
    fn test_subscribe_starts_at_current_version() {
        let (tx, _rx) = channel(0);
        tx.send(1).unwrap();
        let rx2 = tx.subscribe();
        assert!(
            !rx2.has_changed(),
            "subscriber should start at current version"
        );
    }

    #[test_log::test]
    fn test_receiver_count() {
        let (tx, rx) = channel(0);
        assert_eq!(tx.receiver_count(), 1);
        let rx2 = tx.subscribe();
        assert_eq!(tx.receiver_count(), 2);
        let rx3 = rx.clone();
        assert_eq!(tx.receiver_count(), 3);
        drop(rx);
        assert_eq!(tx.receiver_count(), 2);
        drop(rx2);
        assert_eq!(tx.receiver_count(), 1);
        drop(rx3);
        assert_eq!(tx.receiver_count(), 0);
    }

    #[test_log::test]
    fn test_has_changed() {
        let (tx, mut rx) = channel(0);
        assert!(!rx.has_changed(), "no change before any send");
        tx.send(1).unwrap();
        assert!(rx.has_changed(), "should detect change after send");
        rx.borrow_and_update();
        assert!(!rx.has_changed(), "should not detect change after update");
        tx.send(2).unwrap();
        assert!(rx.has_changed(), "should detect second change");
    }

    #[test_log::test]
    fn test_receiver_clone() {
        let (tx, mut rx) = channel(0);
        tx.send(1).unwrap();
        // Clone before acknowledging — clone has same version as original.
        let mut rx2 = rx.clone();
        assert!(
            rx2.has_changed(),
            "cloned receiver should see pending change"
        );
        rx.borrow_and_update();
        // Original acknowledged, clone did not.
        assert!(!rx.has_changed());
        assert!(rx2.has_changed(), "clone should still see pending change");
        rx2.borrow_and_update();
        assert!(!rx2.has_changed());
    }

    #[test_log::test]
    fn test_is_closed() {
        let (tx, rx) = channel(0);
        assert!(!tx.is_closed());
        drop(rx);
        assert!(
            tx.is_closed(),
            "should be closed after all receivers dropped"
        );
    }

    #[test_log::test]
    fn test_not_send() {
        static_assertions::assert_not_impl_any!(Sender<i32>: std::marker::Send);
        static_assertions::assert_not_impl_any!(Receiver<i32>: std::marker::Send);
    }

    #[test_log::test]
    fn test_changed_wakes_on_send() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(0);
                let handle = crate::spawn(async move {
                    rx.changed().await.unwrap();
                    rx.get_and_update()
                });
                tx.send(99).unwrap();
                let result = handle.await;
                assert_eq!(result, 99);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_changed_wakes_on_sender_drop() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel::<i32>(0);
                let handle = crate::spawn(async move { rx.changed().await });
                drop(tx);
                let result = handle.await;
                assert_eq!(result, Err(RecvError));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_send_modify_no_receivers() {
        let (tx, rx) = channel(0);
        drop(rx);
        // send_modify does not return an error even without receivers.
        tx.send_modify(|v| *v = 42);
        assert_eq!(*tx.borrow(), 42);
    }

    #[test_log::test]
    fn test_multiple_sends_receiver_sees_latest() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(0);
                tx.send(1).unwrap();
                tx.send(2).unwrap();
                tx.send(3).unwrap();
                // Only one changed() call needed — receiver skips to latest.
                rx.changed().await.unwrap();
                assert_eq!(
                    *rx.borrow_and_update(),
                    3,
                    "receiver should see latest value, not intermediate"
                );
            })
            .unwrap();
    }
}
