//! A single-value channel for one-shot communication between tasks.
//!
//! The [`channel`] function creates a paired [`Sender`] and [`Receiver`].
//! The sender can transmit exactly one value; the receiver is a [`Future`] that
//! resolves to that value.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::channel::oneshot;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let (tx, rx) = oneshot::channel();
//!     tx.send("hello").unwrap();
//!     assert_eq!(rx.await.unwrap(), "hello");
//! })?;
//! # Ok(())
//! # }
//! ```
//!
//! The receiver completes with an error if the sender is dropped without sending:
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::channel::{RecvError, oneshot};
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let (tx, rx) = oneshot::channel::<i32>();
//!     drop(tx);
//!     assert_eq!(rx.await, Err(RecvError));
//! })?;
//! # Ok(())
//! # }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_util::future::FusedFuture;
use rivio_uring::utils::MutCell;

use super::RecvError;

/// Creates a new oneshot channel, returning a [`Sender`] and [`Receiver`] pair.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::channel::oneshot;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let (tx, rx) = oneshot::channel();
///     tx.send(99).unwrap();
///     assert_eq!(rx.await.unwrap(), 99);
/// })?;
/// # Ok(())
/// # }
/// ```
pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let inner = Rc::new(MutCell::new(Inner {
        value: None,
        recv_waker: None,
        sender_closed: false,
        receiver_closed: false,
    }));
    let tx = Sender {
        inner: inner.clone(),
    };
    let rx = Receiver {
        inner,
        terminated: false,
    };
    (tx, rx)
}

struct Inner<T> {
    value: Option<T>,
    recv_waker: Option<Waker>,
    sender_closed: bool,
    receiver_closed: bool,
}

/// Sends a single value to the associated [`Receiver`].
///
/// Dropping the sender without calling [`Sender::send`] causes the receiver to
/// resolve with [`RecvError`].
pub struct Sender<T> {
    inner: Rc<MutCell<Inner<T>>>,
}

impl<T> Sender<T> {
    /// Sends `value` to the receiver.
    ///
    /// Returns `Ok(())` on success or `Err(value)` if the receiver has been dropped.
    ///
    /// # Errors
    ///
    /// Returns the value back if the [`Receiver`] has already been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::oneshot;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = oneshot::channel();
    ///     assert!(tx.send(42).is_ok());
    ///     assert_eq!(rx.await.unwrap(), 42);
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn send(self, value: T) -> Result<(), T> {
        let mut inner = self.inner.borrow_mut();
        if inner.receiver_closed {
            return Err(value);
        }
        inner.value = Some(value);
        if let Some(waker) = inner.recv_waker.take() {
            waker.wake();
        }
        // Prevent Drop from marking sender_closed (value was already sent)
        inner.sender_closed = true;
        Ok(())
    }

    /// Returns `true` if the receiver has been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::oneshot;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = oneshot::channel::<i32>();
    ///     assert!(!tx.is_closed());
    ///     drop(rx);
    ///     assert!(tx.is_closed());
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn is_closed(&self) -> bool {
        self.inner.borrow_mut().receiver_closed
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        inner.sender_closed = true;
        if let Some(waker) = inner.recv_waker.take() {
            waker.wake();
        }
    }
}

/// Receives a single value from the associated [`Sender`].
///
/// This type implements [`Future`] and resolves to `Ok(T)` when the sender
/// transmits a value, or `Err(RecvError)` if the sender is dropped without
/// sending.
pub struct Receiver<T> {
    inner: Rc<MutCell<Inner<T>>>,
    terminated: bool,
}

impl<T> Receiver<T> {
    /// Attempts to receive a value without blocking.
    ///
    /// Returns `Ok(value)` if a value has been sent, `Err(TryRecvError::Empty)` if
    /// no value is available yet, or `Err(TryRecvError::Closed)` if the sender was
    /// dropped.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`](super::TryRecvError::Empty) if no value is
    /// available yet, or [`TryRecvError::Closed`](super::TryRecvError::Closed) if
    /// the sender was dropped without sending.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::{TryRecvError, oneshot};
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = oneshot::channel::<i32>();
    ///     assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    ///     tx.send(5).unwrap();
    ///     assert_eq!(rx.try_recv(), Ok(5));
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_recv(&self) -> Result<T, super::TryRecvError> {
        let mut inner = self.inner.borrow_mut();
        if let Some(value) = inner.value.take() {
            Ok(value)
        } else if inner.sender_closed {
            Err(super::TryRecvError::Closed)
        } else {
            Err(super::TryRecvError::Empty)
        }
    }
}

impl<T> Future for Receiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut inner = this.inner.borrow_mut();
        if let Some(value) = inner.value.take() {
            this.terminated = true;
            return Poll::Ready(Ok(value));
        }
        if inner.sender_closed {
            this.terminated = true;
            return Poll::Ready(Err(RecvError));
        }
        // Register or update the waker
        match &inner.recv_waker {
            Some(existing) if existing.will_wake(cx.waker()) => {}
            _ => inner.recv_waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl<T> FusedFuture for Receiver<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.inner.borrow_mut().receiver_closed = true;
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    use futures_util::future::FusedFuture;

    use crate::utils::tests::make_executor;

    use super::*;

    #[test]
    fn test_send_before_recv() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel::<i32>();
                tx.send(42).unwrap();
                assert_eq!(rx.await.unwrap(), 42);
            })
            .unwrap();
    }

    #[test]
    fn test_recv_before_send() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel::<i32>();
                let handle = crate::spawn(async move { rx.await.unwrap() });
                tx.send(7).unwrap();
                assert_eq!(handle.await, 7);
            })
            .unwrap();
    }

    #[test]
    fn test_sender_dropped_without_sending() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel::<i32>();
                drop(tx);
                assert_eq!(rx.await, Err(RecvError));
            })
            .unwrap();
    }

    #[test]
    fn test_receiver_dropped_before_send() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel::<i32>();
                drop(rx);
                assert_eq!(tx.send(1), Err(1));
            })
            .unwrap();
    }

    #[test]
    fn test_is_closed() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel::<i32>();
                assert!(!tx.is_closed());
                drop(rx);
                assert!(tx.is_closed());
            })
            .unwrap();
    }

    #[test]
    fn test_try_recv_empty() {
        let (_tx, rx) = channel::<i32>();
        assert_eq!(rx.try_recv(), Err(super::super::TryRecvError::Empty));
    }

    #[test]
    fn test_try_recv_value() {
        let (tx, rx) = channel::<i32>();
        tx.send(10).unwrap();
        assert_eq!(rx.try_recv(), Ok(10));
    }

    #[test]
    fn test_try_recv_closed() {
        let (tx, rx) = channel::<i32>();
        drop(tx);
        assert_eq!(rx.try_recv(), Err(super::super::TryRecvError::Closed));
    }

    #[test]
    fn test_not_send() {
        static_assertions::assert_not_impl_any!(Sender<i32>: Send);
        static_assertions::assert_not_impl_any!(Receiver<i32>: Send);
    }

    #[test]
    fn test_receiver_waker_update() {
        // Verify that polling with a different waker updates the stored waker
        let (tx, mut rx) = channel::<i32>();

        let waker1 = Waker::noop();
        let waker2 = Waker::noop();

        let mut cx1 = Context::from_waker(waker1);
        let mut cx2 = Context::from_waker(waker2);

        assert_eq!(Pin::new(&mut rx).poll(&mut cx1), Poll::Pending);
        assert_eq!(Pin::new(&mut rx).poll(&mut cx2), Poll::Pending);

        tx.send(1).unwrap();
        assert_eq!(Pin::new(&mut rx).poll(&mut cx2), Poll::Ready(Ok(1)));
    }

    #[test]
    fn test_receiver_is_terminated_after_recv() {
        let (tx, mut rx) = channel::<i32>();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        assert!(!rx.is_terminated());
        tx.send(42).unwrap();
        assert_eq!(Pin::new(&mut rx).poll(&mut cx), Poll::Ready(Ok(42)));
        assert!(rx.is_terminated());
    }

    #[test]
    fn test_receiver_is_terminated_after_sender_dropped() {
        let (tx, mut rx) = channel::<i32>();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        assert!(!rx.is_terminated());
        drop(tx);
        assert_eq!(
            Pin::new(&mut rx).poll(&mut cx),
            Poll::Ready(Err(super::RecvError))
        );
        assert!(rx.is_terminated());
    }
}
