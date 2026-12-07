//! A multi-producer, single-consumer async channel.
//!
//! Both bounded and unbounded variants are available:
//! - [`channel`] creates a bounded channel with backpressure when full.
//! - [`unbounded`] creates an unbounded channel that never blocks senders.
//!
//! The [`Sender`] is cloneable — multiple tasks can share a sender by cloning
//! it. The [`Receiver`] implements [`Stream`] and each
//! [`Sender`] clone implements [`Sink`].
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::channel::mpsc;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let (tx, rx) = mpsc::channel(4);
//!     let tx2 = tx.clone();
//!     tx.try_send(1).unwrap();
//!     tx2.try_send(2).unwrap();
//!     assert_eq!(rx.try_recv(), Ok(1));
//!     assert_eq!(rx.try_recv(), Ok(2));
//! })?;
//! # Ok(())
//! # }
//! ```

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_util::future::FusedFuture;
use futures_util::stream::FusedStream;
use futures_util::{Sink, Stream};
use rivio_uring::utils::MutCell;
use smallvec::SmallVec;

use super::{RecvError, SendError, TryRecvError, TrySendError};

/// Creates a bounded MPSC channel with the given capacity.
///
/// The sender will experience backpressure when the channel is full — the
/// [`Send`] future returned by [`Sender::send`] will not complete until
/// space becomes available.
///
/// # Panics
///
/// Panics if `capacity` is 0.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::channel::mpsc;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let (tx, rx) = mpsc::channel(4);
///     tx.try_send(42).unwrap();
///     assert_eq!(rx.try_recv(), Ok(42));
/// })?;
/// # Ok(())
/// # }
/// ```
pub fn channel<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(capacity > 0, "channel capacity must be at least 1");
    let inner = Rc::new(MutCell::new(Inner {
        queue: VecDeque::with_capacity(capacity),
        capacity: Some(capacity),
        recv_waker: None,
        send_wakers: SmallVec::new(),
        sender_count: 1,
        receiver_closed: false,
    }));
    (
        Sender {
            inner: inner.clone(),
            closed: false,
        },
        Receiver {
            inner,
            terminated: false,
        },
    )
}

/// Creates an unbounded MPSC channel.
///
/// Senders can always send without blocking. The internal buffer grows
/// as needed.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::channel::mpsc;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let (tx, rx) = mpsc::unbounded();
///     tx.try_send(1).unwrap();
///     tx.try_send(2).unwrap();
///     assert_eq!(rx.try_recv(), Ok(1));
///     assert_eq!(rx.try_recv(), Ok(2));
/// })?;
/// # Ok(())
/// # }
/// ```
pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
    let inner = Rc::new(MutCell::new(Inner {
        queue: VecDeque::new(),
        capacity: None,
        recv_waker: None,
        send_wakers: SmallVec::new(),
        sender_count: 1,
        receiver_closed: false,
    }));
    (
        Sender {
            inner: inner.clone(),
            closed: false,
        },
        Receiver {
            inner,
            terminated: false,
        },
    )
}

/// The sending half of an MPSC channel.
///
/// This type is cloneable — multiple tasks can hold a `Sender` and send
/// values concurrently. The channel is considered closed (from the receiver's
/// perspective) only when *all* senders have been dropped.
pub struct Sender<T> {
    inner: Rc<MutCell<Inner<T>>>,
    /// Set by `Sink::poll_close` to prevent double-decrement in `Drop`.
    closed: bool,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.inner.borrow_mut().sender_count += 1;
        Self {
            inner: self.inner.clone(),
            closed: false,
        }
    }
}

impl<T> Sender<T> {
    /// Sends a value, waiting for capacity if the channel is full.
    ///
    /// # Errors
    ///
    /// Returns the value back inside [`SendError`] if the receiver has been
    /// dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::mpsc;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = mpsc::channel(1);
    ///     tx.send(42).await.unwrap();
    ///     assert_eq!(rx.recv().await, Ok(42));
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn send(&self, value: T) -> Send<'_, T> {
        Send {
            inner: &self.inner,
            value: Some(value),
        }
    }

    /// Attempts to send a value without blocking.
    ///
    /// # Errors
    ///
    /// Returns [`TrySendError::Full`] if the channel is at capacity, or
    /// [`TrySendError::Closed`] if the receiver has been dropped.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::{TrySendError, mpsc};
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = mpsc::channel(1);
    ///     tx.try_send(1).unwrap();
    ///     assert!(matches!(tx.try_send(2), Err(TrySendError::Full(2))));
    ///     drop(rx);
    ///     assert!(matches!(tx.try_send(3), Err(TrySendError::Closed(3))));
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let mut inner = self.inner.borrow_mut();
        if inner.receiver_closed {
            return Err(TrySendError::Closed(value));
        }
        if inner.is_full() {
            return Err(TrySendError::Full(value));
        }
        inner.queue.push_back(value);
        if let Some(waker) = inner.recv_waker.take() {
            waker.wake();
        }
        Ok(())
    }

    /// Returns `true` if the receiver has been dropped.
    pub fn is_closed(&self) -> bool {
        self.inner.borrow_mut().receiver_closed
    }

    fn close_sender(inner: &Rc<MutCell<Inner<T>>>) {
        let mut state = inner.borrow_mut();
        state.sender_count -= 1;
        if let Some(waker) = (state.sender_count == 0)
            .then(|| state.recv_waker.take())
            .flatten()
        {
            waker.wake();
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if !self.closed {
            Self::close_sender(&self.inner);
        }
    }
}

impl<T> Sink<T> for Sender<T> {
    type Error = SendError<T>;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let mut inner = self.inner.borrow_mut();
        if inner.receiver_closed {
            return Poll::Ready(Ok(()));
        }
        if inner.is_full() {
            let waker = cx.waker();
            if !inner.send_wakers.iter().any(|w| w.will_wake(waker)) {
                inner.send_wakers.push(waker.clone());
            }
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn start_send(self: Pin<&mut Self>, item: T) -> Result<(), Self::Error> {
        let mut inner = self.inner.borrow_mut();
        if inner.receiver_closed {
            return Err(SendError(item));
        }
        inner.queue.push_back(item);
        if let Some(waker) = inner.recv_waker.take() {
            waker.wake();
        }
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if !this.closed {
            this.closed = true;
            Self::close_sender(&this.inner);
        }
        Poll::Ready(Ok(()))
    }
}

/// Future returned by [`Sender::send`].
pub struct Send<'a, T> {
    inner: &'a Rc<MutCell<Inner<T>>>,
    value: Option<T>,
}

impl<T> Unpin for Send<'_, T> {}

impl<T> Future for Send<'_, T> {
    type Output = Result<(), SendError<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut inner = this.inner.borrow_mut();
        if inner.receiver_closed {
            let value = this.value.take().expect("polled after completion");
            return Poll::Ready(Err(SendError(value)));
        }
        if inner.is_full() {
            let waker = cx.waker();
            if !inner.send_wakers.iter().any(|w| w.will_wake(waker)) {
                inner.send_wakers.push(waker.clone());
            }
            return Poll::Pending;
        }
        let value = this.value.take().expect("polled after completion");
        inner.queue.push_back(value);
        if let Some(waker) = inner.recv_waker.take() {
            waker.wake();
        }
        Poll::Ready(Ok(()))
    }
}

impl<T> FusedFuture for Send<'_, T> {
    fn is_terminated(&self) -> bool {
        self.value.is_none()
    }
}

/// The receiving half of an MPSC channel.
///
/// Values are received with [`Receiver::recv`] (async) or
/// [`Receiver::try_recv`] (non-blocking). The receiver also implements
/// [`Stream`].
pub struct Receiver<T> {
    inner: Rc<MutCell<Inner<T>>>,
    terminated: bool,
}

impl<T> Receiver<T> {
    /// Receives the next value, waiting until one is available.
    ///
    /// # Errors
    ///
    /// Returns [`RecvError`] if all senders have been dropped and the channel
    /// is empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::mpsc;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = mpsc::channel(4);
    ///     tx.try_send(1).unwrap();
    ///     assert_eq!(rx.recv().await, Ok(1));
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn recv(&self) -> Recv<'_, T> {
        Recv {
            inner: &self.inner,
            terminated: false,
        }
    }

    /// Attempts to receive a value without blocking.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError::Empty`] if no value is available, or
    /// [`TryRecvError::Closed`] if all senders are dropped and the channel
    /// is empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::{TryRecvError, mpsc};
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::new()?;
    /// executor.block_on(async {
    ///     let (tx, rx) = mpsc::channel(4);
    ///     assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    ///     tx.try_send(5).unwrap();
    ///     assert_eq!(rx.try_recv(), Ok(5));
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let mut inner = self.inner.borrow_mut();
        if let Some(value) = inner.queue.pop_front() {
            inner.wake_one_sender();
            Ok(value)
        } else if inner.sender_count == 0 {
            Err(TryRecvError::Closed)
        } else {
            Err(TryRecvError::Empty)
        }
    }

    fn poll_recv(inner: &Rc<MutCell<Inner<T>>>, cx: &Context<'_>) -> Poll<Option<T>> {
        let mut state = inner.borrow_mut();
        if let Some(value) = state.queue.pop_front() {
            state.wake_one_sender();
            Poll::Ready(Some(value))
        } else if state.sender_count == 0 {
            Poll::Ready(None)
        } else {
            match &state.recv_waker {
                Some(existing) if existing.will_wake(cx.waker()) => {}
                _ => state.recv_waker = Some(cx.waker().clone()),
            }
            Poll::Pending
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        inner.receiver_closed = true;
        for waker in inner.send_wakers.drain(..) {
            waker.wake();
        }
    }
}

impl<T> Stream for Receiver<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let result = Self::poll_recv(&this.inner, cx);
        if let Poll::Ready(None) = &result {
            this.terminated = true;
        }
        result
    }
}

impl<T> FusedStream for Receiver<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

/// Future returned by [`Receiver::recv`].
pub struct Recv<'a, T> {
    inner: &'a Rc<MutCell<Inner<T>>>,
    terminated: bool,
}

impl<T> Future for Recv<'_, T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match Receiver::poll_recv(this.inner, cx) {
            Poll::Ready(Some(value)) => {
                this.terminated = true;
                Poll::Ready(Ok(value))
            }
            Poll::Ready(None) => {
                this.terminated = true;
                Poll::Ready(Err(RecvError))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T> FusedFuture for Recv<'_, T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

struct Inner<T> {
    queue: VecDeque<T>,
    /// `None` means unbounded.
    capacity: Option<usize>,
    recv_waker: Option<Waker>,
    /// Wakers for senders blocked on a full channel.
    send_wakers: SmallVec<[Waker; 1]>,
    sender_count: usize,
    receiver_closed: bool,
}

impl<T> Inner<T> {
    fn is_full(&self) -> bool {
        match self.capacity {
            Some(cap) => self.queue.len() >= cap,
            None => false,
        }
    }

    fn wake_one_sender(&mut self) {
        if let Some(waker) = self.send_wakers.pop() {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use futures_util::future::FusedFuture;
    use futures_util::stream::FusedStream;
    use futures_util::{SinkExt, StreamExt};

    use crate::utils::tests::make_executor;

    use super::*;

    #[test]
    fn test_bounded_send_recv() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel(4);
                tx.send(1).await.unwrap();
                tx.send(2).await.unwrap();
                assert_eq!(rx.recv().await, Ok(1));
                assert_eq!(rx.recv().await, Ok(2));
            })
            .unwrap();
    }

    #[test]
    fn test_unbounded_send_recv() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = unbounded();
                for i in 0..100 {
                    tx.try_send(i).unwrap();
                }
                for i in 0..100 {
                    assert_eq!(rx.recv().await, Ok(i));
                }
            })
            .unwrap();
    }

    #[test]
    fn test_multiple_senders() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel(4);
                let tx2 = tx.clone();
                let tx3 = tx.clone();
                tx.try_send(1).unwrap();
                tx2.try_send(2).unwrap();
                tx3.try_send(3).unwrap();
                assert_eq!(rx.recv().await, Ok(1));
                assert_eq!(rx.recv().await, Ok(2));
                assert_eq!(rx.recv().await, Ok(3));
            })
            .unwrap();
    }

    #[test]
    fn test_sender_clone_drop_counting() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel::<i32>(4);
                let tx2 = tx.clone();
                let tx3 = tx.clone();
                drop(tx);
                drop(tx2);
                // Still one sender alive
                assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
                drop(tx3);
                // All senders dropped
                assert_eq!(rx.recv().await, Err(RecvError));
            })
            .unwrap();
    }

    #[test]
    fn test_recv_drains_after_all_senders_drop() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel(4);
                tx.try_send(1).unwrap();
                tx.try_send(2).unwrap();
                drop(tx);
                assert_eq!(rx.recv().await, Ok(1));
                assert_eq!(rx.recv().await, Ok(2));
                assert_eq!(rx.recv().await, Err(RecvError));
            })
            .unwrap();
    }

    #[test]
    fn test_try_send_full() {
        let (tx, _rx) = channel(1);
        tx.try_send(1).unwrap();
        assert_eq!(tx.try_send(2), Err(TrySendError::Full(2)));
    }

    #[test]
    fn test_try_send_closed() {
        let (tx, rx) = channel::<i32>(4);
        drop(rx);
        assert_eq!(tx.try_send(1), Err(TrySendError::Closed(1)));
    }

    #[test]
    fn test_try_recv_empty() {
        let (_tx, rx) = channel::<i32>(4);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn test_try_recv_closed() {
        let (tx, rx) = channel::<i32>(4);
        drop(tx);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Closed));
    }

    #[test]
    fn test_backpressure_multiple_senders() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx1, rx) = channel(2);
                let tx2 = tx1.clone();
                tx1.send(1).await.unwrap();
                tx2.send(2).await.unwrap();
                let h1 = crate::spawn(async move { tx1.send(3).await.unwrap() });
                let h2 = crate::spawn(async move { tx2.send(4).await.unwrap() });
                assert_eq!(rx.recv().await, Ok(1));
                assert_eq!(rx.recv().await, Ok(2));
                h1.await;
                h2.await;
                assert_eq!(rx.recv().await, Ok(3));
                assert_eq!(rx.recv().await, Ok(4));
            })
            .unwrap();
    }

    #[test]
    fn test_send_to_closed_receiver() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, rx) = channel(4);
                drop(rx);
                assert_eq!(tx.send(1).await, Err(SendError(1)));
            })
            .unwrap();
    }

    #[test]
    fn test_stream() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(4);
                tx.try_send(10).unwrap();
                tx.try_send(20).unwrap();
                drop(tx);
                assert_eq!(rx.next().await, Some(10));
                assert_eq!(rx.next().await, Some(20));
                assert_eq!(rx.next().await, None);
            })
            .unwrap();
    }

    #[test]
    fn test_sink() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (mut tx, rx) = channel(4);
                tx.send(100).await.unwrap();
                tx.close().await.unwrap();
                assert_eq!(rx.recv().await, Ok(100));
                assert_eq!(rx.recv().await, Err(RecvError));
            })
            .unwrap();
    }

    #[test]
    fn test_is_closed() {
        let (tx, rx) = channel::<i32>(4);
        assert!(!tx.is_closed());
        drop(rx);
        assert!(tx.is_closed());
    }

    #[test]
    fn test_not_send() {
        static_assertions::assert_not_impl_any!(Sender<i32>: std::marker::Send);
        static_assertions::assert_not_impl_any!(Receiver<i32>: std::marker::Send);
    }

    #[test]
    fn test_unbounded_never_full() {
        let (tx, _rx) = unbounded();
        for i in 0..10000 {
            tx.try_send(i).unwrap();
        }
    }

    #[test]
    #[should_panic(expected = "channel capacity must be at least 1")]
    fn test_zero_capacity_panics() {
        let _ = channel::<i32>(0);
    }

    #[test]
    fn test_send_is_terminated_after_completion() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, _rx) = channel(4);
                let mut send_fut = tx.send(42);
                assert!(!send_fut.is_terminated());
                Pin::new(&mut send_fut).await.unwrap();
                assert!(send_fut.is_terminated());
            })
            .unwrap();
    }

    #[test]
    fn test_receiver_stream_is_terminated_after_all_senders_drop() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel::<i32>(4);
                assert!(!rx.is_terminated());
                drop(tx);
                assert!(!rx.is_terminated()); // Not terminated until polled to None
                let result = rx.next().await;
                assert_eq!(result, None);
                assert!(rx.is_terminated());
            })
            .unwrap();
    }
}
