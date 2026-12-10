//! A multi-producer, multi-consumer broadcast channel.
//!
//! Every [`Receiver`] sees every message sent after it subscribed. The channel
//! uses a bounded ring buffer — when the buffer is full, the oldest message is
//! dropped and lagging receivers receive a [`BroadcastRecvError::Lagged`] error
//! indicating how many messages they missed.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::channel::broadcast;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let (tx, mut rx1) = broadcast::channel(16);
//!     let mut rx2 = tx.subscribe();
//!
//!     tx.send(1).unwrap();
//!     tx.send(2).unwrap();
//!
//!     assert_eq!(rx1.recv().await, Ok(1));
//!     assert_eq!(rx1.recv().await, Ok(2));
//!     assert_eq!(rx2.recv().await, Ok(1));
//!     assert_eq!(rx2.recv().await, Ok(2));
//!     Ok(())
//! }
//! ```

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_util::Stream;
use futures_util::stream::FusedStream;
use rivio_uring::utils::MutCell;
use smallvec::SmallVec;

use super::{BroadcastRecvError, BroadcastTryRecvError, SendError};

/// Creates a bounded broadcast channel with the given capacity.
///
/// Each [`Receiver`] will see every message sent after it subscribed. When the
/// internal ring buffer is full, the oldest message is dropped and lagging
/// receivers will receive [`BroadcastRecvError::Lagged`] on their next receive.
///
/// # Panics
///
/// Panics if `capacity` is 0.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::channel::broadcast;
///
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     let (tx, mut rx) = broadcast::channel(16);
///     tx.send(42).unwrap();
///     assert_eq!(rx.recv().await, Ok(42));
///     Ok(())
/// }
/// ```
pub fn channel<T: Clone>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    assert!(
        capacity > 0,
        "broadcast channel capacity must be at least 1"
    );
    let inner = Rc::new(MutCell::new(Inner {
        buffer: VecDeque::with_capacity(capacity),
        capacity,
        tail: 0,
        receiver_count: 1,
        sender_count: 1,
        recv_wakers: SmallVec::new(),
    }));
    (
        Sender {
            inner: inner.clone(),
        },
        Receiver {
            inner,
            next_seq: 0,
            terminated: false,
        },
    )
}

/// The sending half of a broadcast channel.
///
/// Messages sent through this sender are delivered to all active receivers.
/// This type is cloneable — the channel remains open as long as at least one
/// sender exists.
///
/// New receivers can be created via [`Sender::subscribe`].
pub struct Sender<T> {
    inner: Rc<MutCell<Inner<T>>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.inner.borrow_mut().sender_count += 1;
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Clone> Sender<T> {
    /// Sends a value to all current receivers.
    ///
    /// If the internal buffer is full, the oldest message is dropped to make
    /// room. Receivers that have not yet consumed the dropped message will
    /// receive [`BroadcastRecvError::Lagged`] on their next receive.
    ///
    /// Returns the number of active receivers on success.
    ///
    /// # Errors
    ///
    /// Returns [`SendError`] if there are no active receivers.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::broadcast;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx) = broadcast::channel(16);
    ///     let num_receivers = tx.send(42).unwrap();
    ///     assert_eq!(num_receivers, 1);
    ///     assert_eq!(rx.recv().await, Ok(42));
    ///     Ok(())
    /// }
    /// ```
    pub fn send(&self, value: T) -> Result<usize, SendError<T>> {
        let mut inner = self.inner.borrow_mut();
        if inner.receiver_count == 0 {
            return Err(SendError(value));
        }

        // If buffer is at capacity, drop the oldest entry.
        if inner.buffer.len() == inner.capacity {
            inner.buffer.pop_front();
        }

        let seq = inner.tail;
        inner.tail += 1;
        inner.buffer.push_back((seq, value));

        // Wake all waiting receivers.
        for waker in inner.recv_wakers.drain(..) {
            waker.wake();
        }

        Ok(inner.receiver_count)
    }

    /// Returns the number of active receivers.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::broadcast;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, rx) = broadcast::channel::<i32>(16);
    ///     assert_eq!(tx.receiver_count(), 1);
    ///     let rx2 = tx.subscribe();
    ///     assert_eq!(tx.receiver_count(), 2);
    ///     drop(rx);
    ///     assert_eq!(tx.receiver_count(), 1);
    ///     drop(rx2);
    ///     assert_eq!(tx.receiver_count(), 0);
    ///     Ok(())
    /// }
    /// ```
    pub fn receiver_count(&self) -> usize {
        self.inner.borrow_mut().receiver_count
    }

    /// Creates a new [`Receiver`] subscribed from this point forward.
    ///
    /// The new receiver will only see messages sent after this call — it will
    /// not receive any messages already in the buffer.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::broadcast;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx1) = broadcast::channel(16);
    ///     tx.send(1).unwrap();
    ///     let mut rx2 = tx.subscribe();
    ///     tx.send(2).unwrap();
    ///
    ///     // rx1 sees both messages
    ///     assert_eq!(rx1.recv().await, Ok(1));
    ///     assert_eq!(rx1.recv().await, Ok(2));
    ///     // rx2 only sees the message sent after subscribe
    ///     assert_eq!(rx2.recv().await, Ok(2));
    ///     Ok(())
    /// }
    /// ```
    pub fn subscribe(&self) -> Receiver<T> {
        let mut inner = self.inner.borrow_mut();
        inner.receiver_count += 1;
        let next_seq = inner.tail;
        Receiver {
            inner: self.inner.clone(),
            next_seq,
            terminated: false,
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        inner.sender_count -= 1;
        if inner.sender_count == 0 {
            for waker in inner.recv_wakers.drain(..) {
                waker.wake();
            }
        }
    }
}

/// The receiving half of a broadcast channel.
///
/// Each receiver maintains its own cursor into the shared ring buffer and
/// receives a clone of every message. Use [`Receiver::recv`] to wait for the
/// next message or [`Receiver::try_recv`] for non-blocking access.
///
/// Implements [`Stream`] with `Item = Result<T, BroadcastRecvError>`.
pub struct Receiver<T> {
    inner: Rc<MutCell<Inner<T>>>,
    next_seq: u64,
    terminated: bool,
}

impl<T: Clone> Receiver<T> {
    /// Receives the next broadcast message, waiting if none is available.
    ///
    /// # Errors
    ///
    /// - [`BroadcastRecvError::Closed`] if all senders have been dropped and
    ///   no more messages are available.
    /// - [`BroadcastRecvError::Lagged(n)`] if this receiver fell behind and
    ///   `n` messages were skipped. The receiver's cursor is advanced to the
    ///   oldest available message — the next call to `recv` will return that
    ///   message.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::broadcast;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx) = broadcast::channel(16);
    ///     tx.send(1).unwrap();
    ///     tx.send(2).unwrap();
    ///     assert_eq!(rx.recv().await, Ok(1));
    ///     assert_eq!(rx.recv().await, Ok(2));
    ///     Ok(())
    /// }
    /// ```
    pub fn recv(&mut self) -> Recv<'_, T> {
        Recv { receiver: self }
    }

    /// Attempts to receive the next broadcast message without waiting.
    ///
    /// # Errors
    ///
    /// - [`BroadcastTryRecvError::Empty`] if no new message is available.
    /// - [`BroadcastTryRecvError::Closed`] if all senders have been dropped
    ///   and no messages remain.
    /// - [`BroadcastTryRecvError::Lagged(n)`] if this receiver fell behind.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::{BroadcastTryRecvError, broadcast};
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx) = broadcast::channel(16);
    ///     assert_eq!(rx.try_recv(), Err(BroadcastTryRecvError::Empty));
    ///     tx.send(5).unwrap();
    ///     assert_eq!(rx.try_recv(), Ok(5));
    ///     Ok(())
    /// }
    /// ```
    pub fn try_recv(&mut self) -> Result<T, BroadcastTryRecvError> {
        let inner = self.inner.borrow_mut();
        match inner.try_read(&mut self.next_seq) {
            ReadResult::Value(value) => Ok(value),
            ReadResult::Lagged(n) => Err(BroadcastTryRecvError::Lagged(n)),
            ReadResult::Closed => Err(BroadcastTryRecvError::Closed),
            ReadResult::Empty => Err(BroadcastTryRecvError::Empty),
        }
    }

    /// Creates a new receiver starting from the same position as this one.
    ///
    /// The new receiver will have the same cursor position and will see the
    /// same messages going forward.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::prelude::*;
    /// use rivio::channel::broadcast;
    ///
    /// #[rivio::main]
    /// async fn main() -> rivio::Result<()> {
    ///     let (tx, mut rx1) = broadcast::channel(16);
    ///     tx.send(1).unwrap();
    ///     let mut rx2 = rx1.resubscribe();
    ///     // Both see message 1 since they share the same position
    ///     assert_eq!(rx1.recv().await, Ok(1));
    ///     assert_eq!(rx2.recv().await, Ok(1));
    ///     Ok(())
    /// }
    /// ```
    #[must_use]
    pub fn resubscribe(&self) -> Receiver<T> {
        self.inner.borrow_mut().receiver_count += 1;
        Receiver {
            inner: self.inner.clone(),
            next_seq: self.next_seq,
            terminated: false,
        }
    }

    fn poll_recv(&mut self, cx: &Context<'_>) -> Poll<Option<Result<T, BroadcastRecvError>>> {
        let mut inner = self.inner.borrow_mut();
        match inner.try_read(&mut self.next_seq) {
            ReadResult::Value(value) => Poll::Ready(Some(Ok(value))),
            ReadResult::Lagged(n) => Poll::Ready(Some(Err(BroadcastRecvError::Lagged(n)))),
            ReadResult::Closed => Poll::Ready(None),
            ReadResult::Empty => {
                let waker = cx.waker();
                if !inner.recv_wakers.iter().any(|w| w.will_wake(waker)) {
                    inner.recv_wakers.push(waker.clone());
                }
                Poll::Pending
            }
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.inner.borrow_mut().receiver_count -= 1;
    }
}

impl<T: Clone> Stream for Receiver<T> {
    type Item = Result<T, BroadcastRecvError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let result = this.poll_recv(cx);
        if let Poll::Ready(None) = &result {
            this.terminated = true;
        }
        result
    }
}

impl<T: Clone> FusedStream for Receiver<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

/// Future returned by [`Receiver::recv`].
#[must_use = "futures do nothing unless polled"]
pub struct Recv<'a, T> {
    receiver: &'a mut Receiver<T>,
}

impl<T: Clone> Future for Recv<'_, T> {
    type Output = Result<T, BroadcastRecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match this.receiver.poll_recv(cx) {
            Poll::Ready(Some(result)) => Poll::Ready(result),
            Poll::Ready(None) => Poll::Ready(Err(BroadcastRecvError::Closed)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Result of attempting to read the next message from the buffer.
enum ReadResult<T> {
    /// Successfully read a value.
    Value(T),
    /// Receiver lagged behind by `n` messages.
    Lagged(u64),
    /// All senders are closed and no messages remain.
    Closed,
    /// No message available yet.
    Empty,
}

struct Inner<T> {
    /// Ring buffer storing `(sequence_number, value)` pairs.
    buffer: VecDeque<(u64, T)>,
    /// Maximum number of messages the buffer can hold.
    capacity: usize,
    /// Next sequence number to assign (monotonically increasing).
    tail: u64,
    /// Number of active receivers.
    receiver_count: usize,
    /// Number of active senders.
    sender_count: usize,
    /// Wakers for receivers waiting for new messages.
    recv_wakers: SmallVec<[Waker; 4]>,
}

impl<T: Clone> Inner<T> {
    /// Attempts to read the next message for a receiver at the given cursor
    /// position. Advances `next_seq` on success or lag.
    fn try_read(&self, next_seq: &mut u64) -> ReadResult<T> {
        let head_seq = self.head_seq();

        // Check if lagging.
        if *next_seq < head_seq {
            let missed = head_seq - *next_seq;
            *next_seq = head_seq;
            return ReadResult::Lagged(missed);
        }

        // Try to find the message at the cursor.
        if *next_seq < self.tail {
            // The index is bounded by capacity (a usize), so this cast is safe.
            #[allow(clippy::cast_possible_truncation)]
            let index = (*next_seq - head_seq) as usize;
            let value = self.buffer[index].1.clone();
            *next_seq += 1;
            ReadResult::Value(value)
        } else if self.sender_count == 0 {
            ReadResult::Closed
        } else {
            ReadResult::Empty
        }
    }
}

impl<T> Inner<T> {
    /// Returns the sequence number of the oldest message in the buffer,
    /// or `tail` if the buffer is empty.
    fn head_seq(&self) -> u64 {
        match self.buffer.front() {
            Some((seq, _)) => *seq,
            None => self.tail,
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use futures_util::stream::FusedStream;

    use crate::utils::tests::make_executor;

    use super::*;

    #[test_log::test]
    fn test_basic_send_recv() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(16);
                tx.send(42).unwrap();
                assert_eq!(rx.recv().await, Ok(42));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_fan_out_two_receivers() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx1) = channel(16);
                let mut rx2 = tx.subscribe();
                tx.send(1).unwrap();
                tx.send(2).unwrap();

                assert_eq!(rx1.recv().await, Ok(1));
                assert_eq!(rx1.recv().await, Ok(2));
                assert_eq!(rx2.recv().await, Ok(1));
                assert_eq!(rx2.recv().await, Ok(2));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_multiple_messages_in_order() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(16);
                for i in 0..10 {
                    tx.send(i).unwrap();
                }
                for i in 0..10 {
                    assert_eq!(rx.recv().await, Ok(i));
                }
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_lagging_receiver() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(4);
                // Send 6 messages into a capacity-4 buffer.
                // Messages 0 and 1 will be dropped.
                for i in 0..6 {
                    tx.send(i).unwrap();
                }
                // Receiver should report lag of 2.
                assert_eq!(rx.recv().await, Err(BroadcastRecvError::Lagged(2)));
                // Now receives from the oldest available message.
                assert_eq!(rx.recv().await, Ok(2));
                assert_eq!(rx.recv().await, Ok(3));
                assert_eq!(rx.recv().await, Ok(4));
                assert_eq!(rx.recv().await, Ok(5));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_closed_sender() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(16);
                tx.send(1).unwrap();
                drop(tx);
                // Can still receive buffered messages.
                assert_eq!(rx.recv().await, Ok(1));
                // Then closed.
                assert_eq!(rx.recv().await, Err(BroadcastRecvError::Closed));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_subscribe_mid_stream() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx1) = channel(16);
                tx.send(1).unwrap();
                tx.send(2).unwrap();
                // Subscribe after messages 1 and 2.
                let mut rx2 = tx.subscribe();
                tx.send(3).unwrap();

                // rx1 sees all three.
                assert_eq!(rx1.recv().await, Ok(1));
                assert_eq!(rx1.recv().await, Ok(2));
                assert_eq!(rx1.recv().await, Ok(3));
                // rx2 only sees message 3.
                assert_eq!(rx2.recv().await, Ok(3));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_resubscribe() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx1) = channel(16);
                tx.send(1).unwrap();
                // Resubscribe before consuming — same position.
                let mut rx2 = rx1.resubscribe();
                assert_eq!(rx1.recv().await, Ok(1));
                assert_eq!(rx2.recv().await, Ok(1));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_send_no_receivers() {
        let (tx, rx) = channel(16);
        drop(rx);
        assert_eq!(tx.send(1), Err(SendError(1)));
    }

    #[test_log::test]
    fn test_stream() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(16);
                tx.send(10).unwrap();
                tx.send(20).unwrap();
                drop(tx);

                assert_eq!(rx.next().await, Some(Ok(10)));
                assert_eq!(rx.next().await, Some(Ok(20)));
                assert_eq!(rx.next().await, None);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_stream_lagged() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(2);
                tx.send(1).unwrap();
                tx.send(2).unwrap();
                tx.send(3).unwrap(); // Drops message 1.

                let item = rx.next().await;
                assert_eq!(item, Some(Err(BroadcastRecvError::Lagged(1))));
                assert_eq!(rx.next().await, Some(Ok(2)));
                assert_eq!(rx.next().await, Some(Ok(3)));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_fused_stream() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel::<i32>(16);
                assert!(!rx.is_terminated());
                drop(tx);
                assert!(!rx.is_terminated(), "not terminated until polled to None");
                let result = rx.next().await;
                assert_eq!(result, None);
                assert!(rx.is_terminated());
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_recv_empty() {
        let (_tx, mut rx) = channel::<i32>(16);
        assert_eq!(rx.try_recv(), Err(BroadcastTryRecvError::Empty));
    }

    #[test_log::test]
    fn test_try_recv_closed() {
        let (tx, mut rx) = channel::<i32>(16);
        drop(tx);
        assert_eq!(rx.try_recv(), Err(BroadcastTryRecvError::Closed));
    }

    #[test_log::test]
    fn test_try_recv_lagged() {
        let (tx, mut rx) = channel(2);
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        tx.send(3).unwrap(); // Drops message 1.

        assert_eq!(rx.try_recv(), Err(BroadcastTryRecvError::Lagged(1)));
        // After lagged, cursor is advanced to head.
        assert_eq!(rx.try_recv(), Ok(2));
        assert_eq!(rx.try_recv(), Ok(3));
        assert_eq!(rx.try_recv(), Err(BroadcastTryRecvError::Empty));
    }

    #[test_log::test]
    fn test_try_recv_success() {
        let (tx, mut rx) = channel(16);
        tx.send(5).unwrap();
        assert_eq!(rx.try_recv(), Ok(5));
    }

    #[test_log::test]
    fn test_not_send() {
        static_assertions::assert_not_impl_any!(Sender<i32>: std::marker::Send);
        static_assertions::assert_not_impl_any!(Receiver<i32>: std::marker::Send);
    }

    #[test_log::test]
    #[should_panic(expected = "broadcast channel capacity must be at least 1")]
    fn test_zero_capacity_panics() {
        let _ = channel::<i32>(0);
    }

    #[test_log::test]
    fn test_sender_clone() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx1, mut rx) = channel(16);
                let tx2 = tx1.clone();
                tx1.send(1).unwrap();
                tx2.send(2).unwrap();
                assert_eq!(rx.recv().await, Ok(1));
                assert_eq!(rx.recv().await, Ok(2));
                // Channel stays open until all senders are dropped.
                drop(tx1);
                tx2.send(3).unwrap();
                assert_eq!(rx.recv().await, Ok(3));
                drop(tx2);
                assert_eq!(rx.recv().await, Err(BroadcastRecvError::Closed));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_receiver_count() {
        let (tx, rx1) = channel::<i32>(16);
        assert_eq!(tx.receiver_count(), 1);
        let rx2 = tx.subscribe();
        assert_eq!(tx.receiver_count(), 2);
        let rx3 = rx1.resubscribe();
        assert_eq!(tx.receiver_count(), 3);
        drop(rx1);
        assert_eq!(tx.receiver_count(), 2);
        drop(rx2);
        assert_eq!(tx.receiver_count(), 1);
        drop(rx3);
        assert_eq!(tx.receiver_count(), 0);
    }

    #[test_log::test]
    fn test_send_returns_receiver_count() {
        let (tx, _rx1) = channel(16);
        assert_eq!(tx.send(1), Ok(1));
        let _rx2 = tx.subscribe();
        assert_eq!(tx.send(2), Ok(2));
    }

    #[test_log::test]
    fn test_recv_wakes_on_send() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(16);
                let handle = crate::spawn(async move { rx.recv().await });
                tx.send(99).unwrap();
                let result = handle.await;
                assert_eq!(result, Ok(99));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_recv_wakes_on_sender_drop() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel::<i32>(16);
                let handle = crate::spawn(async move { rx.recv().await });
                drop(tx);
                let result = handle.await;
                assert_eq!(result, Err(BroadcastRecvError::Closed));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_capacity_one() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(1);
                tx.send(1).unwrap();
                assert_eq!(rx.recv().await, Ok(1));
                tx.send(2).unwrap();
                assert_eq!(rx.recv().await, Ok(2));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_capacity_one_lag() {
        let executor = make_executor();
        executor
            .block_on(async {
                let (tx, mut rx) = channel(1);
                tx.send(1).unwrap();
                tx.send(2).unwrap(); // Drops message 1.
                assert_eq!(rx.recv().await, Err(BroadcastRecvError::Lagged(1)));
                assert_eq!(rx.recv().await, Ok(2));
            })
            .unwrap();
    }
}
