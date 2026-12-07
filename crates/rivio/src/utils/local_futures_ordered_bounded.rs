//! Bounded, ordered set of futures polled concurrently, yielding results in push order.
//!
//! [`LocalFuturesOrderedBounded`] wraps [`LocalFuturesUnorderedBounded`] with sequence
//! tracking and a min-heap buffer. Futures are polled concurrently but results are
//! yielded strictly in the order they were pushed, buffering early completions until
//! their predecessors finish.

use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;
use pin_project::pin_project;

use super::LocalFuturesUnorderedBounded;

/// A bounded collection of futures polled concurrently, yielding results in push order.
///
/// At most `capacity` futures may be held simultaneously. Results are returned in
/// the order futures were pushed (FIFO), regardless of which completes first.
/// Out-of-order completions are buffered internally until their turn arrives.
///
/// This type intentionally does **not** implement [`FusedStream`](futures_util::stream::FusedStream)
/// because it can be resumed by pushing new futures after returning `None`, which
/// conflicts with the "permanently done" semantics that combinators (e.g. `select!`)
/// expect from `is_terminated()`.
pub struct LocalFuturesOrderedBounded<F: Future> {
    inner: LocalFuturesUnorderedBounded<OrderWrapper<F>>,
    queued_outputs: BinaryHeap<IndexedOutput<F::Output>>,
    next_incoming: u32,
    next_outgoing: u32,
}

static_assertions::assert_impl_all!(
    LocalFuturesOrderedBounded<std::future::Pending<()>>: Unpin
);

impl<F: Future> fmt::Debug for LocalFuturesOrderedBounded<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFuturesOrderedBounded")
            .field("len", &self.len())
            .field("capacity", &self.capacity())
            .field("buffered", &self.queued_outputs.len())
            .finish_non_exhaustive()
    }
}

impl<F: Future> LocalFuturesOrderedBounded<F> {
    /// Creates a new ordered set with the given maximum capacity.
    ///
    /// # Panics
    ///
    /// Panics if `cap` is zero or exceeds `u16::MAX`.
    #[must_use]
    pub fn new(cap: usize) -> Self {
        Self {
            inner: LocalFuturesUnorderedBounded::new(cap),
            queued_outputs: BinaryHeap::with_capacity(cap),
            next_incoming: 0,
            next_outgoing: 0,
        }
    }

    /// Returns the number of futures currently in the set (in-flight + buffered outputs).
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.len() + self.queued_outputs.len()
    }

    /// Returns `true` if the set contains no futures and no buffered outputs.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty() && self.queued_outputs.is_empty()
    }

    /// Returns the maximum number of in-flight futures the set can hold.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    /// Adds a future to the back of the ordered set.
    ///
    /// # Panics
    ///
    /// Panics if the set is at capacity.
    pub fn push_back(&mut self, future: F) {
        assert!(
            self.try_push_back(future).is_ok(),
            "LocalFuturesOrderedBounded::push_back called at capacity"
        );
    }

    /// Attempts to add a future to the back of the ordered set.
    ///
    /// Returns `Err(future)` if the set is at capacity.
    ///
    /// # Errors
    ///
    /// Returns the future back if the set is full.
    pub fn try_push_back(&mut self, future: F) -> Result<(), F> {
        let index = self.next_incoming;
        self.inner
            .try_push(OrderWrapper { index, future })
            .map_err(|wrapper| wrapper.future)?;
        self.next_incoming = self.next_incoming.wrapping_add(1);
        Ok(())
    }

    /// Pushes a future and polls it exactly once.
    ///
    /// If the future completes immediately, its output is returned directly
    /// (bypassing the ordering queue). If it returns [`Poll::Pending`], it
    /// remains in the set and its result will be yielded in order via
    /// [`poll_next`](Stream::poll_next).
    ///
    /// # Panics
    ///
    /// Panics if the set is at capacity.
    pub fn push_back_and_poll(&mut self, future: F, cx: &mut Context<'_>) -> Poll<F::Output> {
        let index = self.next_incoming;
        let result = self.inner.push_and_poll(OrderWrapper { index, future }, cx);
        self.next_incoming = self.next_incoming.wrapping_add(1);
        match result {
            Poll::Ready(indexed) => {
                self.next_outgoing = self.next_outgoing.wrapping_add(1);
                Poll::Ready(indexed.output)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F: Future> Stream for LocalFuturesOrderedBounded<F> {
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        // Fast path: check if the next expected output is already buffered.
        if this
            .queued_outputs
            .peek()
            .is_some_and(|top| top.index == this.next_outgoing)
        {
            let output = this.queued_outputs.pop().unwrap().output;
            this.next_outgoing = this.next_outgoing.wrapping_add(1);
            return Poll::Ready(Some(output));
        }

        // Poll the inner unordered set for completions.
        loop {
            match Pin::new(&mut this.inner).poll_next(cx) {
                Poll::Ready(Some(indexed)) => {
                    if indexed.index == this.next_outgoing {
                        this.next_outgoing = this.next_outgoing.wrapping_add(1);
                        return Poll::Ready(Some(indexed.output));
                    }
                    // Out-of-order completion — buffer it.
                    this.queued_outputs.push(IndexedOutput {
                        index: indexed.index,
                        output: indexed.output,
                    });
                }
                Poll::Ready(None) => {
                    // Inner set exhausted — drain any remaining buffered outputs.
                    if this
                        .queued_outputs
                        .peek()
                        .is_some_and(|top| top.index == this.next_outgoing)
                    {
                        let output = this.queued_outputs.pop().unwrap().output;
                        this.next_outgoing = this.next_outgoing.wrapping_add(1);
                        return Poll::Ready(Some(output));
                    }
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.len();
        (len, Some(len))
    }
}

/// Wrapper that attaches a sequence index to a future.
#[pin_project]
struct OrderWrapper<F> {
    index: u32,
    #[pin]
    future: F,
}

impl<F: Future> Future for OrderWrapper<F> {
    type Output = IndexedOutput<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let index = *this.index;
        this.future
            .poll(cx)
            .map(|output| IndexedOutput { index, output })
    }
}

/// An output tagged with its sequence index, for heap-based reordering.
///
/// Unconditionally `Unpin`: this is just buffered data in a heap, never pinned.
struct IndexedOutput<T> {
    index: u32,
    output: T,
}

impl<T> Unpin for IndexedOutput<T> {}

impl<T> PartialEq for IndexedOutput<T> {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index
    }
}

impl<T> Eq for IndexedOutput<T> {}

impl<T> PartialOrd for IndexedOutput<T> {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for IndexedOutput<T> {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // Reversed so BinaryHeap (max-heap) behaves as min-heap by index.
        // Wrapping-aware: the subtraction result interpreted as signed handles overflow.
        #[allow(clippy::cast_possible_wrap)]
        let diff = other.index.wrapping_sub(self.index) as i32;
        diff.cmp(&0)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::Future;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    use futures_util::StreamExt;

    use crate::utils::tests::make_executor;

    use super::*;

    /// A future that stays pending until explicitly completed via a shared trigger.
    struct ControlledFuture {
        value: u32,
        waker: Rc<Cell<Option<Waker>>>,
        done: Rc<Cell<bool>>,
    }

    impl ControlledFuture {
        fn new(value: u32) -> (Self, ControlledHandle) {
            let waker = Rc::new(Cell::new(None));
            let done = Rc::new(Cell::new(false));
            (
                Self {
                    value,
                    waker: Rc::clone(&waker),
                    done: Rc::clone(&done),
                },
                ControlledHandle { waker, done },
            )
        }
    }

    struct ControlledHandle {
        waker: Rc<Cell<Option<Waker>>>,
        done: Rc<Cell<bool>>,
    }

    impl ControlledHandle {
        fn complete(&self) {
            self.done.set(true);
            if let Some(w) = self.waker.take() {
                w.wake();
            }
        }
    }

    impl Future for ControlledFuture {
        type Output = u32;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
            if self.done.get() {
                return Poll::Ready(self.value);
            }
            self.waker.set(Some(cx.waker().clone()));
            Poll::Pending
        }
    }

    #[test_log::test]
    fn test_empty_returns_none() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::<std::future::Ready<i32>>::new(4);
                assert_eq!(set.next().await, None);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_single_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::new(4);
                set.push_back(std::future::ready(42));
                assert_eq!(set.next().await, Some(42));
                assert_eq!(set.next().await, None);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_immediate_ready_futures() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::new(8);
                for i in 0..5 {
                    set.push_back(std::future::ready(i));
                }
                let mut results = Vec::new();
                while let Some(val) = set.next().await {
                    results.push(val);
                }
                // Must be in push order, not arbitrary completion order.
                assert_eq!(results, vec![0, 1, 2, 3, 4]);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_outputs_in_insertion_order() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::new(4);

                let (f0, h0) = ControlledFuture::new(100);
                let (f1, h1) = ControlledFuture::new(200);
                let (f2, h2) = ControlledFuture::new(300);

                set.push_back(f0);
                set.push_back(f1);
                set.push_back(f2);

                // Complete in reverse order: f2, f1, f0
                h2.complete();
                h1.complete();
                h0.complete();

                // Must yield in push order regardless.
                assert_eq!(set.next().await, Some(100));
                assert_eq!(set.next().await, Some(200));
                assert_eq!(set.next().await, Some(300));
                assert_eq!(set.next().await, None);
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "push_back called at capacity")]
    fn test_push_panics_when_full() {
        let mut set = LocalFuturesOrderedBounded::new(2);
        set.push_back(std::future::pending::<()>());
        set.push_back(std::future::pending::<()>());
        set.push_back(std::future::pending::<()>());
    }

    #[test_log::test]
    fn test_interleaved_push_poll() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::new(4);
                set.push_back(std::future::ready(1));
                set.push_back(std::future::ready(2));

                assert_eq!(set.next().await, Some(1));
                set.push_back(std::future::ready(3));

                assert_eq!(set.next().await, Some(2));
                assert_eq!(set.next().await, Some(3));
                assert_eq!(set.next().await, None);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_push_back_returns_err_when_full() {
        let mut set = LocalFuturesOrderedBounded::new(2);
        set.push_back(std::future::pending::<u32>());
        set.push_back(std::future::pending::<u32>());

        let result = set.try_push_back(std::future::pending::<u32>());
        assert!(result.is_err(), "try_push_back should return Err when full");
    }

    #[test_log::test]
    fn test_len_is_empty_capacity() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::new(4);
                assert_eq!(set.capacity(), 4);
                assert!(set.is_empty(), "new set should be empty");
                assert_eq!(set.len(), 0);

                set.push_back(std::future::ready(1));
                set.push_back(std::future::ready(2));
                assert!(!set.is_empty());
                assert_eq!(set.len(), 2);

                set.next().await;
                assert_eq!(set.len(), 1);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_size_hint() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesOrderedBounded::new(4);
                assert_eq!(set.size_hint(), (0, Some(0)));

                set.push_back(std::future::ready(10));
                set.push_back(std::future::ready(20));
                assert_eq!(set.size_hint(), (2, Some(2)));

                set.next().await;
                assert_eq!(set.size_hint(), (1, Some(1)));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_debug_impl() {
        let mut set = LocalFuturesOrderedBounded::new(8);
        set.push_back(std::future::pending::<u32>());

        let debug = format!("{set:?}");
        assert!(
            debug.contains("LocalFuturesOrderedBounded"),
            "Debug output should contain type name"
        );
        assert!(debug.contains("len: 1"), "Debug output should show len");
        assert!(
            debug.contains("capacity: 8"),
            "Debug output should show capacity"
        );
    }
}
