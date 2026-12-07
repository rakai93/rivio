//! Race multiple futures concurrently, returning the first to complete.
//!
//! This module provides [`select_vec`] for racing a runtime-determined collection
//! of homogeneous futures. For racing a fixed number of heterogeneous futures,
//! use the [`select!`](crate::select) or [`select_biased!`](crate::select_biased) macros.
//!
//! # Cancellation
//!
//! When `select_vec` resolves, all remaining futures are dropped. For futures
//! backed by `io_uring` operations this triggers automatic kernel-level cancellation.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::select_vec;
//! use std::future::ready;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let futures = vec![ready(1), ready(2), ready(3)];
//!
//!     let (index, value) = select_vec(futures).await;
//!     // One of the futures completed first
//!     assert!(index < 3);
//! })?;
//! # Ok(())
//! # }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;

/// Polls all futures concurrently, returning the result of the first to complete
/// along with its index. Remaining futures are dropped (cancelled).
///
/// Uses round-robin polling order for fairness: no single future is starved
/// by always being polled last.
///
/// # Panics
///
/// Panics if `futures` is empty.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::select_vec;
/// use std::future::ready;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let futures = vec![ready("a"), ready("b")];
///     let (index, value) = select_vec(futures).await;
///     assert!(index == 0 || index == 1);
/// })?;
/// # Ok(())
/// # }
/// ```
pub async fn select_vec<F: Future>(mut futures: Vec<F>) -> (usize, F::Output) {
    assert!(!futures.is_empty(), "`select_vec` called with empty Vec");

    let len = futures.len();
    let mut start: usize = 0;

    std::future::poll_fn(|cx| {
        for i in 0..len {
            let idx = (start + i) % len;
            // SAFETY: The future at `futures[idx]` will never be moved:
            // - The Vec is never resized after creation (no push/pop/resize)
            // - Elements are never swapped or removed
            // - We hold exclusive access through the enclosing `poll_fn` closure
            let pinned = unsafe { Pin::new_unchecked(&mut futures[idx]) };
            if let Poll::Ready(val) = pinned.poll(cx) {
                return Poll::Ready((idx, val));
            }
        }
        start = (start + 1) % len;
        Poll::Pending
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::ready;
    use std::rc::Rc;

    use crate::utils::tests::make_executor;

    use super::*;

    struct DropCounter(Rc<Cell<u32>>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    #[allow(clippy::unused_async)]
    async fn tracked_select(guard: DropCounter) -> i32 {
        let _guard = guard;
        1
    }

    #[test_log::test]
    fn test_single_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures = vec![ready(42)];
                let (index, value) = select_vec(futures).await;
                assert_eq!(index, 0, "single future should have index 0");
                assert_eq!(value, 42, "should return the future's value");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_first_ready_wins() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures = vec![ready("a"), ready("b"), ready("c")];
                let (index, value) = select_vec(futures).await;
                // All futures are immediately ready; round-robin starts at 0,
                // so the first one polled (index 0) wins.
                assert_eq!(index, 0, "first polled future should win");
                assert_eq!(value, "a");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_drops_remaining() {
        let executor = make_executor();
        executor
            .block_on(async {
                let dropped = Rc::new(Cell::new(0u32));

                let futures = vec![
                    tracked_select(DropCounter(Rc::clone(&dropped))),
                    tracked_select(DropCounter(Rc::clone(&dropped))),
                    tracked_select(DropCounter(Rc::clone(&dropped))),
                ];

                let (_, _) = select_vec(futures).await;
                // All futures should be dropped after select_vec completes
                assert_eq!(dropped.get(), 3, "all drop guards should have been dropped");
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "`select_vec` called with empty Vec")]
    fn test_panics_on_empty() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures: Vec<std::future::Ready<i32>> = vec![];
                select_vec(futures).await;
            })
            .unwrap();
    }
}
