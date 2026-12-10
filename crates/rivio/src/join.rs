//! Poll multiple futures concurrently and collect all results.
//!
//! This module provides [`join_vec`] and [`try_join_vec`] for awaiting a
//! runtime-determined collection of homogeneous futures. For joining a fixed
//! number of heterogeneous futures, use the [`join!`](crate::join) or
//! [`try_join!`](crate::try_join) macros.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::join_vec;
//! use std::future::ready;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let futures = vec![ready(1), ready(2), ready(3)];
//!     let results = join_vec(futures).await;
//!     assert_eq!(results, vec![1, 2, 3]);
//! })?;
//! # Ok(())
//! # }
//! ```

use std::future::Future;
use std::mem::{ManuallyDrop, MaybeUninit};
use std::pin::Pin;
use std::task::Poll;

/// Polls all futures concurrently, returning results in input order once all complete.
///
/// All futures are polled inline (no task spawning). This is efficient for bounded
/// concurrent work where the number of futures is known ahead of time.
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::join_vec;
/// use std::future::ready;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let futures = vec![ready(10), ready(20), ready(30)];
///     let results = join_vec(futures).await;
///     assert_eq!(results, vec![10, 20, 30]);
/// })?;
/// # Ok(())
/// # }
/// ```
pub async fn join_vec<F: Future>(mut futures: Vec<F>) -> Vec<F::Output> {
    let len = futures.len();
    if len == 0 {
        return Vec::new();
    }

    let mut results: Vec<MaybeUninit<F::Output>> =
        (0..len).map(|_| MaybeUninit::uninit()).collect();
    let mut pending: Vec<usize> = (0..len).collect();

    std::future::poll_fn(|cx| {
        let mut i = 0;
        while i < pending.len() {
            let idx = pending[i];
            // SAFETY: The future at `futures[idx]` will never be moved:
            // - The Vec is never resized after creation (no push/pop/resize)
            // - Elements are never swapped or removed
            // - We hold exclusive access through the enclosing `poll_fn` closure
            let pinned = unsafe { Pin::new_unchecked(&mut futures[idx]) };
            if let Poll::Ready(val) = pinned.poll(cx) {
                results[idx].write(val);
                pending.swap_remove(i);
            } else {
                i += 1;
            }
        }

        if pending.is_empty() {
            // SAFETY: All `MaybeUninit` slots have been initialized — the pending
            // list is empty, meaning every future has completed and written its
            // result. `MaybeUninit<T>` has the same size and alignment as `T`,
            // so the Vec's memory layout is identical.
            let completed = unsafe {
                let mut taken = ManuallyDrop::new(std::mem::take(&mut results));
                Vec::from_raw_parts(
                    taken.as_mut_ptr().cast::<F::Output>(),
                    taken.len(),
                    taken.capacity(),
                )
            };
            Poll::Ready(completed)
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Polls all futures concurrently, returning results in input order.
/// Short-circuits on the first `Err`, dropping remaining futures.
///
/// All futures are polled inline (no task spawning). On error, remaining
/// futures are dropped which triggers cancellation for io_uring-backed operations.
///
/// # Errors
///
/// Returns the first `Err` produced by any future in the collection. When this
/// happens, all remaining futures are dropped (cancelled).
///
/// # Examples
///
/// ```
/// use rivio::prelude::*;
/// use rivio::try_join_vec;
/// use std::future::ready;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let futures = vec![ready(Ok::<_, &str>(1)), ready(Ok(2))];
///     let results = try_join_vec(futures).await;
///     assert_eq!(results, Ok(vec![1, 2]));
/// })?;
/// # Ok(())
/// # }
/// ```
pub async fn try_join_vec<F, T, E>(mut futures: Vec<F>) -> std::result::Result<Vec<T>, E>
where
    F: Future<Output = std::result::Result<T, E>>,
{
    let len = futures.len();
    if len == 0 {
        return Ok(Vec::new());
    }

    let mut results: Vec<MaybeUninit<T>> = (0..len).map(|_| MaybeUninit::uninit()).collect();
    let mut pending: Vec<usize> = (0..len).collect();

    let outcome = std::future::poll_fn(|cx| {
        let mut i = 0;
        while i < pending.len() {
            let idx = pending[i];
            // SAFETY: Same reasoning as `join_vec` — futures never move within the Vec.
            let pinned = unsafe { Pin::new_unchecked(&mut futures[idx]) };
            if let Poll::Ready(result) = pinned.poll(cx) {
                match result {
                    Ok(val) => {
                        results[idx].write(val);
                        pending.swap_remove(i);
                    }
                    Err(e) => return Poll::Ready(Err(e)),
                }
            } else {
                i += 1;
            }
        }

        if pending.is_empty() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    })
    .await;

    match outcome {
        Ok(()) => {
            // SAFETY: All slots initialized — pending list was empty.
            let completed = unsafe {
                let mut results = ManuallyDrop::new(results);
                Vec::from_raw_parts(
                    results.as_mut_ptr().cast::<T>(),
                    results.len(),
                    results.capacity(),
                )
            };
            Ok(completed)
        }
        Err(e) => {
            // Drop already-initialized results to avoid leaking.
            for (i, slot) in results.iter_mut().enumerate() {
                if !pending.contains(&i) {
                    // SAFETY: This slot was initialized (its index was removed from pending).
                    unsafe { slot.assume_init_drop() };
                }
            }
            Err(e)
        }
    }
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
    async fn tracked_try(
        guard: DropCounter,
        result: Result<i32, &'static str>,
    ) -> Result<i32, &'static str> {
        let _guard = guard;
        result
    }

    #[test_log::test]
    fn test_join_vec_empty() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures: Vec<std::future::Ready<i32>> = vec![];
                let results = join_vec(futures).await;
                assert_eq!(
                    results,
                    Vec::<i32>::new(),
                    "empty input should return empty vec"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_join_vec_single() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures = vec![ready(42)];
                let results = join_vec(futures).await;
                assert_eq!(
                    results,
                    vec![42],
                    "single future result should be collected"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_join_vec_multiple_preserves_order() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures = vec![ready(1), ready(2), ready(3), ready(4)];
                let results = join_vec(futures).await;
                assert_eq!(
                    results,
                    vec![1, 2, 3, 4],
                    "results should be in input order"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_join_vec_empty() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures: Vec<std::future::Ready<Result<i32, &str>>> = vec![];
                let results = try_join_vec(futures).await;
                assert_eq!(
                    results,
                    Ok(Vec::<i32>::new()),
                    "empty input should return Ok(empty)"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_join_vec_all_ok() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures = vec![ready(Ok::<_, &str>(1)), ready(Ok(2)), ready(Ok(3))];
                let results = try_join_vec(futures).await;
                assert_eq!(results, Ok(vec![1, 2, 3]), "all Ok should collect values");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_join_vec_first_err() {
        let executor = make_executor();
        executor
            .block_on(async {
                let futures = vec![ready(Ok(1)), ready(Err("failed")), ready(Ok(3))];
                let result = try_join_vec(futures).await;
                assert_eq!(result, Err("failed"), "should short-circuit on first Err");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_join_vec_drops_remaining_on_err() {
        let executor = make_executor();
        executor
            .block_on(async {
                let dropped = Rc::new(Cell::new(0u32));

                let futures = vec![
                    tracked_try(DropCounter(Rc::clone(&dropped)), Err("boom")),
                    tracked_try(DropCounter(Rc::clone(&dropped)), Ok(2)),
                ];

                let _ = try_join_vec(futures).await;
                assert_eq!(
                    dropped.get(),
                    2,
                    "all futures should be dropped after error short-circuit"
                );
            })
            .unwrap();
    }
}
