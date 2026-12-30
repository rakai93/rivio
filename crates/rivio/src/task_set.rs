//! A set of spawned tasks whose results are returned in completion order.
//!
//! [`TaskSet`] allows spawning multiple futures into background tasks and
//! collecting their results via the [`Stream`] trait as they complete.
//!
//! Dropping the set cancels all remaining tasks automatically.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio::task_set::TaskSet;
//! use futures_util::StreamExt;
//!
//! # fn main() -> rivio::Result<()> {
//! let executor = Executor::new()?;
//! executor.block_on(async {
//!     let mut set = TaskSet::new();
//!
//!     set.spawn(async { 1 });
//!     set.spawn(async { 2 });
//!     set.spawn(async { 3 });
//!
//!     let mut results = Vec::new();
//!     while let Some(val) = set.next().await {
//!         results.push(val);
//!     }
//!
//!     assert_eq!(results.len(), 3);
//! })?;
//! # Ok(())
//! # }
//! ```
//!
//! # Cancellation
//!
//! Dropping a [`TaskSet`] cancels all tasks that have not yet completed.
//! Use [`TaskSet::cancel_all`] to cancel remaining tasks while keeping
//! already-completed results available for collection.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_util::stream::Stream;
use rivio_uring::utils::MutCell;

use crate::executor::{TaskHandle, TaskQueue};

/// Shared state between the [`TaskSet`] and its spawned wrapper futures.
struct Inner<T> {
    /// Completed results awaiting collection via [`Stream::poll_next`].
    results: VecDeque<T>,
    /// Waker of the task currently blocked in [`Stream::poll_next`].
    waker: Option<Waker>,
    /// Number of spawned tasks that have not yet pushed their result.
    active_count: usize,
}

/// A set of spawned local tasks whose results are returned in completion order.
///
/// Tasks are spawned with [`TaskSet::spawn`] and their results collected via
/// [`Stream::poll_next`]. Results become available in the order tasks finish,
/// not the order they were spawned.
///
/// Dropping the `TaskSet` cancels all tasks that have not yet completed.
///
/// # Examples
///
/// ```
/// use futures_util::StreamExt;
/// use rivio::prelude::*;
/// use rivio::task_set::TaskSet;
///
/// # fn main() -> rivio::Result<()> {
/// let executor = Executor::new()?;
/// executor.block_on(async {
///     let mut set = TaskSet::new();
///     set.spawn(async { "hello" });
///
///     let result = set.next().await;
///     assert_eq!(result, Some("hello"));
///
///     let done = set.next().await;
///     assert_eq!(done, None);
/// })?;
/// # Ok(())
/// # }
/// ```
#[must_use]
pub struct TaskSet<T: 'static> {
    task_queue: Option<TaskQueue>,
    inner: Rc<MutCell<Inner<T>>>,
    /// Task handles kept alive for cancellation on drop.
    handles: Vec<TaskHandle<'static, ()>>,
}

impl<T: 'static> TaskSet<T> {
    /// Creates an empty `TaskSet`.
    pub fn new() -> Self {
        Self {
            task_queue: None,
            inner: Rc::new(MutCell::new(Inner {
                results: VecDeque::new(),
                waker: None,
                active_count: 0,
            })),
            handles: Vec::new(),
        }
    }

    /// Creates an empty `TaskSet` with a pre-allocated capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            task_queue: None,
            inner: Rc::new(MutCell::new(Inner {
                results: VecDeque::with_capacity(capacity),
                waker: None,
                active_count: 0,
            })),
            handles: Vec::with_capacity(capacity),
        }
    }

    /// Creates an empty `TaskSet` that spawns tasks into a task queue.
    pub fn new_in(task_queue: TaskQueue) -> Self {
        Self {
            task_queue: Some(task_queue),
            inner: Rc::new(MutCell::new(Inner {
                results: VecDeque::new(),
                waker: None,
                active_count: 0,
            })),
            handles: Vec::new(),
        }
    }

    /// Creates an empty `TaskSet` with a pre-allocated capacity that spawns tasks into a task queue.
    pub fn with_capacity_in(capacity: usize, task_queue: TaskQueue) -> Self {
        Self {
            task_queue: Some(task_queue),
            inner: Rc::new(MutCell::new(Inner {
                results: VecDeque::with_capacity(capacity),
                waker: None,
                active_count: 0,
            })),
            handles: Vec::with_capacity(capacity),
        }
    }

    /// Spawns a future into the set.
    ///
    /// The future runs as a task on the current executor. Its result
    /// will be available via [`StreamExt::next`](futures_util::StreamExt::next)
    /// once it completes.
    ///
    /// # Panics
    ///
    /// Panics if called outside of an executor.
    pub fn spawn(&mut self, future: impl Future<Output = T> + 'static) {
        let inner = self.inner.clone();
        inner.borrow_mut().active_count += 1;

        let future = future_wrapper(future, inner);

        let handle = if let Some(task_queue) = self.task_queue.as_ref() {
            task_queue.spawn(future)
        } else {
            crate::spawn(future)
        };

        self.handles.push(handle);
    }

    /// Returns a completed result without waiting, or `None` if no result
    /// is currently available.
    ///
    /// This does not indicate that the set is empty — tasks may still be
    /// running. Use [`is_empty`](Self::is_empty) to check if all tasks
    /// have completed.
    pub fn try_next(&mut self) -> Option<T> {
        self.inner.borrow_mut().results.pop_front()
    }

    /// Cancels all tasks that have not yet completed.
    ///
    /// Results that were already completed before this call remain available
    /// via [`StreamExt::next`](futures_util::StreamExt::next) or
    /// [`try_next`](Self::try_next).
    pub fn cancel_all(&mut self) {
        self.handles.clear();
        // Tasks whose wrappers haven't completed yet will be cancelled by the
        // handle drop. Reset active_count to reflect that those results will
        // never arrive.
        self.inner.borrow_mut().active_count = 0;
    }

    /// Returns the number of tasks in the set.
    ///
    /// This includes both tasks that are still running and tasks whose results
    /// have been completed but not yet collected.
    pub fn len(&self) -> usize {
        let inner = self.inner.borrow_mut();
        inner.active_count + inner.results.len()
    }

    /// Returns `true` if there are no tasks and no uncollected results.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Wrapper around a future used by [`TaskSet::spawn`] and [`TaskSet<T>::from_iter`].
async fn future_wrapper<T>(f: impl Future<Output = T>, inner: Rc<MutCell<Inner<T>>>) {
    let result = f.await;
    let mut shared = inner.borrow_mut();
    shared.results.push_back(result);
    shared.active_count = shared.active_count.saturating_sub(1);
    if let Some(waker) = shared.waker.take() {
        waker.wake();
    }
}

impl<T: 'static> Default for TaskSet<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// Creates a new [`TaskSet`] from an iterator of futures.
///
/// If you already have such an iterator, collecting it into a [`TaskSet`] via
/// [`Iterator::collect`] is more efficient than [`TaskSet::spawn`]ing them one by one.
///
/// The limitation of this implementation is that all futures must be exactly the same
/// type. Futures of different types can still be spawned into the [`TaskSet`] afterwards.
impl<F, T> FromIterator<F> for TaskSet<T>
where
    F: Future<Output = T> + 'static,
{
    fn from_iter<I: IntoIterator<Item = F>>(iter: I) -> Self {
        let inner = Rc::new(MutCell::new(Inner {
            results: VecDeque::new(),
            waker: None,
            active_count: 0,
        }));

        let handles = iter
            .into_iter()
            .map(|f| crate::spawn(future_wrapper(f, inner.clone())))
            .collect::<Vec<_>>();

        {
            let mut inner = inner.borrow_mut();
            inner.results.reserve(handles.len());
            inner.active_count = handles.len();
        }

        Self {
            task_queue: None,
            inner,
            handles,
        }
    }
}

impl<T: 'static> Drop for TaskSet<T> {
    fn drop(&mut self) {
        // Dropping handles cancels all remaining tasks.
        self.handles.clear();
    }
}

impl<T: 'static> Stream for TaskSet<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut inner = self.get_mut().inner.borrow_mut();

        if let Some(result) = inner.results.pop_front() {
            return Poll::Ready(Some(result));
        }

        if inner.active_count == 0 {
            return Poll::Ready(None);
        }

        inner.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use futures_util::StreamExt;

    use crate::executor::{OnExit, TaskQueueConfig};
    use crate::utils::tests::make_executor;

    use super::*;

    #[test_log::test]
    fn test_next_returns_none_when_empty() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set: TaskSet<i32> = TaskSet::new();
                let result = set.next().await;
                assert_eq!(result, None, "empty TaskSet should return None");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_spawn_and_collect_single() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = TaskSet::new();
                set.spawn(async { 42 });

                let result = set.next().await;
                assert_eq!(result, Some(42), "should get spawned task's result");

                let done = set.next().await;
                assert_eq!(done, None, "should be empty after collecting all results");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_spawn_in_task_queue() {
        let executor = make_executor();
        let task_queue =
            executor.create_task_queue(TaskQueueConfig::new("test").on_exit(OnExit::Cancel));
        let mut set = TaskSet::new_in(task_queue);

        let called = Rc::new(Cell::new(false));
        let called_clone = called.clone();
        executor
            .block_on(async move {
                set.spawn(async move {
                    called_clone.set(true);
                });
            })
            .unwrap();

        assert!(
            !called.get(),
            "task should be cancelled on exit as per task queue config"
        );
    }

    #[test_log::test]
    fn test_spawn_multiple_collect_all() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = TaskSet::new();
                set.spawn(async { 1 });
                set.spawn(async { 2 });
                set.spawn(async { 3 });

                let mut results = Vec::new();
                while let Some(val) = set.next().await {
                    results.push(val);
                }

                results.sort_unstable();
                assert_eq!(results, vec![1, 2, 3], "should collect all spawned results");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_from_iterator() {
        let executor = make_executor();
        executor
            .block_on(async {
                let iter = (0..10).map(|i| async move { i * 2 });
                let task_set: TaskSet<_> = iter.collect();
                let mut results: Vec<_> = task_set.collect().await;
                results.sort_unstable();
                assert_eq!(results, [0, 2, 4, 6, 8, 10, 12, 14, 16, 18]);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_try_next_empty() {
        let mut set: TaskSet<i32> = TaskSet::new();
        assert_eq!(
            set.try_next(),
            None,
            "empty set should return None for try_next"
        );
    }

    #[test_log::test]
    fn test_try_next_has_result() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = TaskSet::new();
                set.spawn(async { 99 });

                // After spawning, the mock executor completes tasks synchronously
                // when polled, so we yield to let the spawned task run.
                crate::yield_now().await;

                let result = set.try_next();
                assert_eq!(result, Some(99), "completed result should be available");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_cancel_all() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = TaskSet::new();
                set.spawn(async { 1 });
                set.spawn(async { 2 });

                // Let tasks complete
                crate::yield_now().await;

                // Spawn more that we'll cancel
                let cancelled = Rc::new(Cell::new(false));
                let cancelled_clone = Rc::clone(&cancelled);
                set.spawn(async move {
                    // This task would set cancelled to true if it runs
                    cancelled_clone.set(true);
                    999
                });

                // Cancel all remaining handles
                set.cancel_all();

                // Already-completed results are still available
                let mut results = Vec::new();
                while let Some(val) = set.next().await {
                    results.push(val);
                }

                results.sort_unstable();
                assert_eq!(
                    results,
                    vec![1, 2],
                    "should still get results that completed before cancel"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_drop_cancels_remaining() {
        let executor = make_executor();
        let dropped = Rc::new(Cell::new(false));
        let dropped_clone = Rc::clone(&dropped);

        executor
            .block_on(async {
                let mut set = TaskSet::new();
                set.spawn(async move {
                    // If this task completes, it would need to push to the queue.
                    // But since TaskSet is dropped first, the handle drop cancels it.
                    dropped_clone.set(true);
                    42
                });

                // Drop the set without awaiting — cancels all tasks
                drop(set);

                // The spawned task should not have run to completion because
                // in the mock executor tasks only run when polled, and dropping
                // the handle cancels them before the next poll.
                assert!(
                    !dropped.get(),
                    "task should be cancelled when TaskSet is dropped"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_len_and_is_empty() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = TaskSet::new();
                assert!(set.is_empty(), "new set should be empty");
                assert_eq!(set.len(), 0, "new set should have len 0");

                set.spawn(async { 1 });
                set.spawn(async { 2 });
                assert_eq!(set.len(), 2, "should count spawned tasks");
                assert!(!set.is_empty(), "set with tasks should not be empty");

                // Let tasks complete
                crate::yield_now().await;

                // Tasks completed — results in queue count toward len
                assert_eq!(
                    set.len(),
                    2,
                    "completed but uncollected results count toward len"
                );

                set.next().await;
                assert_eq!(set.len(), 1, "collecting one result decreases len");

                set.next().await;
                assert_eq!(set.len(), 0, "all collected should be len 0");
                assert!(set.is_empty(), "all collected should be empty");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_default() {
        let set: TaskSet<i32> = TaskSet::default();
        assert!(set.is_empty(), "default TaskSet should be empty");
    }
}
