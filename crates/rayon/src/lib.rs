//! Rayon threadpool integration for rivio.
//!
//! This crate bridges rivio's async executor with [rayon]'s work-stealing threadpool,
//! allowing CPU-bound work to be offloaded without blocking the `io_uring` event loop.
//!
//! Three functions are provided:
//!
//! - [`spawn_rayon`] — dispatches a closure to rayon's global threadpool
//! - [`spawn_rayon_on`] — dispatches to a user-provided [`rayon::ThreadPool`]
//! - [`par_iter`] — collects a rayon parallel iterator into a `Vec<T>`
//!
//! All functions return a [`BlockingHandle<T>`] future that resolves when the work
//! completes. The cross-thread wakeup uses rivio's existing eventfd-based notification
//! path — no additional synchronization overhead is introduced.
//!
//! # Examples
//!
//! ```
//! use rivio::prelude::*;
//! use rivio_rayon::spawn_rayon;
//! use rayon::prelude::*;
//!
//! #[rivio::main]
//! async fn main() {
//!     let result = spawn_rayon(|| {
//!         (0..1_000_000u64).into_par_iter().sum::<u64>()
//!     }).await;
//!
//!     assert_eq!(result, Ok(499_999_500_000));
//! }
//! ```

use rayon::iter::ParallelIterator;
use rivio::blocking::{BlockingHandle, blocking_handle};
use static_assertions::assert_impl_all;

assert_impl_all!(BlockingHandle<i32>: Send);

/// Spawn a closure onto rayon's global threadpool.
///
/// Returns a [`BlockingHandle`] that resolves to the closure's return value
/// once rayon completes the work. The executor is woken via eventfd when the
/// result is ready.
///
/// # Examples
///
/// ```
/// # use rivio::prelude::*;
/// use rayon::iter::{IntoParallelIterator, ParallelIterator};
/// use rivio_rayon::spawn_rayon;
///
/// # #[rivio::main]
/// # async fn main() {
/// let hash = spawn_rayon(|| {
///     // CPU-bound work runs on rayon's threadpool
///     (0..1000u64)
///         .into_par_iter()
///         .fold(|| 0u64, |acc, x| acc.wrapping_add(x * x))
///         .reduce(|| 0u64, |a, b| a.wrapping_add(b))
/// }).await;
///
/// assert_eq!(hash, Ok(332_833_500));
/// # }
/// ```
#[must_use = "futures do nothing unless polled"]
pub fn spawn_rayon<F, T>(f: F) -> BlockingHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (handle, completer) = blocking_handle();
    rayon::spawn(move || {
        let value = f();
        completer.complete(value);
    });
    tracing::debug!("Dispatched work to rayon global threadpool");
    handle
}

/// Spawn a closure onto a user-provided rayon threadpool.
///
/// Like [`spawn_rayon`], but dispatches to a specific [`rayon::ThreadPool`]
/// instead of the global pool. Use this when you need control over thread
/// count, stack size, or pool isolation.
///
/// # Examples
///
/// ```
/// # use rivio::prelude::*;
/// use rivio_rayon::spawn_rayon_on;
///
/// #[rivio::main]
/// async fn main() {
///     let pool = rayon::ThreadPoolBuilder::new()
///         .num_threads(2)
///         .build()
///         .unwrap();
///
///     let result = spawn_rayon_on(&pool, || {
///         vec![1, 2, 3, 4, 5].iter().sum::<i32>()
///     }).await;
///
///     assert_eq!(result, Ok(15));
/// }
/// ```
#[must_use = "futures do nothing unless polled"]
pub fn spawn_rayon_on<F, T>(pool: &rayon::ThreadPool, f: F) -> BlockingHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let (handle, completer) = blocking_handle();
    pool.spawn(move || {
        let value = f();
        completer.complete(value);
    });
    tracing::debug!("Dispatched work to user-provided rayon threadpool");
    handle
}

/// Collect a rayon parallel iterator and return the results as a future.
///
/// The parallel iterator runs on rayon's global threadpool. Results are
/// collected into a `Vec<T>` and delivered to the executor when iteration
/// completes.
///
/// # Examples
///
/// ```
/// # use rivio::prelude::*;
/// use rivio_rayon::par_iter;
/// use rayon::prelude::*;
///
/// #[rivio::main]
/// async fn main() {
///     let squares = par_iter(
///         (0..100u64).into_par_iter().map(|x| x * x)
///     ).await.unwrap();
///
///     assert_eq!(squares.len(), 100);
///     assert_eq!(squares[10], 100);
/// }
/// ```
#[must_use = "futures do nothing unless polled"]
pub fn par_iter<I, T>(iter: I) -> BlockingHandle<Vec<T>>
where
    I: ParallelIterator<Item = T> + Send + 'static,
    T: Send + 'static,
{
    let (handle, completer) = blocking_handle();
    rayon::spawn(move || {
        let result: Vec<T> = iter.collect();
        completer.complete(result);
    });
    tracing::debug!("Dispatched parallel iterator to rayon global threadpool");
    handle
}
