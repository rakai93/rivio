//! Thread pool for running multiple executors in a thread-per-core configuration.
//!
//! [`ExecutorPoolBuilder`] runs N executors, one per thread (including the calling
//! thread), each with its own `io_uring` ring. This is the recommended way to utilise
//! multiple cores with rivio: rather than sharing work across threads, each thread
//! independently runs a user-provided future.
//!
//! # Example
//!
//! ```
//! use rivio::executor::ExecutorPool;
//!
//! ExecutorPool::builder()
//!     .num_threads(4)
//!     .before(|builder| {
//!         builder.io_memory(65536);
//!     })
//!     .thread_name("worker")
//!     .run(|thread_id| async move {
//!         println!("Thread {thread_id} running");
//!     })
//!     .unwrap();
//! ```

use std::future::Future;
use std::num::NonZero;
use std::sync::Arc;
use std::thread;

use error_stack::Report;

use crate::executor::{Executor, ExecutorBuilder};
use crate::{Error, Result};

type BeforeHook = dyn Fn(&mut ExecutorBuilder) + Send + Sync;

/// Entry point for creating an executor pool.
///
/// Use [`ExecutorPool::builder()`] to configure and [`ExecutorPoolBuilder::run`]
/// to execute the pool.
pub struct ExecutorPool;

impl ExecutorPool {
    /// Creates a new [`ExecutorPoolBuilder`] with default settings.
    ///
    /// # Defaults
    ///
    /// | Setting | Default |
    /// |---------|---------|
    /// | `num_threads` | [`std::thread::available_parallelism`] |
    /// | `before` | None |
    /// | `thread_name` | `"rivio-worker"` |
    /// | `pin_to_cores` | `false` |
    /// | `shared_sqpoll` | None |
    ///
    /// # Example
    ///
    /// ```
    /// use rivio::executor::ExecutorPool;
    ///
    /// ExecutorPool::builder()
    ///     .num_threads(2)
    ///     .run(|_index| async {})
    ///     .unwrap();
    /// ```
    #[inline]
    pub fn builder() -> ExecutorPoolBuilder {
        ExecutorPoolBuilder {
            num_threads: thread::available_parallelism().map_or(1, NonZero::get),
            before: None,
            thread_name: None,
            pin_to_cores: false,
            shared_sqpoll: None,
        }
    }
}

/// Builder for an [`ExecutorPool`] that runs N threads, each with a
/// pre-configured [`Executor`].
///
/// Constructed via [`ExecutorPool::builder()`].
///
/// # Example
///
/// ```
/// use rivio::executor::ExecutorPool;
///
/// ExecutorPool::builder()
///     .num_threads(4)
///     .before(|builder| {
///         builder.io_memory(65536);
///         builder.preemption_budget(64);
///     })
///     .thread_name("my-server")
///     .pin_to_cores(true)
///     .run(|thread_id| async move {
///         println!("Thread {thread_id} started");
///     })
///     .unwrap();
/// ```
#[must_use]
pub struct ExecutorPoolBuilder {
    num_threads: usize,
    before: Option<Arc<BeforeHook>>,
    thread_name: Option<String>,
    pin_to_cores: bool,
    shared_sqpoll: Option<rivio_uring::Sqpoll>,
}

impl ExecutorPoolBuilder {
    /// Sets the number of worker threads.
    ///
    /// Defaults to [`std::thread::available_parallelism`] (typically the number
    /// of logical CPUs).
    #[inline]
    pub fn num_threads(&mut self, n: usize) -> &mut Self {
        self.num_threads = n;
        self
    }

    /// Registers a hook called per thread with the thread-local
    /// [`ExecutorBuilder`] before the executor is created.
    ///
    /// Use this to configure per-executor settings such as I/O memory,
    /// ring size, flags, or preemption budget.
    ///
    /// # Example
    ///
    /// ```
    /// use rivio::executor::ExecutorPool;
    ///
    /// ExecutorPool::builder()
    ///     .num_threads(4)
    ///     .before(|builder| {
    ///         builder.io_memory(4 * 1024 * 1024);
    ///         builder.preemption_budget(64);
    ///     })
    ///     .run(|index| async move {
    ///         println!("Thread {index} running");
    ///     })
    ///     .unwrap();
    /// ```
    #[inline]
    pub fn before(
        &mut self,
        f: impl Fn(&mut ExecutorBuilder) + Send + Sync + 'static,
    ) -> &mut Self {
        self.before = Some(Arc::new(f));
        self
    }

    /// Sets the thread name prefix. Threads are named `"{prefix}-{index}"`.
    ///
    /// Defaults to `"rivio-worker"` (producing names like `"rivio-worker-0"`,
    /// `"rivio-worker-1"`, etc.).
    #[inline]
    pub fn thread_name(&mut self, prefix: impl Into<String>) -> &mut Self {
        self.thread_name = Some(prefix.into());
        self
    }

    /// Enables or disables CPU core pinning.
    ///
    /// When enabled, each thread is pinned to the CPU core matching its index
    /// (thread 0 → core 0, thread 1 → core 1, etc.) via `sched_setaffinity`.
    ///
    /// If pinning fails for a thread (e.g., the core index exceeds available
    /// cores), a warning is logged and execution continues.
    #[inline]
    pub fn pin_to_cores(&mut self, pin: bool) -> &mut Self {
        self.pin_to_cores = pin;
        self
    }

    /// Enables SQPOLL with a single shared kernel poll thread across all rings.
    ///
    /// The calling thread's ring is the leader; spawned threads attach to it
    /// via `IORING_SETUP_ATTACH_WQ`.
    #[inline]
    pub fn shared_sqpoll(&mut self, config: rivio_uring::Sqpoll) -> &mut Self {
        self.shared_sqpoll = Some(config);
        self
    }

    /// Runs the pool, blocking until all threads complete.
    ///
    /// The calling thread runs index 0.  Indices 1..N run on spawned threads.
    /// The closure `f` is called once per thread with its 0-based index and
    /// must return a future to execute on that thread's executor.
    ///
    /// When [`shared_sqpoll`](Self::shared_sqpoll) is set, the calling thread
    /// creates the leader ring and spawns followers that attach to it. The
    /// `thread::scope` guarantees followers exit before the leader ring drops.
    ///
    /// # Errors
    ///
    /// Returns an error if any thread panics or any executor encounters an
    /// I/O error.
    ///
    /// # Example
    ///
    /// ```
    /// use rivio::executor::ExecutorPool;
    ///
    /// ExecutorPool::builder()
    ///     .num_threads(2)
    ///     .run(|index| async move {
    ///         println!("Hello from thread {index}");
    ///     })
    ///     .unwrap();
    /// ```
    pub fn run<F, Fut>(&mut self, f: F) -> std::result::Result<(), Report<[Error]>>
    where
        F: Fn(usize) -> Fut + Sync,
        Fut: Future<Output = ()>,
    {
        let num_threads = self.num_threads;
        let prefix = self
            .thread_name
            .take()
            .unwrap_or_else(|| "rivio-worker".into());
        let before = self.before.take();
        let shared_sqpoll = self.shared_sqpoll.take();
        let pin = self.pin_to_cores;

        tracing::info!(num_threads, "Running executor pool");

        if num_threads == 0 {
            return Ok(());
        }

        // Build leader executor on calling thread (index 0).
        if pin {
            pin_to_core(0);
        }
        let mut builder = Executor::builder();
        if let Some(ref before) = before {
            before(&mut builder);
        }
        if let Some(ref config) = shared_sqpoll {
            builder.sqpoll(config);
        }
        let executor = builder.build().map_err(Report::expand)?;
        let leader_fd = executor.ring_fd();

        // Spawn N-1 follower threads via thread::scope.
        // The scope guarantees all followers exit before this function returns,
        // so the leader executor (and its ring fd) outlives all followers.
        let errors: Option<Report<[Error]>> = thread::scope(|scope| {
            let mut handles = Vec::with_capacity(num_threads - 1);

            for index in 1..num_threads {
                let thread_name = format!("{prefix}-{index}");
                let before = &before;
                let shared_sqpoll = &shared_sqpoll;
                let f = &f;

                let handle =
                    thread::Builder::new()
                        .name(thread_name)
                        .spawn_scoped(scope, move || {
                            if pin {
                                pin_to_core(index);
                            }

                            let mut builder = Executor::builder();
                            if let Some(before) = before {
                                before(&mut builder);
                            }
                            if shared_sqpoll.is_some() {
                                builder.sqpoll_attach(leader_fd);
                            }
                            let executor = builder.build()?;

                            executor.block_on(f(index))
                        });

                match handle {
                    Ok(h) => handles.push(h),
                    Err(e) => {
                        handles.push(
                            scope.spawn(move || Err(Report::new(e).change_context(Error::IO))),
                        );
                    }
                }
            }

            // Run leader on calling thread.
            let leader_result = executor.block_on(f(0));

            // Collect results from followers (scope joins them on exit).
            let results =
                std::iter::once(leader_result).chain(handles.into_iter().map(|h| match h.join() {
                    Ok(result) => result,
                    Err(panic_payload) => Err(Report::new(Error::ThreadPanicked(
                        std::sync::Mutex::new(Some(panic_payload)),
                    ))),
                }));

            results.filter_map(Result::err).collect()
        });

        match errors {
            Some(report) => Err(report),
            None => Ok(()),
        }
    }
}

/// Pins the calling thread to the specified CPU core.
///
/// Logs a warning if the pinning fails (e.g., invalid core index or
/// insufficient permissions) but does not abort.
fn pin_to_core(core: usize) {
    // SAFETY: `cpu_set_t` is a plain-old-data type; zeroing produces a valid empty set.
    // `CPU_SET` and `sched_setaffinity` are standard POSIX interfaces.
    unsafe {
        let mut cpu_set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(core, &mut cpu_set);
        let ret = libc::sched_setaffinity(
            0,
            std::mem::size_of::<libc::cpu_set_t>(),
            std::ptr::addr_of!(cpu_set),
        );
        if ret != 0 {
            let err = std::io::Error::last_os_error();
            tracing::warn!(core, "Failed to pin thread to core: {err}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_builder_defaults() {
        let builder = ExecutorPool::builder();
        assert!(
            builder.num_threads > 0,
            "num_threads must default to at least 1"
        );
        assert!(!builder.pin_to_cores, "pin_to_cores must default to false");
        assert!(builder.before.is_none(), "before hook must default to None");
        assert!(
            builder.thread_name.is_none(),
            "thread_name must default to None"
        );
        assert!(
            builder.shared_sqpoll.is_none(),
            "shared_sqpoll must default to None"
        );
    }

    #[test_log::test]
    fn test_pool_zero_threads() {
        ExecutorPool::builder()
            .num_threads(0)
            .run(|_| async {})
            .unwrap();
    }
}
