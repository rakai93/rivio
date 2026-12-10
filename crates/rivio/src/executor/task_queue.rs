//! Task queue types for weighted fair scheduling.
//!
//! A [`TaskQueue`] is a named group of tasks that share a scheduling weight.
//! The executor polls groups with lower virtual runtime first, giving
//! higher-share groups lower scheduling latency.
//!
//! When no task queues are created, the executor uses its flat bitmap path
//! with zero additional overhead.

use std::{fmt, future::Future, rc::Rc, time::Duration};

use static_assertions::assert_not_impl_any;

use super::{Shared, context, task::Task};

/// Compact identifier for a task group within the scheduler.
///
/// Indices are assigned sequentially starting at 0 (the default group).
/// The u16 width supports up to 65 536 groups per executor — far more
/// than any practical configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskQueueId(pub(crate) u16);

impl TaskQueueId {
    /// The default group that receives tasks spawned via `rivio::spawn()`.
    pub(crate) const DEFAULT: Self = Self(0);
}

/// Controls what happens to tasks in a queue when the executor shuts down.
///
/// By default, queues use [`OnExit::Join`] — their tasks keep `block_on` alive.
/// Use [`OnExit::Cancel`] for housekeeping work that should be cancelled when
/// all Join-queues are empty.
///
/// # Examples
///
/// ```
/// use rivio::executor::{TaskQueueConfig, OnExit};
///
/// let housekeeping = TaskQueueConfig::new("housekeeping")
///     .shares(50)
///     .on_exit(OnExit::Cancel);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnExit {
    /// Executor waits for all tasks in this queue to complete.
    /// This is the default — queues with `Join` keep `block_on` alive.
    #[default]
    Join,
    /// Executor cancels all tasks in this queue on shutdown.
    /// Shutdown occurs when all [`Join`](OnExit::Join) queues have no
    /// remaining tasks.
    Cancel,
}

/// Provides dynamic scheduling shares that can change at runtime.
///
/// Implementations return a share value (1–10000) that the scheduler uses
/// to weight vruntime accumulation. The [`adjustment_period`](Self::adjustment_period)
/// controls how often shares are recalculated — the scheduler will not call
/// [`shares`](Self::shares) more frequently than this interval.
///
/// # Examples
///
/// ```
/// use std::cell::Cell;
/// use std::time::Duration;
///
/// use rivio::executor::SharesProvider;
///
/// struct LoadAdaptive {
///     load: Cell<u32>,
/// }
///
/// impl SharesProvider for LoadAdaptive {
///     fn shares(&self) -> u32 {
///         // Scale shares proportional to load: more load → higher shares
///         (self.load.get() * 10).clamp(100, 5000)
///     }
///
///     fn adjustment_period(&self) -> Duration {
///         Duration::from_millis(50)
///     }
/// }
/// ```
pub trait SharesProvider {
    /// Returns the current share value (1–10000).
    fn shares(&self) -> u32;

    /// How often shares should be recalculated.
    fn adjustment_period(&self) -> Duration;
}

/// Scheduling weight: either a fixed value or a dynamic provider.
#[derive(Clone)]
pub(crate) enum Shares {
    /// A constant share weight that never changes.
    Static(u32),
    /// A provider queried periodically to obtain the current share weight.
    Dynamic(Rc<dyn SharesProvider>),
}

impl fmt::Debug for Shares {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Static(s) => f.debug_tuple("Static").field(s).finish(),
            Self::Dynamic(_) => f.debug_tuple("Dynamic").field(&"..").finish(),
        }
    }
}

/// Configuration for a task queue.
///
/// # Examples
///
/// ```
/// use rivio::executor::TaskQueueConfig;
///
/// let config = TaskQueueConfig::new("serving")
///     .shares(1000)
///     .preemption_budget(256);
/// ```
#[derive(Debug, Clone)]
pub struct TaskQueueConfig {
    pub(crate) name: &'static str,
    pub(crate) shares: Shares,
    pub(crate) preemption_budget: Option<u32>,
    pub(crate) on_exit: OnExit,
    pub(crate) latency_sensitive: bool,
}

impl TaskQueueConfig {
    /// Creates a new task queue configuration with the given name and default
    /// shares of 1000.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::executor::TaskQueueConfig;
    ///
    /// let config = TaskQueueConfig::new("background");
    /// ```
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            shares: Shares::Static(1000),
            preemption_budget: None,
            on_exit: OnExit::default(),
            latency_sensitive: false,
        }
    }

    /// Sets the scheduling weight for this queue.
    ///
    /// Higher shares mean the group accumulates virtual runtime more slowly,
    /// causing it to be selected first more often. Valid range: 1..=10000.
    ///
    /// # Panics
    ///
    /// Panics if `shares` is 0.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::executor::TaskQueueConfig;
    ///
    /// let config = TaskQueueConfig::new("background").shares(100);
    /// ```
    #[must_use]
    pub fn shares(mut self, shares: u32) -> Self {
        assert!(shares > 0, "shares must be at least 1");
        self.shares = Shares::Static(shares);
        self
    }

    /// Sets a dynamic shares provider for this queue.
    ///
    /// The provider's [`shares`](SharesProvider::shares) method is called at
    /// most once per [`adjustment_period`](SharesProvider::adjustment_period).
    /// Between adjustments, the last computed value is used for vruntime
    /// calculations.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::cell::Cell;
    /// use std::time::Duration;
    ///
    /// use rivio::executor::{SharesProvider, TaskQueueConfig};
    ///
    /// struct Adaptive(Cell<u32>);
    ///
    /// impl SharesProvider for Adaptive {
    ///     fn shares(&self) -> u32 {
    ///         self.0.get().clamp(100, 5000)
    ///     }
    ///     fn adjustment_period(&self) -> Duration {
    ///         Duration::from_millis(10)
    ///     }
    /// }
    ///
    /// let config = TaskQueueConfig::new("adaptive")
    ///     .dynamic_shares(Adaptive(Cell::new(500)));
    /// ```
    #[must_use]
    pub fn dynamic_shares(mut self, provider: impl SharesProvider + 'static) -> Self {
        self.shares = Shares::Dynamic(Rc::new(provider));
        self
    }

    /// Overrides the per-task preemption budget for this queue.
    ///
    /// If not set, the executor-wide budget applies.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::executor::TaskQueueConfig;
    ///
    /// let config = TaskQueueConfig::new("serving").preemption_budget(256);
    /// ```
    #[must_use]
    pub fn preemption_budget(mut self, budget: u32) -> Self {
        self.preemption_budget = Some(budget);
        self
    }

    /// Sets the exit behavior for this queue.
    ///
    /// - [`OnExit::Join`] (default): tasks keep `block_on` alive.
    /// - [`OnExit::Cancel`]: tasks are cancelled when all Join-queues are empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::executor::{TaskQueueConfig, OnExit};
    ///
    /// let config = TaskQueueConfig::new("housekeeping")
    ///     .on_exit(OnExit::Cancel);
    /// ```
    #[must_use]
    pub fn on_exit(mut self, on_exit: OnExit) -> Self {
        self.on_exit = on_exit;
        self
    }

    /// Marks this queue as latency-sensitive.
    ///
    /// Latency-sensitive queues are always drained before non-sensitive queues,
    /// regardless of vruntime ordering. This guarantees minimal scheduling delay
    /// for priority work like health checks and request serving.
    ///
    /// When multiple latency-sensitive queues have ready tasks, they are ordered
    /// by vruntime among themselves (higher shares → polled first).
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio::executor::TaskQueueConfig;
    ///
    /// let config = TaskQueueConfig::new("serving")
    ///     .shares(500)
    ///     .latency_sensitive(true);
    /// ```
    #[must_use]
    pub fn latency_sensitive(mut self, enabled: bool) -> Self {
        self.latency_sensitive = enabled;
        self
    }
}

/// A handle to a task queue in the executor.
///
/// Tasks spawned via [`TaskQueue::spawn`] are assigned to this queue's
/// scheduling group.
///
/// # Examples
///
/// ```no_run
/// # use rivio::executor::{Executor, TaskQueueConfig};
/// let executor = Executor::new().unwrap();
/// let background = executor.create_task_queue(
///     TaskQueueConfig::new("background").shares(100)
/// );
///
/// executor.block_on(async {
///     background.spawn(async { /* low-priority work */ });
/// }).unwrap();
/// ```
pub struct TaskQueue {
    id: TaskQueueId,
    shared: Rc<Shared>,
}

assert_not_impl_any!(TaskQueue: Send, Sync);

impl TaskQueue {
    pub(super) fn new(id: TaskQueueId, shared: Rc<Shared>) -> Self {
        Self { id, shared }
    }

    /// Returns this queue's identifier.
    #[inline]
    pub fn id(&self) -> TaskQueueId {
        self.id
    }

    /// Spawns a future into this task queue.
    ///
    /// The task is scheduled with this queue's share weight and preemption
    /// budget. Whether the task keeps `block_on` alive depends on the queue's
    /// [`OnExit`] configuration.
    ///
    /// # Panics
    ///
    /// Panics if called outside of an executor context.
    #[inline]
    pub fn spawn<F: Future + 'static>(
        &self,
        future: F,
    ) -> super::task::TaskHandle<'static, F::Output> {
        let mut internal = self.shared.internal.borrow_mut();
        let session_key = context::current_session_key();
        let notifier = internal.notifier.clone();

        let (task, handle) = Task::new_pair(future, notifier, session_key);
        tracing::trace!(?task, queue = self.id.0, "Spawned task into queue");
        internal.staged_tasks.push((task.into_arc(), Some(self.id)));

        handle
    }
}

impl Clone for TaskQueue {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            shared: self.shared.clone(),
        }
    }
}

impl fmt::Debug for TaskQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskQueue")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FixedProvider;

    impl SharesProvider for FixedProvider {
        fn shares(&self) -> u32 {
            750
        }
        fn adjustment_period(&self) -> Duration {
            Duration::from_millis(10)
        }
    }

    #[test_log::test]
    fn test_config_default_shares() {
        let config = TaskQueueConfig::new("test");
        assert!(matches!(config.shares, Shares::Static(1000)));
        assert_eq!(config.name, "test");
        assert_eq!(config.preemption_budget, None);
    }

    #[test_log::test]
    fn test_config_custom_shares() {
        let config = TaskQueueConfig::new("serving").shares(500);
        assert!(matches!(config.shares, Shares::Static(500)));
    }

    #[test_log::test]
    fn test_config_preemption_budget() {
        let config = TaskQueueConfig::new("serving").preemption_budget(256);
        assert_eq!(config.preemption_budget, Some(256));
    }

    #[test_log::test]
    #[should_panic(expected = "shares must be at least 1")]
    fn test_config_zero_shares_panics() {
        let _ = TaskQueueConfig::new("bad").shares(0);
    }

    #[test_log::test]
    fn test_config_max_shares() {
        let config = TaskQueueConfig::new("max").shares(10000);
        assert!(matches!(config.shares, Shares::Static(10000)));
    }

    #[test_log::test]
    fn test_config_builder_chaining() {
        let config = TaskQueueConfig::new("chain")
            .shares(200)
            .preemption_budget(128);
        assert_eq!(config.name, "chain");
        assert!(matches!(config.shares, Shares::Static(200)));
        assert_eq!(config.preemption_budget, Some(128));
    }

    #[test_log::test]
    fn test_task_queue_id_default() {
        assert_eq!(TaskQueueId::DEFAULT, TaskQueueId(0));
    }

    #[test_log::test]
    fn test_config_latency_sensitive() {
        let config = TaskQueueConfig::new("serving").latency_sensitive(true);
        assert!(config.latency_sensitive, "must be true when set");

        let config = TaskQueueConfig::new("bg").latency_sensitive(false);
        assert!(
            !config.latency_sensitive,
            "must be false when explicitly disabled"
        );

        // Default is false
        let config = TaskQueueConfig::new("default");
        assert!(!config.latency_sensitive, "default must be false");
    }

    #[test_log::test]
    fn test_config_dynamic_shares() {
        let config = TaskQueueConfig::new("adaptive").dynamic_shares(FixedProvider);
        assert!(matches!(config.shares, Shares::Dynamic(_)));
    }
}
