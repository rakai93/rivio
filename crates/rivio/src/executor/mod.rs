//! Thread-local asynchronous executor powered by `io_uring`.
//!
//! Each OS thread that wants to run async tasks creates its own [`Executor`].
//! The executor owns a single `io_uring` ring, a file descriptor table, and all
//! state needed to drive futures to completion via [`Executor::block_on`].
//!
//! # Thread-per-core model
//!
//! The executor is intentionally `!Send` and `!Sync` (through [`Rc`]). All tasks
//! spawned into it run on the same thread, and I/O completions are delivered on
//! that same thread. Cross-thread wakeups are handled via a dedicated notifier
//! system.
//!
//! # Cloning
//!
//! [`Executor`] is cheaply cloneable — each clone is a reference-counted handle
//! to the same underlying state, not a new executor.

pub(crate) mod context;
mod group_scheduler;
pub(crate) mod notifier;
pub(crate) mod pool;
pub(crate) mod task;
mod task_queue;
mod task_scheduler;

pub use self::pool::{ExecutorPool, ExecutorPoolBuilder};
pub use self::task::TaskHandle;
pub use self::task_queue::{OnExit, SharesProvider, TaskQueue, TaskQueueConfig, TaskQueueId};

use std::{
    cell::Cell,
    fmt,
    future::Future,
    os::fd::RawFd,
    pin::Pin,
    rc::{Rc, Weak},
    sync::Arc,
    task::Waker,
};

use bitflags::bitflags;
use error_stack::{Report, ResultExt};
use rivio_uring::{
    OpKey, UringBuilder,
    fd::Fd,
    memory::{StableRawSlice, registered_slice::RegisteredSlice},
    op::{Close, KernelResidual, Madvise, MadviseAdvice, Op, StoresOp},
    probe::Probe,
    utils::{Mut, MutCell},
};
use smallvec::SmallVec;

#[cfg(not(test))]
use rivio_uring::op::CheckedOpWrapper;

use crate::{
    Error, Result, budget,
    fd_table::{CloseResult, FdSlot, FdTable},
    memory::{ProvidedBufferGroups, aligned::Aligned, allocator::Allocator},
};

use self::{
    notifier::{Notifier, NotifierHandle},
    task::{Task, TaskRefView},
    task_scheduler::TaskScheduler,
};

#[cfg(not(test))]
pub(crate) type Uring = rivio_uring::Uring;
#[cfg(test)]
pub(crate) type Uring = crate::utils::tests::TestUring;

/// Default number of spin iterations before blocking in `poll_wait`.
pub const DEFAULT_SPIN_BEFORE_WAIT: u32 = 32;

/// Builder object for a rivio [`Executor`].
pub struct ExecutorBuilder {
    uring_builder: UringBuilder<Uring>,
    io_memory: Option<usize>,
    flags: ExecutorFlags,
    preemption_budget: Option<u32>,
    spin_before_wait: u32,
}

impl Default for ExecutorBuilder {
    #[inline]
    fn default() -> Self {
        Self {
            uring_builder: UringBuilder::default(),
            io_memory: None,
            flags: ExecutorFlags::default(),
            preemption_budget: None,
            spin_before_wait: DEFAULT_SPIN_BEFORE_WAIT,
        }
    }
}

bitflags! {
    /// Configuration flags for a rivio [`Executor`].
    #[derive(Debug, Clone, Copy)]
    pub struct ExecutorFlags: u32 {
        /// Await all I/O operations before exiting [`Executor::block_on`].
        ///
        /// This option is enabled by default as it allows operations and higher-lever futures
        /// to gracefully shutdown or cancel upon exit.
        const AWAIT_IO = 1 << 0;

        /// Do not execute an initial probe to check the kernel's capabilities.
        ///
        /// If this option is set, [`Executor::probe_mut`] will return [`None`].
        const NO_PROBE = 1 << 1;
    }
}

impl Default for ExecutorFlags {
    #[cfg(not(test))]
    #[inline]
    fn default() -> Self {
        Self::AWAIT_IO
    }

    #[cfg(test)]
    #[inline]
    fn default() -> Self {
        Self::AWAIT_IO | Self::NO_PROBE
    }
}

impl fmt::Display for ExecutorFlags {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for (name, _) in self.iter_names() {
            if !first {
                f.write_str(" | ")?;
            }
            f.write_str(name)?;
            first = false;
        }
        if first {
            f.write_str("<none>")?;
        }
        Ok(())
    }
}

impl ExecutorBuilder {
    /// Calls the provided close to modify the inner [`UringBuilder`]
    /// that can be used to further configure the underlying ``io_uring`` ring.
    #[inline]
    #[allow(private_interfaces, private_bounds)] // In test mode, Uring = TestUring which is pub(crate)
    pub fn with_uring_builder(&mut self, f: impl FnOnce(&mut UringBuilder<Uring>)) -> &mut Self {
        f(&mut self.uring_builder);
        self
    }

    /// Sets the amount of I/O memory to register with the kernel.
    ///
    /// rivio allocates page-aligned memory, registers it with the ``io_uring`` ring
    /// and if possible advises the kernel to enable transparent huge pages for this memory region.
    ///
    /// Other APIs like [`alloc_io_buffer`] will first attempt to allocate a memory chunk
    /// within registered I/O memory before falling back to an on-demand heap allocation.
    ///
    /// Larger values might speed up I/O operations, but will also increase memory usage.
    ///
    /// Note that the current environment must be configured with enough [locked-in-memory address space]
    /// when I/O memory is allocated and properly registered.
    ///
    /// [`alloc_io_buffer`]: crate::fs::File::alloc_io_buffer
    /// [locked-in-memory address space]: https://www.man7.org/linux/man-pages/man5/limits.conf.5.html
    #[inline]
    pub fn io_memory(&mut self, io_memory: usize) -> &mut Self {
        self.io_memory = Some(io_memory);
        self
    }

    /// Enables SQPOLL mode for the underlying `io_uring` ring.
    ///
    /// In SQPOLL mode a dedicated kernel thread polls the submission queue,
    /// eliminating syscalls on the submission path under sustained load.
    ///
    /// See [`rivio_uring::Sqpoll`] for configuration details and privilege
    /// requirements.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use rivio::prelude::*;
    /// use rivio_uring::Sqpoll;
    ///
    /// # fn main() -> rivio::Result<()> {
    /// let executor = Executor::builder()
    ///     .sqpoll(&Sqpoll::new(Duration::from_millis(1000)))
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    #[inline]
    pub fn sqpoll(&mut self, config: &rivio_uring::Sqpoll) -> &mut Self {
        self.uring_builder.sqpoll(config);
        self
    }

    /// Enables SQPOLL mode by attaching to an existing ring's kernel poll thread.
    ///
    /// See [`rivio_uring::UringBuilder::sqpoll_attach`] for details.
    #[inline]
    pub fn sqpoll_attach(&mut self, leader_ring_fd: i32) -> &mut Self {
        self.uring_builder.sqpoll_attach(leader_ring_fd);
        self
    }

    /// Sets flags to configure the executor's behavior.
    #[inline]
    pub fn flags(&mut self, flags: ExecutorFlags) -> &mut Self {
        self.flags = flags;
        self
    }

    /// Sets the cooperative preemption budget per task poll cycle.
    ///
    /// A task that performs more than `budget` I/O operations in a single
    /// poll cycle is forced to yield, preventing starvation of other tasks.
    ///
    /// The default value is [`DEFAULT_PREEMPTION_BUDGET`](budget::DEFAULT_PREEMPTION_BUDGET) (128).
    #[inline]
    pub fn preemption_budget(&mut self, budget: u32) -> &mut Self {
        self.preemption_budget = Some(budget);
        self
    }

    /// Sets the number of spin iterations before blocking in `poll_wait`.
    ///
    /// When the executor finds no ready tasks, it spin-polls the `io_uring`
    /// completion queue for up to this many iterations before falling into the
    /// blocking `poll_wait()` syscall. Each iteration reads the kernel-mapped
    /// CQ tail pointer without issuing a syscall.
    ///
    /// Set to `0` to disable spinning entirely (immediate blocking).
    /// The default is [`DEFAULT_SPIN_BEFORE_WAIT`] (32).
    #[inline]
    pub fn spin_before_wait(&mut self, iterations: u32) -> &mut Self {
        self.spin_before_wait = iterations;
        self
    }

    /// Creates a new executor using the configuration values from this object.
    ///
    /// # Errors
    ///
    /// If the executor could not be built using our configuration values.
    ///
    /// # Panics
    ///
    /// If the configured I/O memory size exceeds `u32::MAX` bytes (~4 GiB).
    pub fn build(&mut self) -> Result<Executor> {
        let mut io_memory_buffer = None;
        #[cfg(not(test))]
        let mut io_memory_region = None;
        if let Some(io_memory) = self.io_memory {
            let alloc = Aligned::new_page_aligned(io_memory).change_context(Error::Unaligned)?;
            // Capture stable pointer before moving `alloc` into the registered slice.
            // The pointer remains valid because Aligned's heap allocation never moves.
            #[cfg(not(test))]
            {
                io_memory_region = Some((
                    alloc.get_pinned_slice().as_ptr().cast::<u8>().cast_mut(),
                    alloc.get_pinned_slice().len(),
                ));
            }
            io_memory_buffer = Some(
                Allocator::new(
                    self.uring_builder.register_buffer(alloc),
                    crate::memory::io::IoRequirements::default(),
                )
                .map_err(|e| Report::new(e))
                .change_context(Error::IO)?,
            );
        }

        let mut ring = self.uring_builder.build().change_context(Error::IO)?;
        let probe = if self.flags.contains(ExecutorFlags::NO_PROBE) {
            None
        } else {
            Some(MutCell::new(ring.probe().change_context(Error::IO)?))
        };

        // Advise the kernel to back I/O memory with transparent huge pages.
        // Fire-and-forget: the op is detached into the ring slab so it stays
        // alive until the CQE arrives. The result is discarded.
        #[cfg(not(test))]
        if let Some((ptr, len)) = io_memory_region {
            let addr = std::ptr::NonNull::new(ptr).expect("Aligned allocation is non-null");
            let len = u32::try_from(len).expect("I/O memory size exceeds u32::MAX");
            // SAFETY: `ptr` and `len` were captured from a valid Aligned allocation
            // that implements StableRawSlice. The memory is still alive (owned by
            // `io_memory_buffer`) and will remain stable for the executor's lifetime.
            let mut madvise_op = Box::pin(CheckedOpWrapper::new(unsafe {
                Madvise::from_raw(addr, len, MadviseAdvice::Hugepage)
            }));
            let noop_waker = Waker::noop();
            // SAFETY: madvise_op is Pin<Box<...>>, so the pointer is heap-stable.
            // The pointer remains valid because we immediately detach_slot below,
            // transferring ownership of the Box to the slab.
            let op_ptr: *mut dyn Op =
                unsafe { &raw mut *madvise_op.as_mut().get_unchecked_mut() as *mut dyn Op };
            // SAFETY: op_ptr is valid and pinned (see above).
            if let Ok(index) = unsafe { ring.enqueue(op_ptr, noop_waker) } {
                // SAFETY: `index` was just returned by enqueue — slot is live.
                unsafe { ring.detach_slot(index, madvise_op) };
            }
        }

        let flags = self.flags;
        tracing::info!(io_memory = self.io_memory, %flags, "Executor built");
        Ok(Executor {
            shared: Rc::new(Shared {
                flags,
                preemption_budget: self
                    .preemption_budget
                    .unwrap_or(budget::DEFAULT_PREEMPTION_BUDGET),
                spin_before_wait: self.spin_before_wait,
                probe,
                io_memory_buffer,
                provided_buffer_groups: MutCell::new(ProvidedBufferGroups::new()),
                fd_table: MutCell::new(FdTable::new()),
                internal: MutCell::new(Internal {
                    ring,
                    staged_tasks: Vec::new(),
                    notifier: NotifierHandle::default(),
                }),
                deferred_cancellations: MutCell::new(Vec::new()),
                task_queues: MutCell::new(Vec::new()),
                queues_dirty: Cell::new(false),
                background_queue_id: Cell::new(None),
            }),
        })
    }
}

/// A thread-local asynchronous runtime executor powered by ``io_uring``.
///
/// An executor is cheaply clonable as it holds its shared data in a reference-counted smart-pointer.
#[derive(Debug, Clone)]
pub struct Executor {
    shared: Rc<Shared>,
}

/// Reference-counted state shared among all clones of the same [`Executor`].
///
/// Holds the ring, memory resources, and task infrastructure. Wrapped in an
/// [`Rc`] so that cloning an [`Executor`] is a pointer copy rather than a deep copy.
#[derive(derive_more::Debug)]
struct Shared {
    flags: ExecutorFlags,
    preemption_budget: u32,
    spin_before_wait: u32,
    #[debug(skip)]
    probe: Option<MutCell<Probe>>,
    #[debug(skip)]
    io_memory_buffer: Option<Allocator<RegisteredSlice<Aligned>>>,
    #[debug(skip)]
    provided_buffer_groups: MutCell<ProvidedBufferGroups>,
    #[debug(skip)]
    fd_table: MutCell<FdTable>,
    internal: MutCell<Internal>,
    /// Cancellations deferred from Drop impls that fire while `internal` is borrowed.
    /// Drained by the executor after each I/O poll cycle.
    #[debug(skip)]
    deferred_cancellations: MutCell<Vec<(OpKey, KernelResidual)>>,
    /// Task queue configurations registered via `create_task_queue`.
    /// Consumed by `block_on` to activate the group scheduler.
    #[debug(skip)]
    task_queues: MutCell<Vec<task_queue::TaskQueueConfig>>,
    /// Set when `create_task_queue()` or `spawn_background()` adds a new queue
    /// config. Checked by `block_on` to avoid borrowing `task_queues` on every
    /// Phase 1 iteration.
    queues_dirty: Cell<bool>,
    /// Queue ID for the default Cancel-queue created by `spawn_background()`.
    /// Lazily created on first use.
    #[debug(skip)]
    background_queue_id: Cell<Option<TaskQueueId>>,
}

/// Mutable executor state that requires exclusive access during I/O cycles.
///
/// Separated from [`Shared`] so that the borrow checker can enforce that the
/// ring is not accessed while other shared state is held.
#[derive(derive_more::Debug)]
struct Internal {
    ring: Uring,
    #[debug(skip)]
    staged_tasks: Vec<(Arc<dyn TaskRefView>, Option<TaskQueueId>)>,
    notifier: NotifierHandle,
}

impl Executor {
    /// Creates a new executor using default configuration values.
    ///
    /// # Errors
    ///
    /// If the executor could not be built using the default configuration values.
    #[inline]
    pub fn new() -> Result<Self> {
        Self::builder().build()
    }

    /// Creates a builder instance that can be used to create an executor
    /// using specific configuration values.
    #[inline]
    pub fn builder() -> ExecutorBuilder {
        ExecutorBuilder::default()
    }

    /// Returns a handle to the thread's currently entered executor, if any.
    #[inline]
    #[must_use]
    pub fn current() -> Option<Self> {
        context::current()
    }

    /// Returns a weak copy of this executor.
    #[inline]
    pub(crate) fn downgrade(&self) -> WeakExecutor {
        WeakExecutor {
            shared: Rc::downgrade(&self.shared),
        }
    }

    /// Returns a borrowed mutable reference to the inner [`Uring`].
    ///
    /// Callers should not hold this borrow for a longer time or call any method
    /// on this executor while it is held to avoid borrowing issues.
    #[cfg(feature = "testing")]
    #[allow(private_interfaces)] // Uring = TestUring in test mode (pub(crate))
    pub fn uring_mut(&self) -> Mut<'_, Uring> {
        let internal = self.shared.internal.borrow_mut();
        Mut::map(internal, |internal| &mut internal.ring)
    }

    /// Returns a borrowed mutable reference to a [`Probe`] object that can be queried for capabilities.
    ///
    /// If the executor was built with [`ExecutorFlags::NO_PROBE`], this will return [`None`].
    ///
    /// Callers should not hold this borrow for a longer time or call any method
    /// on this executor while it is held to avoid borrowing issues.
    #[inline]
    pub fn probe_mut(&self) -> Option<Mut<'_, Probe>> {
        self.shared.probe.as_ref().map(MutCell::borrow_mut)
    }

    /// Returns the file descriptor of this executor's `io_uring` ring.
    #[inline]
    pub fn ring_fd(&self) -> i32 {
        self.shared.internal.borrow_mut().ring.ring_fd()
    }

    /// Returns a borrowed mutable reference to a [`ProvidedBufferGroups`] object that can be used
    /// to allocate new groups for usage in this executor.
    ///
    /// Callers should not hold this borrow for a longer time or call any method
    /// on this executor while it is held to avoid borrowing issues.
    #[inline]
    pub fn provided_buffer_groups_mut(&self) -> Mut<'_, ProvidedBufferGroups> {
        self.shared.provided_buffer_groups.borrow_mut()
    }

    /// Advises the kernel about expected access patterns for a memory region.
    ///
    /// This submits an asynchronous `IORING_OP_MADVISE` operation via `io_uring`.
    /// The future resolves once the kernel has processed the advice.
    ///
    /// Common use cases include enabling transparent huge pages
    /// ([`MadviseAdvice::Hugepage`]) or prefaulting page tables
    /// ([`MadviseAdvice::PopulateWrite`]).
    #[inline]
    pub fn madvise(
        &self,
        slice: &impl StableRawSlice,
        advice: MadviseAdvice,
    ) -> crate::op_future::OpFuture<Madvise> {
        crate::op_future::OpFuture::new(self.clone(), Madvise::new(slice, advice))
    }

    /// Spawns a new future into this executor.
    #[inline]
    pub fn spawn<F: Future + 'static>(&self, future: F) -> TaskHandle<'static, F::Output> {
        let mut internal = self.shared.internal.borrow_mut();
        let session_key = context::current_session_key();

        let (task, handle) = Task::new_pair(future, internal.notifier.clone(), session_key);
        tracing::trace!(?task, "Spawned new task");
        internal.staged_tasks.push((task.into_arc(), None));

        handle
    }

    /// Spawns a new non-`'static` future into this executor.
    ///
    /// # Safety
    ///
    /// The caller has to ensure that the referenced scope outlives the future,
    /// e.g. the handle must be joined before the referenced data goes out of scope.
    /// Alternatively, the future itself can notify a caller system that it is completed
    /// in which case the handle does not need to be joined.
    ///
    /// Cancelling the handle is not sufficient as the future object is still alive until
    /// the next executor poll cycle.
    #[inline]
    pub unsafe fn spawn_scoped<'a, F: Future + 'a>(&self, future: F) -> TaskHandle<'a, F::Output> {
        let mut internal = self.shared.internal.borrow_mut();
        let session_key = context::current_session_key();

        let (task, handle) = Task::new_pair(future, internal.notifier.clone(), session_key);

        // SAFETY: The caller guarantees that referenced data outlives the future,
        // so transmuting the future to 'static here is safe
        let task =
            unsafe { std::mem::transmute::<task::TaskRef<'a>, task::TaskRef<'static>>(task) };
        tracing::trace!(?task, "Spawned new task");
        internal.staged_tasks.push((task.into_arc(), None));

        handle
    }

    /// Creates a task queue with the given configuration.
    ///
    /// Tasks spawned into the returned [`TaskQueue`] are scheduled according to
    /// the queue's share weight.
    #[allow(clippy::cast_possible_truncation)] // number of queues never exceeds u16::MAX
    pub fn create_task_queue(&self, config: TaskQueueConfig) -> TaskQueue {
        let mut queues = self.shared.task_queues.borrow_mut();
        // +1 because index 0 is the default group (created internally)
        let id = TaskQueueId((queues.len() + 1) as u16);
        queues.push(config);
        self.shared.queues_dirty.set(true);
        TaskQueue::new(id, self.shared.clone())
    }

    /// Spawns a background task into this executor.
    ///
    /// Background tasks run concurrently with regular (foreground) tasks but do
    /// not prevent [`block_on`](Self::block_on) from returning. When all
    /// foreground tasks complete, background tasks are automatically cancelled.
    ///
    /// This is convenience sugar for spawning into a default
    /// [`OnExit::Cancel`] queue.
    ///
    /// Use this for housekeeping work that should run for the lifetime of the
    /// executor but must not keep it alive — for example cache eviction,
    /// periodic metrics flushing, or heartbeat timers.
    ///
    /// The returned [`TaskHandle`] behaves identically to one from [`spawn`](Self::spawn):
    /// it can be awaited, detached, or cancelled.
    #[inline]
    pub fn spawn_background<F: Future + 'static>(
        &self,
        future: F,
    ) -> TaskHandle<'static, F::Output> {
        let queue_id = self.ensure_background_queue();

        let mut internal = self.shared.internal.borrow_mut();
        let session_key = context::current_session_key();

        let (task, handle) = Task::new_pair(future, internal.notifier.clone(), session_key);
        tracing::trace!(?task, "Spawned new background task");
        internal
            .staged_tasks
            .push((task.into_arc(), Some(queue_id)));

        handle
    }

    /// Returns the background queue ID, creating the queue lazily if needed.
    #[allow(clippy::cast_possible_truncation)] // number of queues never exceeds u16::MAX
    fn ensure_background_queue(&self) -> TaskQueueId {
        if let Some(id) = self.shared.background_queue_id.get() {
            return id;
        }
        let mut queues = self.shared.task_queues.borrow_mut();
        // +1 because index 0 is the default group (created internally)
        let id = TaskQueueId((queues.len() + 1) as u16);
        queues.push(
            task_queue::TaskQueueConfig::new("background").on_exit(task_queue::OnExit::Cancel),
        );
        self.shared.queues_dirty.set(true);
        self.shared.background_queue_id.set(Some(id));
        id
    }

    /// Enqueues an operation at this executor's ``io_uring`` ring.
    ///
    /// Returns the slab index assigned to the operation, which can be used for
    /// cancellation via [`cancel_slot`](Self::cancel_slot) or waker updates via
    /// [`set_waker`](Self::set_waker).
    ///
    /// # Safety
    ///
    /// `op` must point to a pinned, valid operation that will not be moved or dropped
    /// until the CQE is processed or the slot is cancelled.
    #[inline]
    pub(crate) unsafe fn enqueue_op(&self, op: *mut dyn Op, waker: &Waker) -> Result<OpKey> {
        let mut internal = self.shared.internal.borrow_mut();
        // SAFETY: Caller guarantees the op pointer is valid and pinned.
        unsafe { internal.ring.enqueue(op, waker) }.change_context(Error::IO)
    }

    /// Enqueues a chain of linked operations at this executor's `io_uring` ring.
    ///
    /// The operations are submitted with [`SqeFlags::IO_LINK`] ensuring the kernel
    /// executes them in order. See [`rivio_uring::Uring::enqueue_linked`] for details.
    ///
    /// # Safety
    ///
    /// All pointers must remain valid and pinned until their CQEs are processed
    /// or their slots are cancelled.
    #[inline]
    pub(crate) unsafe fn enqueue_linked(
        &self,
        ops: &[*mut dyn Op],
        waker: &Waker,
    ) -> Result<SmallVec<OpKey, 3>> {
        let mut internal = self.shared.internal.borrow_mut();
        // SAFETY: Caller guarantees all op pointers are valid and pinned.
        unsafe { internal.ring.enqueue_linked(ops, waker) }.change_context(Error::IO)
    }

    /// Updates the stored waker for an in-flight operation slot.
    ///
    /// Uses `will_wake()` internally to avoid unnecessary clones when the waker
    /// hasn't changed.
    #[inline]
    pub(crate) fn set_waker(&self, key: OpKey, waker: &Waker) {
        let mut internal = self.shared.internal.borrow_mut();
        // SAFETY: `key` was returned by our own enqueue and the slot is still live
        // (caller is in Submitted state).
        unsafe { internal.ring.set_waker(key, waker) };
    }

    /// Transitions an active operation slot to a cancelled tombstone.
    ///
    /// The residual keeps kernel-referenced memory alive until the CQE arrives.
    /// The caller is responsible for dropping the operation in place.
    ///
    /// If the executor's internal state is currently borrowed (e.g., this is called
    /// from a Drop impl during a poll cycle), the cancellation is deferred and
    /// processed after the current poll completes.
    #[inline]
    pub(crate) fn cancel_slot(&self, key: OpKey, residual: KernelResidual) {
        if let Some(mut internal) = self.shared.internal.try_borrow_mut() {
            // SAFETY: `key` was returned by our own enqueue and the slot is still
            // live (caller is in Submitted state, transitioning to cancelled).
            unsafe { internal.ring.cancel_slot(key, residual) };
        } else {
            self.shared
                .deferred_cancellations
                .borrow_mut()
                .push((key, residual));
        }
    }

    /// Drains any cancellations that were deferred during the previous poll cycle.
    ///
    /// Called after `internal` is released so the ring can be safely borrowed.
    #[allow(clippy::inline_always)] // profiled hot path: called after every poll cycle
    #[inline(always)]
    fn drain_deferred_cancellations(&self) {
        let mut deferred = self.shared.deferred_cancellations.borrow_mut();
        if deferred.is_empty() {
            return;
        }
        self.drain_deferred_cancellations_slow(&mut deferred);
    }

    #[inline(never)]
    fn drain_deferred_cancellations_slow(&self, deferred: &mut Vec<(OpKey, KernelResidual)>) {
        let mut internal = self.shared.internal.borrow_mut();
        for (key, residual) in deferred.drain(..) {
            // SAFETY: keys were returned by our own enqueue and slots are
            // still live (cancellation was deferred, not yet processed).
            unsafe { internal.ring.cancel_slot(key, residual) };
        }
    }

    /// Transitions an active slot to a detached slot, transferring operation
    /// ownership to the ring's slab via a pinned heap allocation.
    #[inline]
    pub(crate) fn detach_slot(&self, key: OpKey, op: Pin<Box<dyn StoresOp>>) {
        let mut internal = self.shared.internal.borrow_mut();
        // SAFETY: `key` was returned by our own enqueue and the slot is still
        // live (caller is in Submitted state, transitioning to detached).
        unsafe { internal.ring.detach_slot(key, op) };
    }

    /// Returns the shared mock state from the underlying [`TestUring`].
    ///
    /// Used by [`make_executor`](crate::utils::tests::make_executor) to wire up
    /// the [`TestExecutor`](crate::utils::tests::TestExecutor) facade.
    #[cfg(test)]
    pub(crate) fn test_uring_state(
        &self,
    ) -> Rc<std::cell::RefCell<crate::utils::tests::MockState>> {
        self.shared.internal.borrow_mut().ring.state.clone()
    }

    /// Blocks the calling thread, entering the executor to drive the given
    /// future to completion.
    ///
    /// # Errors
    ///
    /// This method can fail if any executor-specific operations fail.
    /// The result of the given future is not considered by the executor.
    #[allow(clippy::too_many_lines)]
    pub fn block_on<F: Future>(&self, future: F) -> Result<F::Output> {
        let context_guard = context::enter(self).change_context(Error::Enter)?;
        let session_key = context_guard.session_key();

        let notifier = Notifier::new(self.downgrade());
        // Pin the notifier on the stack — it contains a pinned ReadFuture internally.
        let mut notifier = std::pin::pin!(notifier);
        self.shared.internal.borrow_mut().notifier = notifier.as_ref().get_ref().handle();

        // TODO: Avoid heap allocation for main task if possible
        let (main_task, handle) = Task::new_pair(future, notifier.handle(), session_key);
        tracing::trace!(?main_task, "Entering executor with main task");

        let budget = self.shared.preemption_budget;
        let mut scheduler = TaskScheduler::new(budget);
        // SAFETY: The main task's future outlives the scheduler because handle
        // (which owns the Arc) is not dropped until after the loop exits.
        let main_task =
            unsafe { std::mem::transmute::<task::TaskRef<'_>, task::TaskRef<'static>>(main_task) };
        scheduler.insert(main_task.into_arc(), None);
        context::update_bitmap(scheduler.bitmap());

        // Activate group scheduler if task queues were configured
        {
            let queues = self.shared.task_queues.borrow_mut();
            if !queues.is_empty() {
                scheduler.activate_groups(&queues);
                // Re-update the TLS bitmap pointer (activate_groups may have
                // grown the sentinel bitmap)
                context::update_bitmap(scheduler.bitmap());
            }
        }

        let mut new_task_indices: Vec<task_scheduler::SlabKey> = Vec::new();

        loop {
            // Phase 1: Drain and immediately poll newly staged tasks until no
            // more appear. This matches the old semantics where spawned tasks
            // are polled before the spawning task is re-polled.
            loop {
                // Late group activation: if spawn_background() or some task added a queue
                // config while inside block_on, activate groups now.
                if self.shared.queues_dirty.get() {
                    self.shared.queues_dirty.set(false);
                    let queues = self.shared.task_queues.borrow_mut();
                    scheduler.ensure_groups(&queues);
                    context::update_bitmap(scheduler.bitmap());
                }

                {
                    let mut internal = self.shared.internal.borrow_mut();
                    if internal.staged_tasks.is_empty() {
                        break;
                    }
                    new_task_indices.clear();
                    for (task, queue_id) in internal.staged_tasks.drain(..) {
                        let key = scheduler.insert(task, queue_id);
                        new_task_indices.push(key);
                    }
                }
                // Update TLS pointer in case insert grew the bitmap
                context::update_bitmap(scheduler.bitmap());
                // Poll ONLY the newly-inserted tasks (not other ready tasks)
                scheduler.poll_indices(&new_task_indices);
            }

            // Phase 2: Poll all remaining ready tasks (including tasks woken
            // during phase 1, e.g. the main task via yield_now's wake_by_ref).
            scheduler.poll();

            if scheduler.foreground_empty()
                && self.shared.internal.borrow_mut().staged_tasks.is_empty()
            {
                break;
            }

            // Re-provide all unused buffers.
            // detach() needs to enqueue ops, so no internal borrow held.
            let ops = self
                .shared
                .provided_buffer_groups
                .borrow_mut()
                .reprovide_buffers(self);
            for op in ops {
                if let Err(err) = op.detach() {
                    if err
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::ResourceBusy)
                    {
                        break;
                    }
                    return Err(err);
                }
            }

            // Poll the ring and only block if no task is currently ready
            // and no new tasks were staged during this cycle.
            let has_work = scheduler.has_any_ready()
                || !self.shared.internal.borrow_mut().staged_tasks.is_empty();
            if has_work {
                let mut internal = self.shared.internal.borrow_mut();
                internal.ring.poll().change_context(Error::IO)?;
            } else {
                // Spin-poll the CQ tail before committing to a blocking syscall.
                let spin_before_wait = self.shared.spin_before_wait;
                if spin_before_wait > 0 {
                    let internal = self.shared.internal.borrow_mut();
                    let spun_into_work = internal.ring.poll_spin(spin_before_wait);
                    drop(internal);
                    if spun_into_work {
                        let mut internal = self.shared.internal.borrow_mut();
                        internal.ring.poll().change_context(Error::IO)?;
                        continue;
                    }
                }

                notifier.as_mut().register()?;
                let mut internal = self.shared.internal.borrow_mut();
                match internal.ring.poll_wait() {
                    Ok(()) => {}
                    // EINTR: a signal handler ran during io_uring_wait_cqe. This is
                    // expected when sigaction-based signal handling is active. Retry
                    // from the top of the loop so the notifier can detect any wake.
                    Err(e) if e.current_context().kind() == std::io::ErrorKind::Interrupted => {
                        drop(internal);
                        continue;
                    }
                    Err(e) => return Err(e.change_context(Error::IO)),
                }
                // Detect foreign wakes: register() checks if the previous eventfd
                // read completed. After poll_wait returns due to a foreign wake, the
                // read is complete — calling register() here detects that.
                drop(internal);
                notifier.as_mut().register()?;
                if notifier.as_ref().was_triggered() {
                    scheduler.scan_foreign_woken();
                }
            }

            self.drain_deferred_cancellations();
        }

        // Cancel all remaining background tasks and poll once to drop their futures.
        // This may issue AsyncCancel operations for any in-flight I/O.
        scheduler.cancel_background();
        scheduler.poll();

        // Flush any AsyncCancel ops queued during task cleanup so the SQ has
        // room for the notifier's own cancel in shutdown().
        let _ = self.shared.internal.borrow_mut().ring.poll();

        notifier.as_mut().shutdown();

        if self.shared.flags.contains(ExecutorFlags::AWAIT_IO) {
            tracing::debug!("Draining io_uring before exit");
            let mut internal = self.shared.internal.borrow_mut();
            drain_uring(&mut internal.ring)?;
        }

        Ok(handle.take_output())
    }

    /// Returns an allocator that allows allocating from pre-registered I/O memory, if any.
    #[inline]
    pub(crate) fn io_memory_allocator(&self) -> Option<&Allocator<RegisteredSlice<Aligned>>> {
        self.shared.io_memory_buffer.as_ref()
    }

    /// Returns a borrowed mutable reference to the file descriptor table.
    ///
    /// Callers should not hold this borrow for a longer time or call any method
    /// on this executor while it is held to avoid borrowing issues.
    #[inline]
    pub fn fd_table_mut(&self) -> Mut<'_, FdTable> {
        self.shared.fd_table.borrow_mut()
    }

    /// Registers a raw file descriptor in the executor's fd table and returns an owning handle.
    #[inline]
    pub(crate) fn register_fd(&self, raw_fd: RawFd) -> FdSlot {
        self.shared.fd_table.borrow_mut().register(raw_fd)
    }

    /// Promotes a raw file descriptor slot to a fixed file descriptor.
    ///
    /// After promotion, operations using this slot's token will automatically
    /// set `IOSQE_FIXED_FILE` and pass the kernel index.
    ///
    /// # Errors
    ///
    /// Returns an error if kernel registration fails.
    ///
    /// # Panics
    ///
    /// Panics if the slot is already fixed or if the generation does not match.
    pub fn promote_fd_to_fixed(&self, slot: &mut FdSlot) -> Result<()> {
        let mut fd_table = self.shared.fd_table.borrow_mut();
        let mut internal = self.shared.internal.borrow_mut();
        fd_table.promote_to_fixed(slot, &mut internal.ring)
    }

    /// Closes a file descriptor.
    ///
    /// This marks the slot as closed in the fd table (bumping the generation),
    /// unregisters the fd from the kernel's fixed file table if it was promoted,
    /// then returns a future that issues the async close operation.
    pub(crate) fn close_fd(&self, slot: FdSlot) -> crate::op_future::OpFuture<Close> {
        let raw_fd = slot.as_raw_fd();
        let index = slot.index();
        let generation = slot.generation();
        slot.defuse();

        // TODO: Cancel in-flight operations referencing this fd before closing.
        // For now, we close immediately and any in-flight ops will get an error
        // from the kernel when they complete.

        let close_result = self.shared.fd_table.borrow_mut().close(index, generation);

        // If the fd was fixed, unregister it from the kernel's fixed file table
        if let Some(CloseResult {
            fixed_index: Some(kernel_index),
            ..
        }) = close_result
        {
            let mut internal = self.shared.internal.borrow_mut();
            if let Err(err) = internal.ring.update_registered_file(kernel_index, -1) {
                tracing::warn!("Failed to unregister fixed file on close: {err}");
            }
        }

        crate::op_future::OpFuture::new(self.clone(), Close::new(Fd::raw(raw_fd)))
    }
}

/// Polls the ring until all in-flight operations have completed.
///
/// Called at the end of [`Executor::block_on`] when [`ExecutorFlags::AWAIT_IO`]
/// is set, to ensure that every submitted SQE has a matching CQE before the
/// executor returns to the caller.
///
/// Note that this can cause deadlocks if there are operations that depend on
/// further task execution to complete (e.g. a chain that requires user-space
/// processing between steps).
fn drain_uring(ring: &mut Uring) -> Result<()> {
    loop {
        match ring.poll_wait() {
            Ok(()) => {}
            Err(err) if err.current_context().kind() == std::io::ErrorKind::WouldBlock => {
                return Ok(());
            }
            // EINTR from signal handler — retry.
            Err(err) if err.current_context().kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err.change_context(Error::IO)),
        }
    }
}

impl PartialEq for Executor {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.shared, &other.shared)
    }
}

/// A non-owning reference to an [`Executor`] used for allocation fallback.
///
/// `WeakExecutor` holds a [`Weak`] pointer to the executor's shared state.
/// It can be upgraded to a full [`Executor`] as long as the original is alive,
/// but does not prevent the executor from being dropped.
///
/// This is used by memory allocation helpers (e.g., [`crate::memory::io::IoMemory`])
/// that need to reach the executor's I/O memory pool without taking ownership of
/// the executor handle. When the upgrade fails (no executor running), callers
/// fall back to plain heap allocation.
#[derive(Clone)]
pub(crate) struct WeakExecutor {
    shared: Weak<Shared>,
}

impl Default for WeakExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl WeakExecutor {
    /// Returns a new weak executor that cannot be upgraded.
    #[inline]
    pub fn new() -> Self {
        Self {
            shared: Weak::new(),
        }
    }

    /// Tries to upgrade this weak executor to a real executor handle.
    #[inline]
    pub(crate) fn upgrade(&self) -> Option<Executor> {
        let shared = self.shared.upgrade()?;
        Some(Executor { shared })
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::utils::tests::make_executor;

    #[test_log::test]
    fn test_new_creates_executor() {
        let executor = Executor::new();
        assert!(executor.is_ok(), "Executor::new() should succeed");
    }

    #[test_log::test]
    fn test_builder_builds_executor() {
        let executor = Executor::builder().build();
        assert!(
            executor.is_ok(),
            "Executor::builder().build() should succeed"
        );
    }

    #[test_log::test]
    fn test_clone_is_same_executor() {
        let executor = make_executor();
        assert_eq!(
            *executor,
            executor.clone(),
            "clone should be equal to original"
        );
    }

    #[test_log::test]
    fn test_different_executors_not_equal() {
        let a = make_executor();
        let b = make_executor();
        assert_ne!(*a, *b, "two different executors should not be equal");
    }

    #[test_log::test]
    fn test_current_outside_block_on_returns_none() {
        assert!(
            Executor::current().is_none(),
            "current() should be None outside block_on"
        );
    }

    #[test_log::test]
    fn test_current_inside_block_on_returns_some() {
        let executor = make_executor();
        executor
            .block_on(async {
                assert!(
                    Executor::current().is_some(),
                    "current() should be Some inside block_on"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_block_on_returns_value() {
        let executor = make_executor();
        let result = executor
            .block_on(async { Ok::<_, ()>(42u32) })
            .unwrap()
            .unwrap();
        assert_eq!(result, 42u32);
    }

    #[test_log::test]
    fn test_block_on_current_is_same_executor() {
        let executor = make_executor();
        executor
            .block_on(async {
                let current = Executor::current().unwrap();
                assert_eq!(
                    current, *executor,
                    "current() should return the same executor that called block_on"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_spawn_task_runs() {
        let executor = make_executor();
        executor
            .block_on(async {
                let handle = executor.spawn(async { 99u32 });
                let result = handle.await;
                assert_eq!(result, 99, "spawned task should return its value");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_spawn_multiple_tasks() {
        let executor = make_executor();
        executor
            .block_on(async {
                let h1 = executor.spawn(async { 1u32 });
                let h2 = executor.spawn(async { 2u32 });
                let h3 = executor.spawn(async { 3u32 });
                assert_eq!(
                    h1.await + h2.await + h3.await,
                    6,
                    "spawned task results should sum to 6"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_spawn_scoped_task_runs() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut called = false;
                // SAFETY: handle is awaited before cell goes out of scope
                let handle = unsafe {
                    executor.spawn_scoped(async {
                        called = true;
                    })
                };
                handle.await;
                assert!(called, "spawned scoped task should have been executed");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_no_probe_flag() {
        let executor = Executor::builder()
            .flags(ExecutorFlags::NO_PROBE | ExecutorFlags::AWAIT_IO)
            .build()
            .unwrap();
        assert!(
            executor.probe_mut().is_none(),
            "probe_mut should be None with NO_PROBE flag"
        );
    }

    #[test_log::test]
    fn test_io_memory_allocator_none_by_default() {
        let executor = Executor::new().unwrap();
        assert!(
            executor.io_memory_allocator().is_none(),
            "io_memory_allocator should be None without io_memory config"
        );
    }

    #[test_log::test]
    fn test_io_memory_allocator_with_config() {
        let executor = Executor::builder().io_memory(1024 * 1024).build().unwrap();
        assert!(
            executor.io_memory_allocator().is_some(),
            "io_memory_allocator should be Some with io_memory config"
        );
    }

    #[test_log::test]
    fn test_downgrade_upgrade() {
        let executor = Executor::new().unwrap();
        let weak = executor.downgrade();
        let upgraded = weak.upgrade();
        assert!(
            upgraded.is_some(),
            "upgrade should succeed while executor is alive"
        );
        assert_eq!(
            upgraded.expect("upgrade returned None"),
            executor,
            "upgraded executor should equal original"
        );
    }

    #[test_log::test]
    fn test_downgrade_upgrade_fails_after_drop() {
        let weak = {
            let executor = Executor::new().unwrap();
            executor.downgrade()
        };
        assert!(
            weak.upgrade().is_none(),
            "upgrade should fail after executor is dropped"
        );
    }

    #[test_log::test]
    fn test_weak_executor_new_cannot_upgrade() {
        let weak = WeakExecutor::new();
        assert!(
            weak.upgrade().is_none(),
            "WeakExecutor::new() should not upgrade"
        );
    }

    #[test_log::test]
    fn test_block_on_nested_fails() {
        let executor = make_executor();
        // Nesting block_on should fail because executor is already entered
        let result = executor.block_on(async {
            let inner_executor = make_executor();
            let result = inner_executor.block_on(async {});
            // The inner block_on should fail because an executor is already entered
            assert!(
                result.is_err(),
                "nested block_on should fail because executor is already entered"
            );
        });
        assert!(
            result.is_ok(),
            "outer block_on should succeed even if inner block_on failed"
        );
    }

    #[test_log::test]
    fn test_executor_debug() {
        let executor = Executor::new().unwrap();
        let debug_str = format!("{executor:?}");
        assert!(
            debug_str.contains("Executor"),
            "debug output should contain 'Executor', got: {debug_str}"
        );
    }

    #[test_log::test]
    fn test_yield_now_completes() {
        let executor = make_executor();
        executor
            .block_on(async {
                crate::yield_now().await;
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_executor_flags_default_in_tests() {
        // In tests, default flags include NO_PROBE
        let flags = ExecutorFlags::default();
        assert!(
            flags.contains(ExecutorFlags::NO_PROBE),
            "default test flags should include NO_PROBE"
        );
        assert!(
            flags.contains(ExecutorFlags::AWAIT_IO),
            "default test flags should include AWAIT_IO"
        );
    }

    #[test_log::test]
    fn test_with_uring_builder_is_called() {
        let called = std::cell::Cell::new(false);
        let _executor = Executor::builder()
            .with_uring_builder(|_| {
                called.set(true);
            })
            .build()
            .unwrap();
        assert!(
            called.get(),
            "with_uring_builder closure should have been called"
        );
    }

    #[test_log::test]
    fn test_provided_buffer_groups_mut() {
        let executor = Executor::new().unwrap();
        let _groups = executor.provided_buffer_groups_mut();
        // Just verify it can be borrowed
    }

    #[test_log::test]
    fn test_weak_executor_default() {
        let weak = WeakExecutor::default();
        assert!(
            weak.upgrade().is_none(),
            "default WeakExecutor should not upgrade"
        );
    }

    #[test_log::test]
    fn test_cancelled_task_removed_on_next_poll() {
        let executor = make_executor();
        let finished = Rc::new(Cell::new(false));
        let finished_clone = finished.clone();
        executor
            .block_on(async {
                let handle = executor.spawn(async move {
                    // This yield ensures the task doesn't complete immediately
                    crate::yield_now().await;
                    finished_clone.set(true);
                });
                handle.cancel();
                // Yield to give the executor a chance to clean up the cancelled task
                crate::yield_now().await;
            })
            .unwrap();
        assert!(
            !finished.get(),
            "cancelled task should not have run to completion"
        );
    }

    #[test_log::test]
    fn test_detached_task_completes() {
        let executor = make_executor();
        let finished = Rc::new(Cell::new(false));
        let finished_clone = finished.clone();
        executor
            .block_on(async {
                let handle = executor.spawn(async move {
                    crate::yield_now().await;
                    finished_clone.set(true);
                });
                handle.detach();
                // Yield to let the detached task run
                crate::yield_now().await;
            })
            .unwrap();
        assert!(
            finished.get(),
            "detached task should have run to completion"
        );
    }

    #[test_log::test]
    fn test_background_task_does_not_block_exit() {
        let executor = make_executor();
        executor
            .block_on(async {
                let handle = executor.spawn_background(async {
                    loop {
                        crate::yield_now().await;
                    }
                });
                handle.detach();
                // The foreground work completes immediately.
                // block_on should return despite the infinite background task.
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_background_task_runs_while_foreground_active() {
        let executor = make_executor();
        let flag = Rc::new(Cell::new(false));
        let flag_clone = flag.clone();
        executor
            .block_on(async {
                let handle = executor.spawn_background(async move {
                    flag_clone.set(true);
                });
                handle.detach();
                // Yield so the background task gets a chance to run
                crate::yield_now().await;
            })
            .unwrap();
        assert!(
            flag.get(),
            "background task should have run while foreground was active"
        );
    }

    #[test_log::test]
    fn test_background_task_cancelled_on_exit() {
        let executor = make_executor();
        let dropped = Rc::new(Cell::new(false));
        let dropped_clone = dropped.clone();
        executor
            .block_on(async {
                let handle = executor.spawn_background(async move {
                    // Use a drop guard to detect when the future is dropped
                    struct DropGuard(Rc<Cell<bool>>);
                    impl Drop for DropGuard {
                        fn drop(&mut self) {
                            self.0.set(true);
                        }
                    }
                    let _guard = DropGuard(dropped_clone);
                    loop {
                        crate::yield_now().await;
                    }
                });
                handle.detach();
                // Yield so the background task starts running (and holds the guard)
                crate::yield_now().await;
            })
            .unwrap();
        assert!(
            dropped.get(),
            "background task's future should be dropped on exit"
        );
    }
}
