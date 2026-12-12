use std::{
    cell::{Cell, UnsafeCell},
    fmt::Debug,
    marker::PhantomData,
    mem::ManuallyDrop,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use bitflags::bitflags;
use futures_util::future::FusedFuture;
use static_assertions::assert_not_impl_any;

use super::{context, context::SessionKey, notifier::NotifierHandle, task_scheduler::SlabKey};

/// A task implementation that is dependent on the future type `F`.
///
/// A raw pointer to the [`Arc`] containing this object is also used as [`RawWaker`] data.
///
/// # Invariant
///
/// Only the owner thread may ever modify any data inside the inner object or access the future.
pub(crate) struct Task<F: Future> {
    session_key: SessionKey,
    slab_key: Cell<SlabKey>,
    /// Raw fat pointer to this task's active readiness bitmap. In flat mode this
    /// points to the scheduler's flat bitmap; in group mode it points to the
    /// group-specific bitmap. Wakers always write ready bits here unconditionally.
    /// Initially empty (null pointer, zero length) — set during `insert()`.
    ///
    /// # Safety
    ///
    /// This pointer is valid as long as the scheduler is alive. The TLS
    /// `ctx.bitmap.is_empty()` sentinel check in `context::set_ready` prevents
    /// dereferencing after the scheduler is dropped.
    active_bitmap: Cell<*const [Cell<usize>]>,
    inner: UnsafeCell<TaskInner<F>>,
    // Fields below may be accessed by other threads
    foreign_woken: AtomicBool,
    notifier: NotifierHandle,
}

/// The inner part of a [`Task`] that may be modified by the owner thread.
struct TaskInner<F: Future> {
    state: TaskStateFlags,
    future_or_output: FutureOrOutput<F>,
    join_waker: Option<Waker>,
}

/// Union either holding a future or its output.
union FutureOrOutput<F: Future> {
    /// This variant is active and initialized (not dropped yet) *unless*
    /// [`TaskStateFlags::COMPLETED`] is set.
    future: ManuallyDrop<F>,
    /// This variant is active if [`TaskStateFlags::COMPLETED`] is set.
    /// The value is only initialized (not dropped yet) as long as
    /// [`TaskStateFlags::OUTPUT_TAKEN`] is *not* set.
    output: ManuallyDrop<F::Output>,
}

bitflags! {
    /// Flags describing the current state of a task.
    #[derive(Debug, Clone, Copy)]
    pub struct TaskStateFlags: u8 {
        /// The task is completed, the future must not be polled again.
        const COMPLETED = 1;
        /// The [`TaskHandle`] has been dropped, this means the future's result
        /// can be dropped immediately on completion.
        const HANDLE_DROPPED = 2;
        /// The task has been cancelled and should be dropped without polling
        /// on the next executor cycle.
        const CANCELLED = 4;
        /// The task's output has been taken.
        const OUTPUT_TAKEN = 8;
    }
}

/// Reference to a task.
///
/// This reference should be kept by the executor to poll the task to completion.
///
/// # Safety
///
/// This reference handle must be `!Send` because other parts of this module rely on it.
pub(crate) struct TaskRef<'t> {
    task: Arc<dyn TaskRefView + 't>,
    non_send: PhantomData<*const ()>,
}

assert_not_impl_any!(TaskRef<'static>: Send);

/// A view onto a type-erased [`Task<F>`] as used by [`TaskRef`].
pub(crate) trait TaskRefView {
    /// Polls the task, driving the internal future forward.
    ///
    /// In contrast to [`Future::poll`], this method does not take a `cx` parameter
    /// because the waker is part of the task itself.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `self` is stored within an `Arc` allocation.
    /// This is required because the waker vtable reconstructs the `Arc` from a
    /// raw pointer derived from `self`.
    ///
    /// # Panics
    ///
    /// This method panics when debug assertions are enabled if the caller is not the task's owner.
    unsafe fn poll(&self) -> Poll<()>;

    /// Cancels the task so it will be dropped on the next poll cycle.
    ///
    /// This sets the same state flags as dropping a [`TaskHandle`], making the
    /// task eligible for cleanup without requiring access to the typed handle.
    fn cancel(&self);

    /// Sets the slab index for this task. Called once after insertion into the scheduler.
    fn set_slab_key(&self, key: SlabKey);

    /// Checks and clears the foreign-woken flag. Returns `true` if the task was
    /// woken from a foreign thread since the last check.
    fn check_and_clear_foreign_woken(&self) -> bool;

    /// Sets the raw bitmap pointer for this task's readiness bitmap.
    ///
    /// In flat mode this points to the scheduler's flat bitmap; in group mode
    /// it points to the group-specific bitmap. The pointer must remain valid as
    /// long as the scheduler is alive (enforced via TLS sentinel check).
    fn set_active_bitmap(&self, bitmap: *const [Cell<usize>]);
}

/// A handle to a spawned task.
///
/// This handle can be used to await the spawned task and acquire its result.
/// Dropping the handle cancels the task. Use [`TaskHandle::detach`] to keep a task running
/// without holding its handle.
///
/// # Safety
///
/// This reference handle must be `!Send` because other parts of this module rely on it.
#[must_use = "a task is cancelled if its handle is dropped"]
pub struct TaskHandle<'a, O> {
    // This pointer must only ever be used for tracing purposes!
    task_tracing_ptr: *const (),
    task: Arc<dyn TaskHandleView<O> + 'a>,
}

assert_not_impl_any!(TaskHandle<'static, ()>: Send);

/// A view onto a type-erased [`Task<F>`] as used by [`TaskHandle<O>`].
///
/// Provides interior-mutable access to the task's state, output slot, and join waker so that
/// [`TaskHandle`] can interact with a task without knowing the concrete future type `F`.
///
/// # Safety
///
/// All methods on this trait assume that the caller is the task's owner thread. Calling them
/// from a different thread is unsound.
#[allow(clippy::mut_from_ref)]
pub(crate) trait TaskHandleView<O> {
    /// Returns the task's current state.
    fn state(&self) -> TaskStateFlags;

    /// Sets the task's current state.
    fn set_state(&self, flags: TaskStateFlags);

    /// Takes the task's output, if available.
    ///
    /// A [`None`] result could mean that the future is not done yet
    /// or that the output was already taken.
    fn take_output(&self) -> Option<O>;

    /// Borrows the task's join waker slot mutably.
    fn join_waker_mut(&self) -> &mut Option<Waker>;

    /// Wakes the task via the waker vtable (sets bitmap bit or triggers notifier).
    fn wake(&self);
}

impl<F: Future> Task<F> {
    /// Creates a new task and returns a (type-erased) reference to it.
    pub fn new_pair<'a>(
        future: F,
        notifier: NotifierHandle,
        session_key: SessionKey,
    ) -> (TaskRef<'a>, TaskHandle<'a, F::Output>)
    where
        F: 'a,
    {
        let task = Arc::new(Self {
            session_key,
            slab_key: Cell::new(SlabKey::DANGLING),
            active_bitmap: Cell::new(std::ptr::slice_from_raw_parts(std::ptr::null(), 0)),
            inner: UnsafeCell::new(TaskInner {
                state: TaskStateFlags::empty(),
                future_or_output: FutureOrOutput {
                    future: ManuallyDrop::new(future),
                },
                join_waker: None,
            }),
            foreign_woken: AtomicBool::new(false),
            notifier,
        });
        let task_ref = TaskRef {
            task: task.clone(),
            non_send: PhantomData,
        };
        let handle = TaskHandle {
            task_tracing_ptr: task_ref.tracing_ptr(),
            task,
        };
        (task_ref, handle)
    }

    /// Returns a borrowed mutable reference to the inner part without performing any checks.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the current thread is the task's owner and that access to the inner part is unique.
    #[allow(clippy::mut_from_ref)]
    unsafe fn inner_mut_unchecked(&self) -> &mut TaskInner<F> {
        // SAFETY: The caller guarantees that the calling thread is the owner.
        unsafe { &mut *self.inner.get() }
    }

    const RAW_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
        Self::waker_clone,
        Self::waker_wake,
        Self::waker_wake_by_ref,
        Self::waker_drop,
    );

    fn wake(&self) {
        tracing::trace!(
            waker = ?std::ptr::from_ref(self),
            "Waking up task"
        );
        let key = self.slab_key.get();
        // If the task was removed from the slab, slab_key is DANGLING. This rejects
        // stale wakers whose slot has been reclaimed for a different task.
        if key == SlabKey::DANGLING {
            return;
        }
        let local_set = context::set_ready(self.session_key, key, self.active_bitmap.get());
        if local_set {
            return;
        }
        self.foreign_woken.store(true, Ordering::Relaxed);
        self.notifier.wake();
    }

    /// Creates a raw waker that notifies this shared state when woken.
    #[inline]
    fn raw_waker(this: Arc<Self>) -> RawWaker {
        RawWaker::new(Arc::into_raw(this).cast(), &Self::RAW_WAKER_VTABLE)
    }

    #[inline]
    unsafe fn waker_clone(data: *const ()) -> RawWaker {
        // SAFETY: We created the `data` pointer from a `Arc<Self>`, so we can convert it back safely.
        let this = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Self>()) });
        let clone = (*this).clone();
        Self::raw_waker(clone)
    }

    unsafe fn waker_wake(data: *const ()) {
        // SAFETY: We created the `data` pointer from a `Arc<Self>`, so we can convert it back safely.
        let this = unsafe { Arc::from_raw(data.cast::<Self>()) };
        this.wake();
    }

    unsafe fn waker_wake_by_ref(data: *const ()) {
        // SAFETY: We created the `data` pointer from a `Arc<Self>`, so we can convert it back safely.
        let this = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Self>()) });
        this.wake();
    }

    unsafe fn waker_drop(data: *const ()) {
        // SAFETY: We created the `data` pointer from a `Arc<Self>`, so we can convert it back safely.
        let this = unsafe { Arc::from_raw(data.cast::<Self>()) };
        drop(this);
    }

    /// Handles the case where state flags are already set (COMPLETED or CANCELLED).
    /// Separated from the main poll path to keep the hot loop's instruction footprint small.
    ///
    /// If `true` is returned, [`Poll::Ready`] should be returned - otherwise the normal
    /// [`TaskRefView::poll`] procedure should continue.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the caller thread is the task owner.
    #[cold]
    #[inline(never)]
    unsafe fn poll_ready_completed_or_cancelled(&self, inner: &mut TaskInner<F>) -> bool {
        if inner.state.contains(TaskStateFlags::COMPLETED) {
            return true;
        }
        if inner.state.contains(TaskStateFlags::CANCELLED) {
            tracing::trace!(task = ?std::ptr::from_ref(self).cast::<()>(), "Task cancelled");
            inner
                .state
                .insert(TaskStateFlags::COMPLETED | TaskStateFlags::OUTPUT_TAKEN);
            // SAFETY:
            // * We are on the correct thread (checked by caller) to access inner
            // * State is `CANCELLED`, but was not `COMPLETED` yet (checked above),
            //   so the `future` variant is active and not dropped yet
            // * Inserting `COMPLETED` and `OUTPUT_TAKEN` above prevents future calls
            //   from dropping the future object again or assuming there's an output
            unsafe {
                // TODO: Use Cell::as_mut_unchecked once MSRV >= 1.100.0
                let inner = &mut *self.inner.get();
                let future = &mut inner.future_or_output.future;
                ManuallyDrop::drop(future);
            }
            return true;
        }
        false
    }

    /// Processes a completed future: stores output, wakes join waker, marks COMPLETED.
    /// Separated from the main poll path to reduce icache pressure in the hot loop.
    ///
    /// # Safety
    ///
    /// * The caller must ensure that the caller thread is the task owner.
    /// * The task's state must not be `COMPLETED` yet
    #[inline(never)]
    unsafe fn handle_completion(&self, output: F::Output) {
        // SAFETY: `dyn TaskRefView` is only used by `TaskRef` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };

        // SAFETY: Caller guarantees that the state is not `COMPLETED` yet,
        // so the `future` variant is active and initialized. By inserting the `COMPLETED`
        // state immediately we signal that the future is dropped.
        unsafe {
            let future = &mut inner.future_or_output.future;
            ManuallyDrop::drop(future);
        }
        inner.state.insert(TaskStateFlags::COMPLETED);

        if inner.state.contains(TaskStateFlags::HANDLE_DROPPED) {
            // State is `COMPLETED` but we don't store the output, so insert
            // `OUTPUT_TAKEN` to signal that the `output` variant is uninitialized
            inner.state.insert(TaskStateFlags::OUTPUT_TAKEN);
            drop(output);
        } else {
            // State is `COMPLETED` but not `OUTPUT_TAKEN`, so it is safe to
            // activate and initialize the `output` variant.
            inner.future_or_output.output = ManuallyDrop::new(output);

            if let Some(join_waker) = inner.join_waker.take() {
                tracing::trace!(
                    completed_task = ?std::ptr::from_ref(self).cast::<()>(),
                    join_waker = ?join_waker.data(),
                    "Task is being joined by another task, waking waker"
                );
                join_waker.wake();
            }
        }
    }
}

impl<F: Future> TaskRefView for Task<F> {
    unsafe fn poll(&self) -> Poll<()> {
        debug_assert_eq!(
            self.session_key,
            context::current_session_key(),
            "Task polled from wrong thread or session"
        );
        // SAFETY: `dyn TaskRefView` is only used by `TaskRef` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };

        // SAFETY: `dyn TaskRefView` is only used by `TaskRef` which is `!Send`, so this thread must be the owner
        if inner.state.bits() != 0 && unsafe { self.poll_ready_completed_or_cancelled(inner) } {
            return Poll::Ready(());
        }

        // SAFETY: Create a waker that borrows the allocation pointer of `self` without
        // incrementing the refcount. This is sound because:
        // 1. The caller guarantees `self` resides in an Arc allocation, so the
        //    pointer remains valid for the duration of this function.
        // 2. `ManuallyDrop` prevents `Waker::drop` from calling `waker_drop`,
        //    which would decrement a refcount that was never incremented.
        // 3. The vtable's `waker_clone` correctly calls `Arc::clone` when the
        //    future clones the waker, giving the clone its own refcount.
        // 4. `std::ptr::from_ref(self)` equals what `Arc::as_ptr` would return,
        //    so vtable functions that call `Arc::from_raw` receive a valid pointer.
        // 5. The future only receives `&Waker` (via `Context::waker()`), so it
        //    cannot call `Waker::wake(self)` directly — only `wake_by_ref()` or
        //    `clone()` followed by `wake()` on the clone, both of which are safe.
        let raw_waker = RawWaker::new(std::ptr::from_ref(self).cast(), &Self::RAW_WAKER_VTABLE);
        // SAFETY: `raw_waker` satisfies the RawWaker contract — see the safety argument above.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw_waker) });
        let mut cx = Context::from_waker(&waker);

        tracing::trace!(
            task = ?std::ptr::from_ref(self).cast::<()>(),
            waker = ?waker.data(),
            "Polling task"
        );

        // SAFETY:
        // * We are on the correct thread (checked by caller) to access inner
        // * State is not `COMPLETED` yet (checked above),
        //   so the `future` variant is active and not dropped yet
        // * The caller guarantees `self` resides in an Arc allocation, so the
        //   future is never moved and can be pinned safely
        let future = unsafe {
            // TODO: Use Cell::as_mut_unchecked once MSRV >= 1.100.0
            let inner = &mut *self.inner.get();
            let future = &mut inner.future_or_output.future;
            Pin::new_unchecked(&mut **future)
        };
        match future.poll(&mut cx) {
            Poll::Ready(output) => {
                // SAFETY:
                // * `dyn TaskRefView` is only used by `TaskRef` which is `!Send`, so this thread
                //   must be the owner
                // * state is not `COMPLETED` yet, otherwise we wouldn't be here
                unsafe {
                    self.handle_completion(output);
                }
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn cancel(&self) {
        // SAFETY: `dyn TaskRefView` is only used by `TaskRef` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };
        inner.state |= TaskStateFlags::HANDLE_DROPPED | TaskStateFlags::CANCELLED;
    }

    fn set_slab_key(&self, key: SlabKey) {
        self.slab_key.set(key);
    }

    fn check_and_clear_foreign_woken(&self) -> bool {
        self.foreign_woken
            .compare_exchange(true, false, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    fn set_active_bitmap(&self, bitmap: *const [Cell<usize>]) {
        self.active_bitmap.set(bitmap);
    }
}

impl<F: Future> TaskHandleView<F::Output> for Task<F> {
    fn state(&self) -> TaskStateFlags {
        // SAFETY: `dyn TaskOutputAccess` is only used by `TaskHandle` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };
        inner.state
    }

    fn set_state(&self, flags: TaskStateFlags) {
        // SAFETY: `dyn TaskOutputAccess` is only used by `TaskHandle` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };
        inner.state = flags;
    }

    fn take_output(&self) -> Option<F::Output> {
        // SAFETY: `dyn TaskOutputAccess` is only used by `TaskHandle` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };
        if inner.state.contains(TaskStateFlags::COMPLETED)
            && !inner.state.contains(TaskStateFlags::OUTPUT_TAKEN)
        {
            // SAFETY: We just checked that state is `COMPLETED` but not `OUTPUT_TAKEN`,
            // so the `output` variant is active and initialized. By inserting `OUTPUT_TAKEN`
            // immediately, we prevent future access to the value.
            let output = unsafe {
                let output_slot = &mut inner.future_or_output.output;
                ManuallyDrop::take(output_slot)
            };
            inner.state.insert(TaskStateFlags::OUTPUT_TAKEN);
            Some(output)
        } else {
            None
        }
    }

    fn join_waker_mut(&self) -> &mut Option<Waker> {
        // SAFETY: `dyn TaskOutputAccess` is only used by `TaskHandle` which is `!Send`, so this thread must be the owner
        let inner = unsafe { self.inner_mut_unchecked() };
        &mut inner.join_waker
    }

    fn wake(&self) {
        Task::wake(self);
    }
}

impl TaskRef<'_> {
    /// Returns a pointer to the referenced task.
    ///
    /// This pointer must only be used for tracing purposes!
    #[inline]
    fn tracing_ptr(&self) -> *const () {
        std::ptr::from_ref(self.task.as_ref()).cast()
    }
}

impl TaskRef<'static> {
    /// Returns the inner [`Arc`].
    #[inline]
    pub(crate) fn into_arc(self) -> Arc<dyn TaskRefView + 'static> {
        self.task
    }
}

impl Debug for TaskRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:p}", self.tracing_ptr())
    }
}

impl<O> TaskHandle<'_, O> {
    /// Cancels the task. The task will be dropped by the executor on its next poll cycle.
    ///
    /// This is equivalent to dropping the handle, but makes the intent explicit.
    pub fn cancel(self) {
        drop(self);
    }

    /// Detaches the task, allowing it to run to completion without a handle.
    ///
    /// The task's output will be discarded when it completes.
    pub fn detach(self) {
        self.task
            .set_state(self.task.state() | TaskStateFlags::HANDLE_DROPPED);
        std::mem::forget(self);
    }

    /// Consumes this handle and takes the task's output.
    ///
    /// # Panics
    ///
    /// This method panics if either the task is not done yet or if the output was already taken.
    pub(crate) fn take_output(self) -> O {
        assert!(
            self.task.state().contains(TaskStateFlags::COMPLETED),
            "task not yet completed"
        );
        self.task.take_output().expect("output already taken")
    }
}

impl<O> Future for TaskHandle<'_, O> {
    type Output = O;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.task.state().contains(TaskStateFlags::COMPLETED) {
            let output = self
                .task
                .take_output()
                .expect("`TaskHandle` polled after completion");
            Poll::Ready(output)
        } else {
            let join_waker = self.task.join_waker_mut();
            if replace_waker(join_waker.as_ref(), cx.waker()) {
                tracing::trace!(
                    joined_task = ?self.task_tracing_ptr,
                    current_waker = ?cx.waker().data(),
                    "Joining task handle, placing calling task's waker as join waker"
                );
                *join_waker = Some(cx.waker().clone());
            }
            Poll::Pending
        }
    }
}

impl<O> FusedFuture for TaskHandle<'_, O> {
    fn is_terminated(&self) -> bool {
        self.task.state().contains(TaskStateFlags::COMPLETED)
            && self.task.state().contains(TaskStateFlags::OUTPUT_TAKEN)
    }
}

/// Returns `true` if `existing` should be replaced by `new`.
///
/// Replacement is needed when no waker is stored yet, or when the stored waker would not wake
/// the same task as `new`.
#[inline]
fn replace_waker(existing: Option<&Waker>, new: &Waker) -> bool {
    if let Some(existing) = existing {
        !existing.will_wake(new)
    } else {
        true
    }
}

impl<O> Drop for TaskHandle<'_, O> {
    fn drop(&mut self) {
        // If the task already completed, its output may be stored in TaskInner.
        // Clear it now to ensure it is dropped on the owner thread, since
        // `F::Output` may be `!Send` and a foreign waker could otherwise be the
        // last Arc reference triggering a drop on the wrong thread.
        drop(self.task.take_output());

        self.task.set_state(
            self.task.state() | TaskStateFlags::HANDLE_DROPPED | TaskStateFlags::CANCELLED,
        );
        // Wake the task so the scheduler picks it up for cleanup via the bitmap.
        self.task.wake();
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use futures_util::future::FusedFuture;
    use futures_util::{FutureExt, task::noop_waker_ref};

    use crate::budget;
    use crate::executor::{
        context, notifier::NotifierHandle, task::Task, task_scheduler::TaskScheduler,
    };

    /// Enters a fresh executor context for testing.
    fn enter_test_context() -> (crate::executor::Executor, context::ContextGuard) {
        let executor = crate::executor::Executor::new().expect("failed to create test executor");
        let guard = context::enter(&executor).expect("failed to enter context");
        (executor, guard)
    }

    fn make_scheduler_with_task<'a, F: Future + 'a>(
        guard: &'a context::ContextGuard,
        future: F,
    ) -> (TaskScheduler, super::TaskHandle<'a, F::Output>) {
        let (task_ref, handle) =
            Task::new_pair(future, NotifierHandle::default(), guard.session_key());
        let task_ref =
            // SAFETY: The task outlives the scheduler within this test function.
            unsafe { std::mem::transmute::<super::TaskRef<'a>, super::TaskRef<'static>>(task_ref) };
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);
        scheduler.insert(task_ref.into_arc(), None);
        context::update_bitmap(scheduler.bitmap());
        (scheduler, handle)
    }

    /// Clears all readiness bits in the scheduler's bitmap.
    fn clear_bitmap(scheduler: &TaskScheduler) {
        for word in scheduler.bitmap() {
            word.set(0);
        }
    }

    /// Sets a readiness bit directly in the scheduler's bitmap.
    fn set_bit(scheduler: &TaskScheduler, index: usize) {
        let word_idx = index / usize::BITS as usize;
        let bit = index % usize::BITS as usize;
        let word = scheduler.bitmap()[word_idx].get();
        scheduler.bitmap()[word_idx].set(word | (1 << bit));
    }

    #[derive(Clone)]
    struct TrackWake(Arc<AtomicUsize>);

    impl Wake for TrackWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct TrackPoll<'a>(&'a Cell<bool>);

    impl Future for TrackPoll<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.0.set(true);
            Poll::Ready(())
        }
    }

    #[derive(Clone)]
    struct DropGuard<'a>(&'a Cell<bool>);

    impl Drop for DropGuard<'_> {
        fn drop(&mut self) {
            assert!(!self.0.get(), "`DropGuard` dropped more than once");
            self.0.set(true);
        }
    }

    #[derive(Clone)]
    struct DropGuardFuture<'a>(&'a Cell<bool>);

    impl Future for DropGuardFuture<'_> {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Ready(())
        }
    }

    impl Drop for DropGuardFuture<'_> {
        fn drop(&mut self) {
            assert!(!self.0.get(), "`DropGuard` dropped more than once");
            self.0.set(true);
        }
    }

    #[test_log::test]
    fn test_poll_completes_task() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, _handle) = make_scheduler_with_task(&guard, async {});
        scheduler.poll();
        assert!(
            scheduler.foreground_empty(),
            "empty future should complete on first poll"
        );
    }

    #[test_log::test]
    fn test_poll_after_completion() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, _handle) = make_scheduler_with_task(&guard, async {});
        scheduler.poll();
        scheduler.poll();
        assert!(scheduler.is_empty(), "completed task should be removed");
    }

    #[test_log::test]
    fn test_take_output() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(&guard, async { 42u32 });
        scheduler.poll();
        assert_eq!(task_handle.take_output(), 42, "should return future output");
    }

    #[test_log::test]
    #[should_panic(expected = "task not yet completed")]
    fn test_take_output_before_completion() {
        let (_ex, guard) = enter_test_context();
        let (scheduler, task_handle) = make_scheduler_with_task(&guard, async {});
        clear_bitmap(&scheduler);
        task_handle.take_output();
    }

    #[test_log::test]
    fn test_drop_handle_cancels_task() {
        let ran = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(&guard, TrackPoll(&ran));
        clear_bitmap(&scheduler);

        drop(task_handle);
        scheduler.poll();
        assert!(scheduler.is_empty(), "cancelled task should be removed");
        assert!(!ran.get(), "future body should not execute after cancel");
    }

    #[test_log::test]
    fn test_detach_runs_to_completion() {
        let ran = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(&guard, TrackPoll(&ran));
        task_handle.detach();
        scheduler.poll();
        assert!(ran.get(), "detached task should run to completion");
    }

    #[test_log::test]
    fn test_poll_task_handle_twice() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, mut task_handle) = make_scheduler_with_task(&guard, async {});
        let mut cx = Context::from_waker(noop_waker_ref());

        clear_bitmap(&scheduler);

        assert!(
            task_handle.poll_unpin(&mut cx).is_pending(),
            "should be pending before task runs"
        );
        assert!(
            task_handle.poll_unpin(&mut cx).is_pending(),
            "still pending on second poll"
        );

        set_bit(&scheduler, 0);
        scheduler.poll();
        assert!(
            task_handle.poll_unpin(&mut cx).is_ready(),
            "should be ready after task completes"
        );
    }

    #[test_log::test]
    fn test_task_ref_debug_format() {
        let (_ex, guard) = enter_test_context();
        // Use make_scheduler_with_task to ensure bitmap capacity
        let (_, handle) = make_scheduler_with_task(&guard, async {});
        // TaskHandle doesn't impl Debug but its tracing_ptr is non-null
        assert!(
            !format!("{:p}", handle.task_tracing_ptr).is_empty(),
            "tracing pointer format should produce output"
        );
    }

    #[test_log::test]
    fn test_task_handle_join_waker_replaced_when_different() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, mut task_handle) = make_scheduler_with_task(&guard, async {});

        clear_bitmap(&scheduler);

        let count_a = Arc::new(AtomicUsize::new(0usize));
        let count_b = Arc::new(AtomicUsize::new(0usize));
        let waker_a = Waker::from(Arc::new(TrackWake(count_a.clone())));
        let waker_b = Waker::from(Arc::new(TrackWake(count_b.clone())));

        let mut cx_a = Context::from_waker(&waker_a);
        assert!(
            task_handle.poll_unpin(&mut cx_a).is_pending(),
            "pending on first poll"
        );

        let mut cx_b = Context::from_waker(&waker_b);
        assert!(
            task_handle.poll_unpin(&mut cx_b).is_pending(),
            "pending on second poll"
        );

        set_bit(&scheduler, 0);
        scheduler.poll();

        assert_eq!(
            count_b.load(Ordering::Relaxed),
            1,
            "most recent waker (b) should be woken on completion"
        );
        assert_eq!(
            count_a.load(Ordering::Relaxed),
            0,
            "replaced waker (a) should not be woken"
        );
    }

    #[test_log::test]
    fn test_cancel_explicit() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(&guard, async { 99u32 });

        clear_bitmap(&scheduler);

        task_handle.cancel();
        scheduler.poll();
        assert!(scheduler.is_empty(), "cancelled task should be cleaned up");
    }

    #[test_log::test]
    fn test_cancel_already_completed_task() {
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(&guard, async { 42u32 });
        scheduler.poll();
        task_handle.cancel();
    }

    #[test_log::test]
    fn test_task_handle_is_not_terminated_before_completion() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let handle = crate::spawn(async { 7u32 });
                assert!(!handle.is_terminated());
                let result = handle.await;
                assert_eq!(result, 7);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_task_handle_is_terminated_after_completion() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let mut handle = crate::spawn(async { 7u32 });
                assert!(!handle.is_terminated());
                let result = Pin::new(&mut handle).await;
                assert_eq!(result, 7);
                assert!(handle.is_terminated());
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_take_and_drop_output_after_completion() {
        let future_dropped = Cell::new(false);
        let output_dropped = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(
            &guard,
            DropGuardFuture(&future_dropped).map(|()| DropGuard(&output_dropped)),
        );
        scheduler.poll();
        assert!(
            future_dropped.get(),
            "future should be dropped after completion"
        );
        assert!(
            !output_dropped.get(),
            "output should not be dropped while handle is alive"
        );
        let output = task_handle.take_output();
        assert!(
            !output_dropped.get(),
            "output should be moved out of handle but not dropped"
        );
        drop(output);
        assert!(output_dropped.get());
    }

    #[test_log::test]
    fn test_drop_output_after_detached_completion() {
        let future_dropped = Cell::new(false);
        let output_dropped = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(
            &guard,
            DropGuardFuture(&future_dropped).map(|()| DropGuard(&output_dropped)),
        );
        task_handle.detach();
        scheduler.poll();
        assert!(
            future_dropped.get(),
            "future should be dropped after completion"
        );
        assert!(
            output_dropped.get(),
            "output should be dropped after completion of detached future"
        );
    }

    #[test_log::test]
    fn test_drop_handle_before_poll() {
        let future_dropped = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) =
            make_scheduler_with_task(&guard, DropGuardFuture(&future_dropped));
        drop(task_handle);
        assert!(
            !future_dropped.get(),
            "future should not be dropped while task is still alive"
        );
        scheduler.poll();
        assert!(
            future_dropped.get(),
            "future should be dropped after next poll"
        );
    }

    #[test_log::test]
    fn test_drop_handle_after_completion() {
        let future_dropped = Cell::new(false);
        let output_dropped = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(
            &guard,
            DropGuardFuture(&future_dropped).map(|()| DropGuard(&output_dropped)),
        );
        scheduler.poll();
        assert!(
            future_dropped.get(),
            "future should be dropped after completion"
        );
        assert!(
            !output_dropped.get(),
            "output should not be dropped while handle is alive"
        );
        drop(task_handle);
        assert!(
            output_dropped.get(),
            "output should be dropped when handle is dropped after completion"
        );
    }

    #[test_log::test]
    fn test_cancel_after_completion() {
        let future_dropped = Cell::new(false);
        let output_dropped = Cell::new(false);
        let (_ex, guard) = enter_test_context();
        let (mut scheduler, task_handle) = make_scheduler_with_task(
            &guard,
            DropGuardFuture(&future_dropped).map(|()| DropGuard(&output_dropped)),
        );
        scheduler.poll();
        assert!(
            future_dropped.get(),
            "future should be dropped after completion"
        );
        assert!(
            !output_dropped.get(),
            "output should not be dropped while handle is alive"
        );
        task_handle.cancel();
        scheduler.poll();
        assert!(
            output_dropped.get(),
            "output should be dropped when cancelling handle"
        );
    }
}
