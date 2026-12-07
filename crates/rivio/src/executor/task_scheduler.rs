//! Slab-based task scheduler with bitmap-driven readiness tracking.
//!
//! [`TaskScheduler`] stores tasks in a generational slab and drives ready tasks
//! forward by iterating its internal readiness bitmap. Only tasks whose bit is
//! set are polled, giving O(ready) iteration cost instead of O(total).
//!
//! The bitmap lives inside the scheduler (not in TLS). Wakers reach it via a raw
//! pointer stored in the thin thread-local (see [`super::context`]).
//!
//! # Stale-waker safety
//!
//! When a task is removed from the slab, its `slab_key` field is set to
//! [`SlabKey::DANGLING`] *before* the slot is freed. Any stale waker clone that
//! fires after removal reads DANGLING and short-circuits without touching the
//! bitmap. The generation counter in each slot additionally ensures that
//! [`SlabKey`] values are unique across reuses of the same index.

use std::{cell::Cell, marker::PhantomData, sync::Arc};

use static_assertions::assert_not_impl_any;

use crate::budget;

use super::{
    context,
    group_scheduler::GroupScheduler,
    task::TaskRefView,
    task_queue::{TaskQueueConfig, TaskQueueId},
};

/// Compact key identifying a specific task in a specific generation of a slab slot.
///
/// Wakers store this to identify their task. The generation prevents stale wakers
/// from accidentally waking a different task that reused the same slot index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SlabKey {
    pub index: u32,
    pub generation: u32,
}

impl SlabKey {
    /// Sentinel value used before a task is inserted into the scheduler.
    pub const DANGLING: Self = Self {
        index: u32::MAX,
        generation: 0,
    };
}

/// A slab slot: either occupied with a task or vacant (on the free list).
struct Entry {
    /// Current generation of this slot. Incremented each time a task is removed.
    generation: u32,
    /// The task occupying this slot, or `None` if vacant.
    value: Option<Slot>,
    /// Index of the next free slot (when vacant). Unused when occupied.
    next_free: u32,
}

struct Slot {
    task: Arc<dyn TaskRefView>,
    group_id: Option<TaskQueueId>,
}

/// Generational slab: `Vec<Entry>` that never shrinks, with a linked free list.
///
/// # Invariants
///
/// - Entries are never removed from the Vec (it only grows).
/// - `free_head` points to the first vacant entry, or `u32::MAX` if none.
/// - A slot's generation is incremented on every `remove`, making old keys invalid.
/// - The number of entries never exceeds `u32::MAX` (slab indices are 32-bit).
struct TaskSlab {
    entries: Vec<Entry>,
    free_head: u32,
    len: usize,
}

#[allow(clippy::cast_possible_truncation)] // slab indices are u32 by design; Vec never exceeds u32::MAX entries
impl TaskSlab {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            free_head: u32::MAX,
            len: 0,
        }
    }

    /// Inserts a task and returns its generational key.
    fn insert(&mut self, slot: Slot) -> SlabKey {
        self.len += 1;
        if self.free_head == u32::MAX {
            // Grow the Vec
            let index = self.entries.len();
            self.entries.push(Entry {
                generation: 0,
                value: Some(slot),
                next_free: u32::MAX,
            });
            SlabKey {
                index: index as u32,
                generation: 0,
            }
        } else {
            // Reuse a vacant slot
            let index = self.free_head as usize;
            // SAFETY: free_head always points to a valid index (set by remove).
            let entry = unsafe { self.entries.get_unchecked_mut(index) };
            self.free_head = entry.next_free;
            let generation = entry.generation;
            entry.value = Some(slot);
            SlabKey {
                index: index as u32,
                generation,
            }
        }
    }

    /// Removes a task by index. Panics if the slot is vacant.
    ///
    /// Increments the slot's generation so that any outstanding [`SlabKey`] for
    /// the old task becomes invalid.
    fn remove(&mut self, index: u32) -> Slot {
        self.len -= 1;
        let entry = &mut self.entries[index as usize];
        let slot = entry
            .value
            .take()
            .expect("removing from a vacant slab slot");
        entry.generation = entry.generation.wrapping_add(1);
        entry.next_free = self.free_head;
        self.free_head = index;
        slot
    }

    /// Returns a reference to the task at `index` without bounds or generation checks.
    ///
    /// The scheduler owns the slab and always knows which slots are occupied — it
    /// does not need generational validation. The generation check is only performed
    /// by the TLS wake path (via the parallel `generations` array).
    ///
    /// # Safety
    ///
    /// The caller must ensure `index < self.entries.len()` and the slot is occupied.
    #[allow(clippy::inline_always)] // called in the poll hot loop for every ready task
    #[inline(always)]
    unsafe fn get_unchecked(&self, index: u32) -> &Slot {
        // SAFETY: Caller guarantees index is in bounds.
        let entry = unsafe { self.entries.get_unchecked(index as usize) };
        // SAFETY: Caller guarantees the slot is occupied.
        unsafe { entry.value.as_ref().unwrap_unchecked() }
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns an iterator over occupied entries.
    fn iter(&self) -> impl Iterator<Item = (u32, &Slot)> {
        self.entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.value.as_ref().map(|slot| (i as u32, slot)))
    }
}

/// Manages all tasks (foreground and background) for a single `block_on` session.
///
/// Tasks are stored in a generational slab for O(1) indexed access. The readiness
/// bitmap is owned by this struct and accessed directly during polling (zero TLS
/// overhead). Wakers verify their task's `slab_key` field before setting bitmap
/// bits — stale wakers see `DANGLING` and are rejected without touching the bitmap.
pub(crate) struct TaskScheduler {
    slab: TaskSlab,
    /// Flat readiness bitmap used when no groups are active.
    /// When groups are active, this stays allocated as the "scheduler alive"
    /// sentinel for the TLS check (see `context::set_ready`).
    bitmap: Vec<Cell<usize>>,
    foreground_count: usize,
    preemption_budget: u32,
    /// Group scheduler, activated when task queues are configured.
    groups: Option<GroupScheduler>,
    non_send: PhantomData<*const ()>,
}

assert_not_impl_any!(TaskScheduler: Send);

impl Drop for TaskScheduler {
    fn drop(&mut self) {
        // Invalidate the TLS bitmap pointer BEFORE the Vec is freed.
        // Prevents use-after-free if task drops trigger waker calls during panic unwinding.
        context::update_bitmap(&[]);
    }
}

impl TaskScheduler {
    /// Creates a new scheduler for the given executor session.
    pub(crate) fn new(preemption_budget: u32) -> Self {
        Self {
            slab: TaskSlab::new(),
            bitmap: Vec::new(),
            foreground_count: 0,
            preemption_budget,
            groups: None,
            non_send: PhantomData,
        }
    }

    /// Returns a reference to the readiness bitmap.
    #[inline]
    pub(crate) fn bitmap(&self) -> &[Cell<usize>] {
        &self.bitmap
    }

    /// Inserts a task into the scheduler.
    ///
    /// Sets the task's slab key, grows bitmap if needed, marks the task as ready,
    /// and updates the TLS bitmap pointer if growth occurred.
    /// Returns the assigned generational slab key.
    pub(crate) fn insert(
        &mut self,
        task: Arc<dyn TaskRefView>,
        queue_id: Option<TaskQueueId>,
    ) -> SlabKey {
        // Resolve the effective group id: use the provided queue_id, or default
        // if groups are active but no specific queue was given.
        let effective_group = if self.groups.is_some() {
            Some(queue_id.unwrap_or(TaskQueueId::DEFAULT))
        } else {
            queue_id
        };

        let key = self.slab.insert(Slot {
            task,
            group_id: effective_group,
        });
        // SAFETY: We just inserted at key.index, so the slot is occupied.
        let slot = unsafe { self.slab.get_unchecked(key.index) };
        slot.task.set_slab_key(key);

        let index = key.index as usize;

        if let Some(groups) = &mut self.groups {
            let gid = effective_group.expect("group_id set above when groups active");
            if groups.is_join_group(gid) {
                groups.increment_foreground(gid);
            }
            let old_ptr = groups.bitmap(gid);
            groups.grow_bitmap_for(gid, key.index);
            let new_ptr = groups.bitmap(gid);
            groups.mark_ready(gid, key.index);

            // If the bitmap reallocated, update ALL tasks in this group
            if !std::ptr::addr_eq(old_ptr, new_ptr) {
                for (_, existing_slot) in self.slab.iter() {
                    if existing_slot.group_id == Some(gid) {
                        existing_slot.task.set_active_bitmap(new_ptr);
                    }
                }
            }
            // Set the new task's active_bitmap pointer
            slot.task.set_active_bitmap(new_ptr);
        } else {
            // Flat path: no groups active. All tasks are foreground (there are
            // no Cancel-queues in the flat path — spawn_background forces group
            // activation).
            self.foreground_count += 1;
            let word_idx = index / usize::BITS as usize;

            // Grow bitmap if needed
            if word_idx >= self.bitmap.len() {
                let old_ptr = std::ptr::from_ref::<[Cell<usize>]>(&self.bitmap);
                self.bitmap.resize_with(word_idx + 1, || Cell::new(0));
                let new_ptr = std::ptr::from_ref::<[Cell<usize>]>(&self.bitmap);
                // Pointer changed — update TLS so the sentinel check uses the new allocation
                context::update_bitmap(&self.bitmap);
                // If the bitmap reallocated, update ALL flat-mode tasks
                if !std::ptr::addr_eq(old_ptr, new_ptr) {
                    for (_, existing_slot) in self.slab.iter() {
                        existing_slot.task.set_active_bitmap(new_ptr);
                    }
                }
            }

            // Set the ready bit
            let bit = index % usize::BITS as usize;
            // SAFETY: word_idx < self.bitmap.len() guaranteed by resize above.
            let word = unsafe { self.bitmap.get_unchecked(word_idx) };
            word.set(word.get() | (1 << bit));

            // Set the new task's active_bitmap to the flat bitmap
            slot.task
                .set_active_bitmap(std::ptr::from_ref::<[Cell<usize>]>(&self.bitmap));
        }

        key
    }

    /// Removes a completed task from the slab.
    ///
    /// Invalidates the task's `slab_key` (set to DANGLING) and clears the bitmap
    /// bit. The DANGLING invalidation prevents future stale wakes. The bit clear
    /// prevents a spurious poll if another task set this bit during the same cycle
    /// (between bitmap read and this removal).
    fn remove_task(&mut self, index: u32) -> Slot {
        // SAFETY: Caller guarantees the slot at `index` is occupied.
        let slot = unsafe { self.slab.get_unchecked(index) };
        slot.task.set_slab_key(SlabKey::DANGLING);

        // Clear the bitmap bit in the appropriate bitmap.
        if let (Some(groups), Some(gid)) = (&self.groups, slot.group_id) {
            groups.clear_ready(gid, index);
        } else {
            let word_idx = index as usize / usize::BITS as usize;
            let bit = index as usize % usize::BITS as usize;
            // SAFETY: The bitmap was grown to cover this index during insert().
            let word = unsafe { self.bitmap.get_unchecked(word_idx) };
            word.set(word.get() & !(1 << bit));
        }

        self.slab.remove(index)
    }

    /// Polls specific tasks by their slab keys.
    ///
    /// Used to poll newly-inserted tasks before processing general readiness bits.
    /// Clears the corresponding bitmap bits before polling.
    pub(crate) fn poll_indices(&mut self, keys: &[SlabKey]) {
        for &key in keys {
            let index = key.index;

            // SAFETY: key was returned by insert() in the same cycle. Slot is occupied.
            let slot = unsafe { self.slab.get_unchecked(index) };

            // Clear the ready bit before polling
            if let (Some(groups), Some(gid)) = (&self.groups, slot.group_id) {
                groups.clear_ready(gid, index);
                budget::set(groups.preemption_budget(gid));
            } else {
                let idx = index as usize;
                let word_idx = idx / usize::BITS as usize;
                let bit = idx % usize::BITS as usize;
                // SAFETY: insert() grew the bitmap to cover this index.
                let word = unsafe { self.bitmap.get_unchecked(word_idx) };
                word.set(word.get() & !(1 << bit));
                budget::set(self.preemption_budget);
            }

            // SAFETY: slot.task is in an Arc within the slab — valid Arc allocation.
            let result = unsafe { slot.task.poll() };
            budget::clear();

            if result.is_ready() {
                let slot = self.remove_task(index);
                if let Some(groups) = &mut self.groups {
                    let gid = slot.group_id.unwrap_or(TaskQueueId::DEFAULT);
                    if groups.is_join_group(gid) {
                        groups.decrement_foreground(gid);
                    }
                } else {
                    self.foreground_count -= 1;
                }
            }
        }
    }

    /// Polls all ready tasks by iterating the bitmap inline.
    ///
    /// When groups are active, uses the drain-all loop: selects the group with
    /// the lowest vruntime, drains its entire bitmap, then re-selects.
    /// When groups are not active, uses the flat bitmap scan.
    #[allow(clippy::inline_always)] // profiled hot path: called on every executor loop iteration
    #[allow(clippy::cast_possible_truncation)] // bitmap index to u32 slab key; slab never exceeds u32::MAX
    #[inline(always)]
    pub(crate) fn poll(&mut self) {
        if self.groups.is_some() {
            self.poll_grouped();
        } else {
            self.poll_flat();
        }
    }

    /// Drain-all loop with vruntime ordering (grouped path).
    ///
    /// Each group is drained at most once per call. This prevents infinite looping
    /// when a task in a group wakes itself (e.g. via `yield_now`).
    #[allow(clippy::cast_possible_truncation)] // bitmap index → u32 slab key; slab never exceeds u32::MAX
    fn poll_grouped(&mut self) {
        // The first expect() serves as an entrance guard — panics if groups is
        // unexpectedly None. All subsequent unwrap_unchecked calls in this
        // function rely on the invariant that self.groups remains Some throughout
        // (no code path sets it to None during execution).
        let max_rounds = self
            .groups
            .as_ref()
            .expect("poll_grouped called without groups")
            .groups
            .len();
        let mut rounds = 0;
        // SAFETY: self.groups is Some (entrance guard above, never set to None).
        while let Some(gid) = unsafe { self.groups.as_ref().unwrap_unchecked() }.select_next() {
            rounds += 1;
            if rounds > max_rounds {
                break;
            }
            // SAFETY: self.groups is Some (entrance guard above, never set to None).
            let group_budget =
                unsafe { self.groups.as_ref().unwrap_unchecked() }.preemption_budget(gid);

            // Read bitmap_len once before the loop. The bitmap Vec is never
            // reallocated during poll (no grow_bitmap_for calls while draining),
            // so this length stays valid.
            let gid_idx = gid.0 as usize;
            // SAFETY: self.groups is Some (entrance guard above, never set to None).
            let bitmap_len = unsafe { self.groups.as_ref().unwrap_unchecked() }.groups[gid_idx]
                .bitmap
                .len();
            let mut drained_count = 0u32;

            for word_idx in 0..bitmap_len {
                // SAFETY: self.groups is Some (entrance guard). gid_idx is valid
                // (returned by select_next from the same groups Vec).
                // word_idx < bitmap_len which was read from this bitmap's len().
                // The bitmap is not resized during polling.
                let word = unsafe {
                    self.groups
                        .as_ref()
                        .unwrap_unchecked()
                        .groups
                        .get_unchecked(gid_idx)
                        .bitmap
                        .get_unchecked(word_idx)
                }
                .replace(0);
                if word == 0 {
                    continue;
                }
                let mut bits = word;
                while bits != 0 {
                    let bit = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    #[allow(clippy::cast_possible_truncation)]
                    let task_idx = (word_idx * usize::BITS as usize + bit) as u32;

                    // SAFETY: The bit was set by insert() or context::set_ready(),
                    // both of which ensure the slot is occupied.
                    let slot = unsafe { self.slab.get_unchecked(task_idx) };
                    budget::set(group_budget);
                    // SAFETY: slot.task is in an Arc within the slab.
                    let result = unsafe { slot.task.poll() };
                    budget::clear();
                    drained_count += 1;

                    if result.is_ready() {
                        let slot = self.remove_task(task_idx);
                        let slot_gid = slot.group_id.unwrap_or(TaskQueueId::DEFAULT);
                        // SAFETY: self.groups is Some (entrance guard above).
                        if unsafe { self.groups.as_ref().unwrap_unchecked() }
                            .is_join_group(slot_gid)
                        {
                            // SAFETY: self.groups is Some (entrance guard above).
                            unsafe { self.groups.as_mut().unwrap_unchecked() }
                                .decrement_foreground(slot_gid);
                        }
                    }
                }
            }

            // SAFETY: self.groups is Some (entrance guard above).
            unsafe { self.groups.as_mut().unwrap_unchecked() }.advance_vruntime(gid, drained_count);
        }
    }

    /// Flat bitmap scan (original path, no groups).
    #[allow(clippy::cast_possible_truncation)] // bitmap index → u32 slab key; slab never exceeds u32::MAX
    fn poll_flat(&mut self) {
        for word_idx in 0..self.bitmap.len() {
            // SAFETY: word_idx bounded by self.bitmap.len().
            let word = unsafe { self.bitmap.get_unchecked(word_idx) }.replace(0);
            if word == 0 {
                continue;
            }
            let mut bits = word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let task_idx = (word_idx * usize::BITS as usize + bit) as u32;

                // SAFETY: The bit was set by either insert() or
                // context::set_ready() which verifies the generation. Stale
                // wakers fail the generation check and never set bits.
                let slot = unsafe { self.slab.get_unchecked(task_idx) };

                budget::set(self.preemption_budget);
                // SAFETY: slot.task is in an Arc within the slab.
                let result = unsafe { slot.task.poll() };
                budget::clear();

                if result.is_ready() {
                    let _slot = self.remove_task(task_idx);
                    // Flat path: all tasks are foreground
                    self.foreground_count -= 1;
                }
            }
        }
    }

    /// Returns `true` if all foreground tasks have completed.
    #[allow(clippy::inline_always)] // profiled hot path: checked on every executor loop iteration
    #[inline(always)]
    pub(crate) fn foreground_empty(&self) -> bool {
        if let Some(groups) = &self.groups {
            groups.all_foreground_empty()
        } else {
            self.foreground_count == 0
        }
    }

    /// Returns `true` if any readiness bit is set.
    #[allow(clippy::inline_always)] // profiled hot path: checked on every executor loop iteration
    #[inline(always)]
    pub(crate) fn has_any_ready(&self) -> bool {
        if let Some(groups) = &self.groups {
            groups.has_any_ready()
        } else {
            context::has_any_ready(&self.bitmap)
        }
    }

    /// Returns `true` if the scheduler has no tasks at all.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.slab.is_empty()
    }

    /// Scans all tasks for foreign-woken flags and sets their readiness bits.
    ///
    /// Called only when the notifier indicates a cross-thread wake occurred.
    /// Sets bits directly (bypassing generation check — we know these slots are occupied).
    pub(crate) fn scan_foreign_woken(&mut self) {
        for (index, slot) in self.slab.iter() {
            if slot.task.check_and_clear_foreign_woken() {
                if let (Some(groups), Some(gid)) = (&self.groups, slot.group_id) {
                    groups.mark_ready(gid, index);
                } else {
                    let word_idx = index as usize / usize::BITS as usize;
                    let bit = index as usize % usize::BITS as usize;
                    self.bitmap[word_idx].set(self.bitmap[word_idx].get() | (1 << bit));
                }
            }
        }
    }

    /// Cancels all tasks in `OnExit::Cancel` groups and marks them ready for cleanup.
    pub(crate) fn cancel_background(&mut self) {
        for (index, slot) in self.slab.iter() {
            let should_cancel = if let (Some(groups), Some(gid)) = (&self.groups, slot.group_id) {
                groups.is_cancel_group(gid)
            } else {
                // Flat path: all tasks are foreground (no cancel groups exist)
                false
            };
            if should_cancel {
                slot.task.cancel();
                if let (Some(groups), Some(gid)) = (&self.groups, slot.group_id) {
                    groups.mark_ready(gid, index);
                }
            }
        }
    }

    /// Activates the group scheduler with queues from the given configurations.
    ///
    /// Creates a default group (shares=1000) and one additional group for each
    /// config. Migrates all existing tasks (including the main task) to the
    /// default group.
    pub(crate) fn activate_groups(&mut self, configs: &[TaskQueueConfig]) {
        let mut gs = GroupScheduler::new(self.preemption_budget);
        for config in configs {
            gs.add_group(config, self.preemption_budget);
        }

        // Migrate existing tasks to the default group
        let default_id = gs.default_id();
        for (index, slot) in self.slab.iter() {
            gs.grow_bitmap_for(default_id, index);
            // Copy ready bits from flat bitmap into default group's bitmap
            let word_idx = index as usize / usize::BITS as usize;
            let bit = index as usize % usize::BITS as usize;
            if word_idx < self.bitmap.len() {
                let word = self.bitmap[word_idx].get();
                if word & (1 << bit) != 0 {
                    gs.mark_ready(default_id, index);
                }
            }
            // Set the task's active_bitmap pointer
            slot.task.set_active_bitmap(gs.bitmap(default_id));

            // All pre-existing tasks (in the flat path) were foreground
            gs.increment_foreground(default_id);
        }

        // Mutable pass: set group_id on all existing slots
        for entry in &mut self.slab.entries {
            if let Some(slot) = &mut entry.value {
                slot.group_id = Some(default_id);
            }
        }

        // Track foreground in groups instead of self.foreground_count
        // (existing foreground_count remains for the flat path check)
        self.groups = Some(gs);

        // Keep the flat bitmap alive (non-empty) as the "scheduler alive" sentinel
        // for the TLS check. It won't be used for scheduling when groups are active.
        if self.bitmap.is_empty() {
            self.bitmap.push(Cell::new(0));
            context::update_bitmap(&self.bitmap);
        }
    }

    /// Adds new groups to an already-active group scheduler.
    ///
    /// Called when `spawn_background()` (or `create_task_queue` from within
    /// `block_on`) registers new queue configs after `activate_groups` has
    /// already run.
    ///
    /// If groups are not yet active, this performs the full activation instead.
    pub(crate) fn ensure_groups(&mut self, configs: &[TaskQueueConfig]) {
        if self.groups.is_none() {
            self.activate_groups(configs);
            return;
        }
        let gs = self.groups.as_mut().unwrap();
        // Only add groups that haven't been added yet. Groups are indexed
        // starting at 1 (0 is the default), so existing count = groups.len() - 1.
        let existing_user_groups = gs.groups.len() - 1;
        for config in configs.iter().skip(existing_user_groups) {
            gs.add_group(config, self.preemption_budget);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        budget,
        executor::{
            context,
            notifier::NotifierHandle,
            task::Task,
            task_queue::{OnExit, TaskQueueConfig, TaskQueueId},
        },
    };

    use super::TaskScheduler;

    fn make_task(
        session_key: context::SessionKey,
    ) -> (
        crate::executor::task::TaskRef<'static>,
        crate::executor::task::TaskHandle<'static, ()>,
    ) {
        let (task_ref, handle) = Task::new_pair(async {}, NotifierHandle::default(), session_key);
        // SAFETY: task lives for the duration of the test
        let task_ref = unsafe {
            std::mem::transmute::<
                crate::executor::task::TaskRef<'_>,
                crate::executor::task::TaskRef<'static>,
            >(task_ref)
        };
        (task_ref, handle)
    }

    #[test_log::test]
    fn test_empty_scheduler() {
        let _guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);
        assert!(scheduler.is_empty());
        assert!(scheduler.foreground_empty());
    }

    #[test_log::test]
    fn test_insert_foreground() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);
        let (task_ref, _handle) = make_task(guard.session_key());
        scheduler.insert(task_ref.into_arc(), None);
        assert!(!scheduler.is_empty());
        assert!(!scheduler.foreground_empty());
    }

    #[test_log::test]
    fn test_insert_background_with_cancel_queue() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        // Activate groups with a Cancel-queue
        let configs = [TaskQueueConfig::new("bg").on_exit(OnExit::Cancel)];
        scheduler.activate_groups(&configs);

        let (task_ref, _handle) = make_task(guard.session_key());
        // Queue ID 1 = the Cancel-queue (index 0 is the default Join group)
        scheduler.insert(task_ref.into_arc(), Some(TaskQueueId(1)));
        assert!(!scheduler.is_empty());
        // Task in Cancel-queue does not count as foreground
        assert!(scheduler.foreground_empty());
    }

    #[test_log::test]
    fn test_poll_completes_ready_task() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);
        let (task_ref, _handle) = make_task(guard.session_key());
        scheduler.insert(task_ref.into_arc(), None);

        scheduler.poll();
        assert!(scheduler.is_empty());
        assert!(scheduler.foreground_empty());
    }

    #[test_log::test]
    fn test_poll_skips_non_ready_tasks() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);
        let (task_ref, _handle) = make_task(guard.session_key());
        scheduler.insert(task_ref.into_arc(), None);

        // Clear the bitmap so nothing is ready
        for word in &scheduler.bitmap {
            word.set(0);
        }

        scheduler.poll();
        assert!(!scheduler.is_empty());
    }

    #[test_log::test]
    fn test_cancel_background() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        // Activate groups with a Cancel-queue
        let configs = [TaskQueueConfig::new("bg").on_exit(OnExit::Cancel)];
        scheduler.activate_groups(&configs);

        let (task_ref, _handle) = make_task(guard.session_key());
        scheduler.insert(task_ref.into_arc(), Some(TaskQueueId(1)));

        // Clear ready bits so task is pending
        let groups = scheduler.groups.as_ref().unwrap();
        for word in &groups.groups[1].bitmap {
            word.set(0);
        }

        scheduler.cancel_background();
        scheduler.poll();
        assert!(scheduler.is_empty());
    }

    #[test_log::test]
    fn test_multiple_tasks() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        let (t1, _h1) = make_task(guard.session_key());
        let (t2, _h2) = make_task(guard.session_key());
        let (t3, _h3) = make_task(guard.session_key());

        // All flat-path tasks are foreground
        scheduler.insert(t1.into_arc(), None);
        scheduler.insert(t2.into_arc(), None);
        scheduler.insert(t3.into_arc(), None);

        assert_eq!(scheduler.foreground_count, 3);

        scheduler.poll();
        assert!(scheduler.is_empty());
        assert!(scheduler.foreground_empty());
    }

    #[test_log::test]
    fn test_has_any_ready() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        assert!(!scheduler.has_any_ready());

        let (task_ref, _handle) = make_task(guard.session_key());
        scheduler.insert(task_ref.into_arc(), None);
        assert!(scheduler.has_any_ready());

        scheduler.poll();
        assert!(!scheduler.has_any_ready());
    }

    #[test_log::test]
    fn test_slot_reuse_increments_generation() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        let (t1, _h1) = make_task(guard.session_key());
        let key1 = scheduler.insert(t1.into_arc(), None);
        assert_eq!(key1.generation, 0);

        // Complete and remove the task
        scheduler.poll();

        // Insert another — should reuse slot 0 with generation 1
        let (t2, _h2) = make_task(guard.session_key());
        let key2 = scheduler.insert(t2.into_arc(), None);
        assert_eq!(key2.index, key1.index, "should reuse same index");
        assert_eq!(key2.generation, 1, "generation should increment");
    }

    #[test_log::test]
    fn test_mixed_join_cancel_queues() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        // Create groups: default (Join) + a Cancel-queue + a Join-queue
        let configs = [
            TaskQueueConfig::new("cancel").on_exit(OnExit::Cancel),
            TaskQueueConfig::new("join2").on_exit(OnExit::Join),
        ];
        scheduler.activate_groups(&configs);

        let (t1, _h1) = make_task(guard.session_key());
        let (t2, _h2) = make_task(guard.session_key());

        // Spawn into the Cancel-queue (id=1) and Join-queue (id=2)
        scheduler.insert(t1.into_arc(), Some(TaskQueueId(1)));
        scheduler.insert(t2.into_arc(), Some(TaskQueueId(2)));

        // Only the Join-queue task is foreground
        assert!(!scheduler.foreground_empty());

        // Cancel-queue task doesn't affect foreground_empty
        let groups = scheduler.groups.as_ref().unwrap();
        assert_eq!(groups.groups[1].foreground_count, 0); // Cancel-queue
        assert_eq!(groups.groups[2].foreground_count, 1); // Join-queue
    }

    #[test_log::test]
    fn test_cancel_only_affects_cancel_queues() {
        let guard = context::enter(&crate::executor::Executor::new().unwrap()).unwrap();
        let mut scheduler = TaskScheduler::new(budget::DEFAULT_PREEMPTION_BUDGET);

        let configs = [TaskQueueConfig::new("cancel").on_exit(OnExit::Cancel)];
        scheduler.activate_groups(&configs);

        let (t_join, _h1) = make_task(guard.session_key());
        let (t_cancel, _h2) = make_task(guard.session_key());

        scheduler.insert(t_join.into_arc(), Some(TaskQueueId(0))); // default Join
        scheduler.insert(t_cancel.into_arc(), Some(TaskQueueId(1))); // Cancel

        // Clear all ready bits
        let groups = scheduler.groups.as_ref().unwrap();
        for g in &groups.groups {
            for word in &g.bitmap {
                word.set(0);
            }
        }

        scheduler.cancel_background();
        scheduler.poll();

        // Only the Cancel-queue task was cancelled and polled
        // The Join-queue task remains (not ready, not cancelled)
        assert!(!scheduler.is_empty());
        assert!(!scheduler.foreground_empty());
    }
}
