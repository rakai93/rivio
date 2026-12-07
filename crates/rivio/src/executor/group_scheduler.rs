//! Weighted fair group scheduler with per-group bitmaps and drain-all semantics.
//!
//! [`GroupScheduler`] manages multiple [`TaskGroup`]s, each with its own readiness
//! bitmap and vruntime counter. The scheduler selects the group with the lowest
//! vruntime for draining, providing ordering-based fairness: high-share groups
//! accumulate vruntime slower and are thus selected first more often.
//!
//! This module does NOT poll tasks. It manages group selection and bitmap
//! iteration. [`super::TaskScheduler`] calls into this module to decide which
//! tasks to poll and in what order.

use std::{cell::Cell, rc::Rc, time::Duration};

use super::task_queue::{OnExit, Shares, SharesProvider, TaskQueueId};

/// Estimated executor cycle duration (microseconds) for converting
/// [`SharesProvider::adjustment_period`] into a cycle count.
const CYCLE_DURATION_ESTIMATE_US: u64 = 100;

/// Runtime state for a dynamically-adjusted share provider.
///
/// Groups the provider, its cycle-based gating counters, and the computed
/// cycle interval into a single unit. Present only when the queue was
/// configured with [`TaskQueueConfig::dynamic_shares`](super::task_queue::TaskQueueConfig::dynamic_shares).
struct DynamicShares {
    /// The user-supplied provider that returns current share values.
    provider: Rc<dyn SharesProvider>,
    /// Executor cycles remaining before next recalculation.
    /// Counts down from `adjustment_cycles`; recalculates when it hits 0.
    cycles_until_adjustment: u32,
    /// Number of executor cycles corresponding to one `adjustment_period`.
    adjustment_cycles: u32,
}

/// A scheduling group with its own readiness bitmap.
///
/// Each group tracks which of its tasks are ready via a bitmap (same format as
/// the flat bitmap in `TaskScheduler`). The `vruntime` field drives fair
/// scheduling: after draining, vruntime increases inversely proportional to
/// the group's share weight.
pub(crate) struct TaskGroup {
    pub(crate) bitmap: Vec<Cell<usize>>,
    pub(crate) shares: u32,
    /// Dynamic shares state, if configured. `None` for static shares (zero overhead).
    dynamic: Option<DynamicShares>,
    pub(crate) vruntime: u64,
    pub(crate) preemption_budget: u32,
    #[allow(dead_code)] // used for tracing/debugging in future work
    pub(crate) name: &'static str,
    /// Number of foreground tasks in this group (for exit-condition tracking).
    pub(crate) foreground_count: usize,
    /// Exit behavior for tasks in this group.
    pub(crate) on_exit: OnExit,
    /// Whether this group has latency-sensitive priority.
    pub(crate) latency_sensitive: bool,
}

impl TaskGroup {
    fn new(name: &'static str, shares: u32, preemption_budget: u32, on_exit: OnExit) -> Self {
        Self {
            bitmap: Vec::new(),
            shares,
            dynamic: None,
            vruntime: 0,
            preemption_budget,
            name,
            foreground_count: 0,
            on_exit,
            latency_sensitive: false,
        }
    }

    /// Returns `true` if any readiness bit is set in this group.
    #[inline]
    fn has_ready(&self) -> bool {
        self.bitmap.iter().any(|w| w.get() != 0)
    }
}

/// Weighted fair scheduler managing multiple task groups.
///
/// Created lazily by [`super::TaskScheduler::activate_groups`] when the first
/// task queue is configured. Once active, all task scheduling decisions flow
/// through this struct.
pub(crate) struct GroupScheduler {
    pub(super) groups: Vec<TaskGroup>,
    /// Identifier of the default group (always index 0).
    default_id: TaskQueueId,
}

impl GroupScheduler {
    /// Creates a new group scheduler with one default group.
    ///
    /// The default group has shares=1000, `OnExit::Join`, and uses the provided
    /// preemption budget.
    pub(crate) fn new(preemption_budget: u32) -> Self {
        let default_group = TaskGroup::new("default", 1000, preemption_budget, OnExit::Join);
        Self {
            groups: vec![default_group],
            default_id: TaskQueueId::DEFAULT,
        }
    }

    /// Adds a new group from the given configuration.
    ///
    /// Returns the assigned [`TaskQueueId`] for the new group.
    #[allow(clippy::cast_possible_truncation)] // groups.len() never exceeds u16::MAX
    pub(crate) fn add_group(
        &mut self,
        config: &super::task_queue::TaskQueueConfig,
        preemption_budget: u32,
    ) -> TaskQueueId {
        let budget = config.preemption_budget.unwrap_or(preemption_budget);
        let (shares, dynamic) = match &config.shares {
            Shares::Static(s) => (*s, None),
            Shares::Dynamic(p) => {
                let initial = p.shares().max(1);
                let cycles = Self::duration_to_cycles(p.adjustment_period());
                let dynamic = DynamicShares {
                    provider: p.clone(),
                    cycles_until_adjustment: cycles,
                    adjustment_cycles: cycles,
                };
                (initial, Some(dynamic))
            }
        };
        let mut group = TaskGroup::new(config.name, shares, budget, config.on_exit);
        group.dynamic = dynamic;
        group.latency_sensitive = config.latency_sensitive;
        let id = TaskQueueId(self.groups.len() as u16);
        self.groups.push(group);
        id
    }

    /// Returns the default group identifier.
    #[inline]
    pub(crate) fn default_id(&self) -> TaskQueueId {
        self.default_id
    }

    /// Sets a ready bit for the given task index in the specified group's bitmap.
    ///
    /// Grows the bitmap if necessary.
    #[inline]
    pub(crate) fn mark_ready(&self, id: TaskQueueId, index: u32) {
        let group = &self.groups[id.0 as usize];
        let idx = index as usize;
        let word_idx = idx / usize::BITS as usize;
        let bit = idx % usize::BITS as usize;

        if word_idx < group.bitmap.len() {
            // SAFETY: word_idx bounds checked above.
            let word = &group.bitmap[word_idx];
            word.set(word.get() | (1 << bit));
        }
        // If word_idx >= bitmap.len(), the bitmap hasn't been grown yet for this
        // index. This can happen during migration; the caller should call
        // grow_bitmap_for first.
    }

    /// Ensures the group's bitmap is large enough to hold the given index.
    pub(crate) fn grow_bitmap_for(&mut self, id: TaskQueueId, index: u32) {
        let group = &mut self.groups[id.0 as usize];
        let word_idx = index as usize / usize::BITS as usize;
        if word_idx >= group.bitmap.len() {
            group.bitmap.resize_with(word_idx + 1, || Cell::new(0));
        }
    }

    /// Clears a ready bit in the specified group's bitmap.
    ///
    /// Used when removing a task from the scheduler (task completed or cancelled).
    #[inline]
    pub(crate) fn clear_ready(&self, id: TaskQueueId, index: u32) {
        let group = &self.groups[id.0 as usize];
        let idx = index as usize;
        let word_idx = idx / usize::BITS as usize;
        let bit = idx % usize::BITS as usize;
        if word_idx < group.bitmap.len() {
            let word = &group.bitmap[word_idx];
            word.set(word.get() & !(1 << bit));
        }
    }

    /// Selects the next group to drain.
    ///
    /// Latency-sensitive groups with ready tasks are always selected first,
    /// ordered by vruntime among themselves. If no latency-sensitive group is
    /// ready, falls back to the standard minimum-vruntime selection across all
    /// groups.
    ///
    /// Returns `None` if no group has any ready tasks.
    #[allow(clippy::cast_possible_truncation)] // groups.len() never exceeds u16::MAX
    #[inline]
    pub(crate) fn select_next(&self) -> Option<TaskQueueId> {
        let mut min_vrt_latency = u64::MAX;
        let mut min_idx_latency = None;
        let mut min_vrt = u64::MAX;
        let mut min_idx = None;

        for (i, g) in self.groups.iter().enumerate() {
            if !g.has_ready() {
                continue;
            }
            if g.latency_sensitive && g.vruntime < min_vrt_latency {
                min_vrt_latency = g.vruntime;
                min_idx_latency = Some(TaskQueueId(i as u16));
            }
            if g.vruntime < min_vrt {
                min_vrt = g.vruntime;
                min_idx = Some(TaskQueueId(i as u16));
            }
        }

        min_idx_latency.or(min_idx)
    }

    /// Updates the vruntime of a group after draining.
    ///
    /// Formula: `vruntime += drained_count * 1000 / shares`
    ///
    /// Groups with higher shares accumulate vruntime more slowly, causing them
    /// to be selected more often by `select_next`.
    ///
    /// If the group has a dynamic shares provider, this also handles periodic
    /// recalculation gated by the provider's adjustment period.
    #[inline]
    pub(crate) fn advance_vruntime(&mut self, id: TaskQueueId, drained_count: u32) {
        let group = &mut self.groups[id.0 as usize];
        if let Some(dynamic) = &mut group.dynamic {
            dynamic.cycles_until_adjustment -= 1;
            if dynamic.cycles_until_adjustment == 0 {
                group.shares = dynamic.provider.shares().max(1);
                dynamic.cycles_until_adjustment = dynamic.adjustment_cycles;
            }
        }
        group.vruntime += u64::from(drained_count) * 1000 / u64::from(group.shares);
    }

    /// Returns `true` if any group has ready tasks.
    #[inline]
    pub(crate) fn has_any_ready(&self) -> bool {
        self.groups.iter().any(TaskGroup::has_ready)
    }

    /// Returns the raw bitmap pointer for a group.
    ///
    /// This pointer is stored on tasks so that wakers can write ready bits
    /// directly to the correct group's bitmap without a lookup.
    ///
    /// # Safety contract
    ///
    /// The returned pointer is valid as long as the `GroupScheduler` is alive.
    /// Callers must not dereference it after the scheduler is dropped. The TLS
    /// `ctx.bitmap.is_empty()` check in `context::set_ready` serves as the
    /// "scheduler alive" sentinel.
    #[inline]
    pub(crate) fn bitmap(&self, id: TaskQueueId) -> *const [Cell<usize>] {
        let group = &self.groups[id.0 as usize];
        std::ptr::from_ref::<[Cell<usize>]>(&group.bitmap)
    }

    /// Returns the preemption budget for a group.
    #[inline]
    pub(crate) fn preemption_budget(&self, id: TaskQueueId) -> u32 {
        self.groups[id.0 as usize].preemption_budget
    }

    /// Increments the foreground count for a group.
    #[inline]
    pub(crate) fn increment_foreground(&mut self, id: TaskQueueId) {
        self.groups[id.0 as usize].foreground_count += 1;
    }

    /// Decrements the foreground count for a group.
    #[inline]
    pub(crate) fn decrement_foreground(&mut self, id: TaskQueueId) {
        self.groups[id.0 as usize].foreground_count -= 1;
    }

    /// Returns `true` if all groups with `OnExit::Join` have zero foreground tasks.
    #[inline]
    pub(crate) fn all_foreground_empty(&self) -> bool {
        self.groups
            .iter()
            .filter(|g| g.on_exit == OnExit::Join)
            .all(|g| g.foreground_count == 0)
    }

    /// Returns `true` if the given group has `OnExit::Cancel`.
    #[inline]
    pub(crate) fn is_cancel_group(&self, id: TaskQueueId) -> bool {
        self.groups[id.0 as usize].on_exit == OnExit::Cancel
    }

    /// Returns `true` if the given group has `OnExit::Join`.
    #[inline]
    pub(crate) fn is_join_group(&self, id: TaskQueueId) -> bool {
        self.groups[id.0 as usize].on_exit == OnExit::Join
    }

    /// Converts an adjustment period duration into a cycle count.
    ///
    /// Uses [`CYCLE_DURATION_ESTIMATE_US`] as the estimated duration of one
    /// executor cycle. The result is clamped to at least 1.
    fn duration_to_cycles(period: Duration) -> u32 {
        #[allow(clippy::cast_possible_truncation)]
        // as_micros() is u128; durations this large are unrealistic
        let micros = period.as_micros() as u64;
        let cycles = micros / CYCLE_DURATION_ESTIMATE_US;
        #[allow(clippy::cast_possible_truncation)] // clamped to u32::MAX
        let cycles = cycles.clamp(1, u64::from(u32::MAX)) as u32;
        cycles
    }
}

#[cfg(test)]
mod tests {
    use crate::executor::task_queue::TaskQueueConfig;

    use super::*;

    #[test_log::test]
    fn test_new_has_default_group() {
        let gs = GroupScheduler::new(128);
        assert_eq!(gs.default_id(), TaskQueueId::DEFAULT);
        assert_eq!(gs.groups.len(), 1);
        assert_eq!(gs.groups[0].name, "default");
        assert_eq!(gs.groups[0].shares, 1000);
        assert_eq!(gs.groups[0].preemption_budget, 128);
    }

    #[test_log::test]
    fn test_add_group() {
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("serving").shares(500);
        let id = gs.add_group(&config, 128);
        assert_eq!(id, TaskQueueId(1));
        assert_eq!(gs.groups[1].name, "serving");
        assert_eq!(gs.groups[1].shares, 500);
        assert_eq!(gs.groups[1].preemption_budget, 128);
    }

    #[test_log::test]
    fn test_add_group_custom_budget() {
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("bg").shares(100).preemption_budget(64);
        let id = gs.add_group(&config, 128);
        assert_eq!(gs.groups[id.0 as usize].preemption_budget, 64);
    }

    #[test_log::test]
    fn test_mark_ready_and_has_any_ready() {
        let mut gs = GroupScheduler::new(128);
        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 5);
        assert!(!gs.has_any_ready());

        gs.mark_ready(TaskQueueId::DEFAULT, 5);
        assert!(gs.has_any_ready());
    }

    #[test_log::test]
    fn test_clear_ready() {
        let mut gs = GroupScheduler::new(128);
        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 3);
        gs.mark_ready(TaskQueueId::DEFAULT, 3);
        assert!(gs.has_any_ready());

        gs.clear_ready(TaskQueueId::DEFAULT, 3);
        assert!(!gs.has_any_ready());
    }

    #[test_log::test]
    fn test_select_next_min_vruntime() {
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("bg").shares(100);
        let bg_id = gs.add_group(&config, 128);

        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 0);
        gs.grow_bitmap_for(bg_id, 0);
        gs.mark_ready(TaskQueueId::DEFAULT, 0);
        gs.mark_ready(bg_id, 0);

        // Both at vruntime 0, default is first in iteration order
        let next = gs.select_next().unwrap();
        assert_eq!(next, TaskQueueId::DEFAULT);

        // Advance default's vruntime
        gs.advance_vruntime(TaskQueueId::DEFAULT, 10);
        // Now bg has lower vruntime (0 < 10)
        gs.mark_ready(TaskQueueId::DEFAULT, 0);
        let next = gs.select_next().unwrap();
        assert_eq!(next, bg_id);
    }

    #[test_log::test]
    fn test_select_next_skips_empty_groups() {
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("bg").shares(100);
        let bg_id = gs.add_group(&config, 128);

        // Only bg has ready tasks
        gs.grow_bitmap_for(bg_id, 0);
        gs.mark_ready(bg_id, 0);

        let next = gs.select_next().unwrap();
        assert_eq!(next, bg_id);
    }

    #[test_log::test]
    fn test_select_next_none_when_all_empty() {
        let gs = GroupScheduler::new(128);
        assert_eq!(gs.select_next(), None);
    }

    #[test_log::test]
    #[allow(clippy::cast_possible_truncation)]
    fn test_drain_bitmap_directly() {
        let mut gs = GroupScheduler::new(128);
        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 130);
        gs.mark_ready(TaskQueueId::DEFAULT, 3);
        gs.mark_ready(TaskQueueId::DEFAULT, 64);
        gs.mark_ready(TaskQueueId::DEFAULT, 130);

        // Drain the group's bitmap inline (same logic as poll_grouped)
        let group = &gs.groups[TaskQueueId::DEFAULT.0 as usize];
        let mut indices = Vec::new();

        for (word_idx, word_cell) in group.bitmap.iter().enumerate() {
            let word = word_cell.replace(0);
            if word == 0 {
                continue;
            }
            let mut bits = word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let task_idx = (word_idx * usize::BITS as usize + bit) as u32;
                indices.push(task_idx);
            }
        }
        assert_eq!(indices, vec![3, 64, 130]);
        assert!(!gs.has_any_ready());
    }

    #[test_log::test]
    fn test_advance_vruntime_formula() {
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("bg").shares(100);
        let bg_id = gs.add_group(&config, 128);

        // Default: shares=1000, drain 5 tasks → vruntime += 5*1000/1000 = 5
        gs.advance_vruntime(TaskQueueId::DEFAULT, 5);
        assert_eq!(gs.groups[0].vruntime, 5);

        // bg: shares=100, drain 5 tasks → vruntime += 5*1000/100 = 50
        gs.advance_vruntime(bg_id, 5);
        assert_eq!(gs.groups[1].vruntime, 50);
    }

    #[test_log::test]
    fn test_foreground_tracking() {
        let mut gs = GroupScheduler::new(128);
        assert!(gs.all_foreground_empty());

        gs.increment_foreground(TaskQueueId::DEFAULT);
        assert!(!gs.all_foreground_empty());

        gs.decrement_foreground(TaskQueueId::DEFAULT);
        assert!(gs.all_foreground_empty());
    }

    #[test_log::test]
    fn test_bitmap_returns_valid_pointer() {
        let mut gs = GroupScheduler::new(128);
        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 10);
        let ptr = gs.bitmap(TaskQueueId::DEFAULT);
        // SAFETY: We're on the same thread and scheduler is alive.
        let slice = unsafe { &*ptr };
        assert_ne!(slice, []);
    }

    #[test_log::test]
    fn test_drain_all_ordering_fairness() {
        // Simulate multiple drain cycles and verify high-share group gets
        // selected first more often.
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("bg").shares(100);
        let bg_id = gs.add_group(&config, 128);

        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 0);
        gs.grow_bitmap_for(bg_id, 0);

        let mut default_first = 0u32;
        for _ in 0..100 {
            // Both groups get one task ready
            gs.mark_ready(TaskQueueId::DEFAULT, 0);
            gs.mark_ready(bg_id, 0);

            // Which gets selected first?
            let first = gs.select_next().unwrap();
            if first == TaskQueueId::DEFAULT {
                default_first += 1;
            }

            // Drain both (clear their bitmaps)
            gs.groups[TaskQueueId::DEFAULT.0 as usize].bitmap[0].set(0);
            gs.advance_vruntime(TaskQueueId::DEFAULT, 1);
            gs.groups[bg_id.0 as usize].bitmap[0].set(0);
            gs.advance_vruntime(bg_id, 1);
        }

        // Default (shares=1000) should be selected first in the vast majority
        // of cycles because it accumulates vruntime 10x slower than bg (shares=100).
        assert!(
            default_first >= 90,
            "expected default group first >=90% of the time, got {default_first}%"
        );
    }

    #[test_log::test]
    fn test_latency_sensitive_selected_first() {
        // A latency-sensitive group with HIGHER vruntime is still selected
        // before a non-sensitive group with lower vruntime.
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("serving")
            .shares(100)
            .latency_sensitive(true);
        let serving_id = gs.add_group(&config, 128);

        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 0);
        gs.grow_bitmap_for(serving_id, 0);
        gs.mark_ready(TaskQueueId::DEFAULT, 0);
        gs.mark_ready(serving_id, 0);

        // Give serving a higher vruntime than default
        gs.advance_vruntime(serving_id, 100);
        assert!(
            gs.groups[serving_id.0 as usize].vruntime > gs.groups[0].vruntime,
            "precondition: serving vruntime must exceed default"
        );

        // Despite higher vruntime, latency-sensitive group is selected first
        let next = gs.select_next().unwrap();
        assert_eq!(
            next, serving_id,
            "latency-sensitive group must be selected despite higher vruntime"
        );
    }

    #[test_log::test]
    fn test_multiple_latency_sensitive_ordered_by_vruntime() {
        // When two latency-sensitive groups are ready, the one with lower
        // vruntime is selected first.
        let mut gs = GroupScheduler::new(128);
        let config_a = TaskQueueConfig::new("a")
            .shares(500)
            .latency_sensitive(true);
        let config_b = TaskQueueConfig::new("b")
            .shares(500)
            .latency_sensitive(true);
        let id_a = gs.add_group(&config_a, 128);
        let id_b = gs.add_group(&config_b, 128);

        gs.grow_bitmap_for(id_a, 0);
        gs.grow_bitmap_for(id_b, 0);
        gs.mark_ready(id_a, 0);
        gs.mark_ready(id_b, 0);

        // Both at vruntime 0 — first in iteration order wins (id_a)
        assert_eq!(
            gs.select_next().unwrap(),
            id_a,
            "equal vruntime: iteration order breaks tie"
        );

        // Advance id_a's vruntime so id_b has lower
        gs.advance_vruntime(id_a, 10);
        gs.mark_ready(id_a, 0);
        assert_eq!(
            gs.select_next().unwrap(),
            id_b,
            "lower vruntime group must be selected"
        );
    }

    #[test_log::test]
    fn test_non_sensitive_selected_when_no_latency_ready() {
        // When no latency-sensitive group has ready tasks, standard vruntime
        // ordering applies.
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("serving")
            .shares(100)
            .latency_sensitive(true);
        let serving_id = gs.add_group(&config, 128);

        gs.grow_bitmap_for(TaskQueueId::DEFAULT, 0);
        gs.grow_bitmap_for(serving_id, 0);

        // Only default (non-sensitive) has a ready task
        gs.mark_ready(TaskQueueId::DEFAULT, 0);

        let next = gs.select_next().unwrap();
        assert_eq!(
            next,
            TaskQueueId::DEFAULT,
            "non-sensitive group must be selected when no latency-sensitive is ready"
        );
    }

    struct MockProvider {
        value: Rc<Cell<u32>>,
    }

    impl MockProvider {
        fn new(initial: u32) -> (Self, Rc<Cell<u32>>) {
            let cell = Rc::new(Cell::new(initial));
            (
                Self {
                    value: cell.clone(),
                },
                cell,
            )
        }
    }

    impl SharesProvider for MockProvider {
        fn shares(&self) -> u32 {
            self.value.get()
        }

        fn adjustment_period(&self) -> Duration {
            // 100µs per cycle × 10 cycles = 1ms
            Duration::from_millis(1)
        }
    }

    #[test_log::test]
    fn test_dynamic_shares_recalculated_after_period() {
        let (provider, cell) = MockProvider::new(500);
        let config = TaskQueueConfig::new("adaptive").dynamic_shares(provider);
        let mut gs = GroupScheduler::new(128);
        let id = gs.add_group(&config, 128);

        assert_eq!(gs.groups[id.0 as usize].shares, 500);

        // Change the provider's value
        cell.set(800);

        // Advance vruntime enough times to exhaust the adjustment period.
        // 1ms / 100µs = 10 cycles. The counter starts at 10. Each advance
        // decrements it. After 10 advances, the next one triggers recalculation.
        let cycles = gs.groups[id.0 as usize]
            .dynamic
            .as_ref()
            .unwrap()
            .adjustment_cycles;
        for _ in 0..cycles {
            gs.advance_vruntime(id, 1);
        }

        // Now the shares should have been recalculated
        assert_eq!(
            gs.groups[id.0 as usize].shares, 800,
            "shares must update to provider's new value after adjustment period"
        );
    }

    #[test_log::test]
    fn test_dynamic_shares_floor_prevents_zero() {
        let (provider, _cell) = MockProvider::new(0);
        let config = TaskQueueConfig::new("zero").dynamic_shares(provider);
        let mut gs = GroupScheduler::new(128);
        let id = gs.add_group(&config, 128);

        // Initial value floors at 1
        assert_eq!(
            gs.groups[id.0 as usize].shares, 1,
            "shares must be floored to 1 when provider returns 0"
        );

        // After recalculation, still floored
        let cycles = gs.groups[id.0 as usize]
            .dynamic
            .as_ref()
            .unwrap()
            .adjustment_cycles;
        for _ in 0..cycles {
            gs.advance_vruntime(id, 1);
        }
        assert_eq!(
            gs.groups[id.0 as usize].shares, 1,
            "shares must remain floored to 1 after recalculation"
        );
    }

    #[test_log::test]
    fn test_static_shares_no_dynamic_state() {
        let mut gs = GroupScheduler::new(128);
        let config = TaskQueueConfig::new("static").shares(500);
        let id = gs.add_group(&config, 128);

        assert!(
            gs.groups[id.0 as usize].dynamic.is_none(),
            "static group must have no dynamic state"
        );

        // Advancing vruntime many times should not change shares
        for _ in 0..100 {
            gs.advance_vruntime(id, 1);
        }
        assert_eq!(gs.groups[id.0 as usize].shares, 500);
    }

    #[test_log::test]
    fn test_dynamic_shares_not_recalculated_before_period() {
        let (provider, cell) = MockProvider::new(500);
        let config = TaskQueueConfig::new("adaptive").dynamic_shares(provider);
        let mut gs = GroupScheduler::new(128);
        let id = gs.add_group(&config, 128);

        cell.set(999);

        // Advance fewer cycles than the adjustment period
        let cycles = gs.groups[id.0 as usize]
            .dynamic
            .as_ref()
            .unwrap()
            .adjustment_cycles;
        for _ in 0..(cycles - 1) {
            gs.advance_vruntime(id, 1);
        }

        // Shares should still be the initial value
        assert_eq!(
            gs.groups[id.0 as usize].shares, 500,
            "shares must not update before adjustment period elapses"
        );
    }

    #[test_log::test]
    fn test_dynamic_shares_vruntime_uses_updated_value() {
        let (provider, cell) = MockProvider::new(1000);
        let config = TaskQueueConfig::new("adaptive").dynamic_shares(provider);
        let mut gs = GroupScheduler::new(128);
        let id = gs.add_group(&config, 128);

        // Advance past the adjustment period to trigger recalculation with new value
        cell.set(500);
        let cycles = gs.groups[id.0 as usize]
            .dynamic
            .as_ref()
            .unwrap()
            .adjustment_cycles;
        for _ in 0..cycles {
            gs.advance_vruntime(id, 1);
        }
        assert_eq!(gs.groups[id.0 as usize].shares, 500);

        // Now drain with the new share value: vruntime += 10 * 1000 / 500 = 20
        let vrt_before = gs.groups[id.0 as usize].vruntime;
        gs.advance_vruntime(id, 10);
        let delta = gs.groups[id.0 as usize].vruntime - vrt_before;
        assert_eq!(delta, 20, "vruntime must use the updated share value");
    }

    #[test_log::test]
    fn test_duration_to_cycles() {
        // 1ms → 1000µs / 100µs = 10 cycles
        assert_eq!(
            GroupScheduler::duration_to_cycles(Duration::from_millis(1)),
            10
        );
        // 10ms → 100 cycles
        assert_eq!(
            GroupScheduler::duration_to_cycles(Duration::from_millis(10)),
            100
        );
        // Very short → clamped to 1
        assert_eq!(
            GroupScheduler::duration_to_cycles(Duration::from_nanos(1)),
            1
        );
        // Zero → clamped to 1
        assert_eq!(GroupScheduler::duration_to_cycles(Duration::ZERO), 1);
    }
}
