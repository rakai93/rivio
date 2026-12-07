//! Thread-local executor context.
//!
//! Manages all per-thread state needed by the executor in a **single** TLS cell:
//! - **Executor pointer** — raw `*const Shared` with one held Rc refcount
//! - **Readiness bitmap pointer** — for wakers to set task ready bits
//! - **Session key** — uniquely identifies a (thread, `block_on` invocation) pair;
//!   combined thread identity + generation in one u64 for a single comparison
//!
//! All state lives in [`CONTEXT`]: a `Cell<Option<Context>>`. This is accessed on
//! every wake (hot path) and on every I/O buffer allocation (via [`with_current`]).
//! No `RefCell`, no borrow tracking — just a single `Cell::get()`.

use std::{
    cell::Cell,
    marker::PhantomData,
    mem::ManuallyDrop,
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
};

use super::{Executor, Shared, task_scheduler::SlabKey};

/// Global counter: each `enter()` call gets a unique session key.
/// One atomic increment per `block_on` invocation (cold path).
static NEXT_SESSION: AtomicU64 = AtomicU64::new(1); // start at 1; 0 = INVALID

/// Uniquely identifies a `block_on` session across all threads and invocations.
///
/// A single `u64` comparison in the wake path validates both thread identity
/// and session liveness — no separate thread ID check needed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SessionKey(u64);

impl SessionKey {
    /// Sentinel: no valid session. Used before a task is inserted or after exit.
    pub const INVALID: Self = Self(0);
}

/// All per-thread executor state in a single `Copy` struct.
///
/// # Invariants
///
/// - `shared` holds one Rc refcount (acquired via `Rc::into_raw` on enter,
///   released via `Rc::from_raw` on guard drop). Null when inactive.
/// - `bitmap` is either null (inactive / guard dropped) or points to the
///   scheduler's `Vec<Cell<usize>>` allocation. Valid as long as `session_key`
///   matches and no reallocation occurred since the last [`update_bitmap`].
#[derive(Clone, Copy)]
struct Context {
    /// Holds one Rc refcount. Null when no executor is active.
    shared: *const Shared,
    /// Fat pointer to scheduler's bitmap slice. Null when inactive.
    bitmap: *const [Cell<usize>],
    /// Identifies this (thread, `block_on` session) pair.
    session_key: SessionKey,
}

/// An empty context that signals no active executor.
const EMPTY_CONTEXT: Context = Context {
    shared: std::ptr::null(),
    bitmap: std::ptr::slice_from_raw_parts(std::ptr::null(), 0),
    session_key: SessionKey::INVALID,
};

thread_local! {
    static CONTEXT: Cell<Context> = const { Cell::new(EMPTY_CONTEXT) };
}

/// RAII guard that deactivates the executor context on drop.
///
/// Returned by [`enter`] and must be held for the duration of `block_on`.
/// Drop invalidates the bitmap pointer, releases the held Rc refcount,
/// and marks the context as inactive.
#[must_use = "the executor context is deactivated when the guard is dropped"]
pub(crate) struct ContextGuard {
    session_key: SessionKey,
    _not_send: PhantomData<*const ()>,
}

impl ContextGuard {
    /// Returns the session key for this executor session.
    #[inline]
    pub fn session_key(&self) -> SessionKey {
        self.session_key
    }
}

impl Drop for ContextGuard {
    fn drop(&mut self) {
        CONTEXT.with(|cell| {
            let ctx = cell.get();

            // Invalidate pointers first (bitmap may be freed soon by TaskScheduler::drop)
            cell.set(Context {
                bitmap: std::ptr::slice_from_raw_parts(std::ptr::null(), 0),
                shared: std::ptr::null(),
                ..ctx
            });

            // Release the Rc refcount acquired in enter()
            if !ctx.shared.is_null() {
                // SAFETY: shared was produced by Rc::into_raw in enter() and holds
                // exactly one strong refcount that we now consume.
                drop(unsafe { Rc::from_raw(ctx.shared) });
            }
        });
    }
}

/// Error returned if a runtime is already entered.
#[derive(Debug, thiserror::Error)]
#[error("an executor is already entered in the current thread")]
pub struct AlreadyEntered;

/// Enters the executor context for the current thread.
///
/// Computes a new [`SessionKey`], stores the executor's Rc pointer (one refcount
/// held), and returns a guard. Only one executor may be active per thread;
/// returns [`AlreadyEntered`] if one is already entered.
pub(crate) fn enter(executor: &Executor) -> Result<ContextGuard, AlreadyEntered> {
    CONTEXT.with(|cell| {
        let prev = cell.get();

        // Reject if already active (non-null shared pointer means entered)
        if !prev.shared.is_null() {
            return Err(AlreadyEntered);
        }

        // Allocate a globally unique session key (one atomic increment, cold path).
        let session_key = SessionKey(NEXT_SESSION.fetch_add(1, Ordering::Relaxed));

        // Acquire one Rc refcount for the duration of the guard's lifetime.
        // SAFETY: Rc::into_raw produces a valid pointer; clone ensures +1 refcount.
        let shared_ptr = Rc::into_raw(executor.shared.clone());

        cell.set(Context {
            shared: shared_ptr,
            bitmap: std::ptr::slice_from_raw_parts(std::ptr::null(), 0),
            session_key,
        });

        Ok(ContextGuard {
            session_key,
            _not_send: PhantomData,
        })
    })
}

/// Returns a handle to the currently entered executor, if any.
///
/// Clones the Rc (increments refcount). Use [`with_current`] to avoid the clone.
pub fn current() -> Option<Executor> {
    let ctx = CONTEXT.get();
    if ctx.shared.is_null() {
        return None;
    }
    // SAFETY: shared is valid (guard alive, refcount held). We increment the
    // strong count first, then from_raw wraps it in an Rc without adding another.
    unsafe { Rc::increment_strong_count(ctx.shared) };
    Some(Executor {
        // SAFETY: shared pointer is valid (see above); the new Rc owns the
        // refcount we just incremented.
        shared: unsafe { Rc::from_raw(ctx.shared) },
    })
}

/// Calls `f` with a reference to the currently entered executor.
#[allow(clippy::inline_always)] // profiled hot path: called on every IoBuffer allocation
#[inline(always)]
pub fn with_current<F, R>(f: F) -> Option<R>
where
    F: FnOnce(&Executor) -> R,
{
    let ctx = CONTEXT.get();
    if ctx.shared.is_null() {
        return None;
    }
    // SAFETY: shared holds one Rc refcount (guard alive). ManuallyDrop ensures
    // we don't decrement it when the temporary Executor goes out of scope.
    let executor = ManuallyDrop::new(Executor {
        // SAFETY: Rc::from_raw reconstructs the Rc without changing the refcount;
        // ManuallyDrop above prevents Drop from consuming it.
        shared: unsafe { Rc::from_raw(ctx.shared) },
    });
    Some(f(&executor))
}

/// Returns the current session key, or [`SessionKey::INVALID`] if no executor is active.
///
/// Used by the spawn path to tag new tasks.
#[inline]
pub(crate) fn current_session_key() -> SessionKey {
    CONTEXT.get().session_key
}

/// Updates the bitmap pointer in the context.
///
/// Must be called after the scheduler's bitmap Vec is (re-)allocated.
/// Passing `&[]` invalidates the pointer (used by `TaskScheduler::Drop`).
#[inline]
pub(crate) fn update_bitmap(bitmap: &[Cell<usize>]) {
    CONTEXT.with(|cell| {
        let mut ctx = cell.get();
        ctx.bitmap = std::ptr::from_ref(bitmap);
        cell.set(ctx);
    });
}

/// Attempts to set a readiness bit in the task's active bitmap.
///
/// Returns `true` if the bit was set (same session, scheduler alive).
/// Returns `false` if the caller should fall through to the foreign-wake path.
///
/// # Precondition
///
/// The caller (`Task::wake`) must have already verified `slab_key != DANGLING`.
///
/// # Safety contract
///
/// The `active_bitmap` pointer is valid because:
/// 1. The session check proves we're on the same thread in the same `block_on`
/// 2. The `ctx.bitmap.is_empty()` sentinel check proves the scheduler is still alive
///    (`TaskScheduler::drop` sets it to `&[]` before freeing any memory)
/// 3. The scheduler owns all bitmaps (flat and group) — alive scheduler = alive bitmaps
/// 4. [`update_bitmap`] was called after any Vec reallocation
#[allow(clippy::inline_always)] // profiled hot path: called on every task wake
#[inline(always)]
pub(crate) fn set_ready(
    session_key: SessionKey,
    key: SlabKey,
    active_bitmap: *const [Cell<usize>],
) -> bool {
    let ctx = CONTEXT.get();
    // Single u64 comparison: validates both thread identity and session generation.
    if ctx.session_key != session_key {
        return false;
    }
    // "Scheduler alive" sentinel: TaskScheduler::drop sets ctx.bitmap to &[]
    // before any bitmap memory is freed.
    // SAFETY: ctx.bitmap validity guaranteed by ContextGuard lifetime.
    let sentinel = unsafe { &*ctx.bitmap };
    if sentinel.is_empty() {
        return false;
    }
    // SAFETY: Scheduler is alive (sentinel non-empty) → all bitmaps are valid.
    // The bitmap was grown to cover key.index in TaskScheduler::insert.
    let bitmap = unsafe { &*active_bitmap };
    let index = key.index as usize;
    let word_idx = index / usize::BITS as usize;
    let bit = index % usize::BITS as usize;
    // SAFETY: Bitmap was grown to cover key.index in TaskScheduler::insert.
    // The DANGLING check in Task::wake ensures we never reach here with an
    // out-of-bounds index.
    let word = unsafe { bitmap.get_unchecked(word_idx) };
    word.set(word.get() | (1 << bit));
    true
}

/// Returns `true` if any readiness bit is set in the bitmap.
#[allow(clippy::inline_always)] // profiled hot path: checked on every executor loop iteration
#[inline(always)]
pub(crate) fn has_any_ready(bitmap: &[Cell<usize>]) -> bool {
    bitmap.iter().any(|w| w.get() != 0)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn make_bitmap(len: usize) -> Vec<Cell<usize>> {
        vec![Cell::new(0); len]
    }

    fn make_executor() -> Executor {
        Executor::new().expect("failed to create executor")
    }

    fn key(index: u32) -> SlabKey {
        SlabKey {
            index,
            generation: 0,
        }
    }

    #[test_log::test]
    fn test_enter_produces_different_session_keys() {
        let ex = make_executor();
        let guard1 = enter(&ex).unwrap();
        let sk1 = guard1.session_key();
        drop(guard1);

        let guard2 = enter(&ex).unwrap();
        let sk2 = guard2.session_key();
        assert_ne!(sk1, sk2, "each enter should produce a unique session key");
    }

    #[test_log::test]
    fn test_enter_fails_when_already_entered() {
        let ex = make_executor();
        let _guard = enter(&ex).unwrap();
        assert!(enter(&ex).is_err());
    }

    #[test_log::test]
    fn test_current_returns_executor_while_entered() {
        let ex = make_executor();
        let _guard = enter(&ex).unwrap();
        assert_eq!(current().unwrap(), ex);
    }

    #[test_log::test]
    fn test_current_returns_none_after_exit() {
        let ex = make_executor();
        {
            let _guard = enter(&ex).unwrap();
        }
        assert!(current().is_none());
    }

    #[test_log::test]
    fn test_set_ready_requires_active() {
        CONTEXT.with(|cell| cell.set(EMPTY_CONTEXT));
        let bitmap = make_bitmap(1);
        let bitmap_ptr = std::ptr::from_ref::<[Cell<usize>]>(&bitmap);
        assert!(!set_ready(SessionKey::INVALID, key(0), bitmap_ptr));
    }

    #[test_log::test]
    fn test_set_ready_requires_matching_session() {
        let ex = make_executor();
        let guard = enter(&ex).unwrap();
        let bitmap = make_bitmap(1);
        update_bitmap(&bitmap);
        let bitmap_ptr = std::ptr::from_ref::<[Cell<usize>]>(&bitmap);
        // Wrong session key should fail
        assert!(!set_ready(SessionKey(u64::MAX), key(0), bitmap_ptr));
        // Correct session key should succeed
        assert!(set_ready(guard.session_key(), key(0), bitmap_ptr));
    }

    #[test_log::test]
    fn test_set_ready_sets_correct_bit() {
        let ex = make_executor();
        let guard = enter(&ex).unwrap();
        let bitmap = make_bitmap(4);
        update_bitmap(&bitmap);
        let sk = guard.session_key();
        let bitmap_ptr = std::ptr::from_ref::<[Cell<usize>]>(&bitmap);

        assert!(set_ready(sk, key(0), bitmap_ptr));
        assert!(set_ready(sk, key(63), bitmap_ptr));
        assert!(set_ready(sk, key(64), bitmap_ptr));
        assert!(set_ready(sk, key(200), bitmap_ptr));

        assert_eq!(bitmap[0].get(), 1 | (1 << 63));
        assert_eq!(bitmap[1].get(), 1);
        assert_eq!(bitmap[3].get(), 1 << (200 % 64));
    }

    #[test_log::test]
    fn test_guard_invalidates_bitmap_on_drop() {
        let ex = make_executor();
        let guard = enter(&ex).unwrap();
        let bitmap = make_bitmap(1);
        update_bitmap(&bitmap);
        let sk = guard.session_key();
        let bitmap_ptr = std::ptr::from_ref::<[Cell<usize>]>(&bitmap);
        drop(guard);

        assert!(!set_ready(sk, key(0), bitmap_ptr));
    }

    #[test_log::test]
    fn test_has_any_ready() {
        let bitmap = make_bitmap(2);
        assert!(!has_any_ready(&bitmap));
        bitmap[1].set(1);
        assert!(has_any_ready(&bitmap));
    }

    #[test_log::test]
    fn test_current_returns_none_when_not_entered() {
        CONTEXT.with(|cell| cell.set(EMPTY_CONTEXT));
        assert!(current().is_none());
    }

    #[test_log::test]
    fn test_can_enter_new_executor_after_guard_dropped() {
        let ex1 = make_executor();
        let ex2 = make_executor();
        {
            let _guard = enter(&ex1).unwrap();
        }
        let _guard = enter(&ex2).unwrap();
        assert_eq!(current().unwrap(), ex2);
    }

    #[test_log::test]
    fn test_already_entered_error_display() {
        let msg = AlreadyEntered.to_string();
        assert!(msg.contains("already entered"));
    }

    #[test_log::test]
    fn test_already_entered_debug() {
        let debug = format!("{AlreadyEntered:?}");
        assert!(debug.contains("AlreadyEntered"));
    }

    #[test_log::test]
    fn test_with_current_does_not_clone_rc() {
        let ex = make_executor();
        let _guard = enter(&ex).unwrap();
        let result = with_current(|e| e == &ex);
        assert_eq!(result, Some(true));
    }
}
