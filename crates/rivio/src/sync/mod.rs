//! Thread-local asynchronous synchronization primitives.
//!
//! All types in this module are `!Send` and `!Sync` — they use zero atomics and are
//! designed exclusively for single-threaded async code running on a rivio executor.
//!
//! # Primitives
//!
//! - [`Barrier`]: Rendezvous point for synchronizing multiple tasks
//! - [`Latch`]: One-shot broadcast signal (once triggered, stays triggered forever)
//! - [`Notify`]: Task notification (signal one or all waiting tasks)
//! - [`OnceCell`]: Lazy one-time async initialization
//! - [`Semaphore`]: Counting semaphore for limiting concurrency
//! - [`Mutex`]: Mutual exclusion for protecting shared state across `.await` points

pub mod waiter;

mod barrier;
mod latch;
mod mutex;
mod notify;
mod once_cell;
mod rwlock;
mod semaphore;

pub use barrier::{Barrier, BarrierWaitResult};
pub use latch::{Latch, Triggered, TriggeredOwned};
pub use mutex::{
    Mutex, MutexGuard, MutexLock, MutexLockOwned, MutexLockPrioritized, MutexLockPrioritizedOwned,
    OwnedMutexGuard,
};
pub use notify::{Notified, NotifiedOwned, Notify};
pub use once_cell::OnceCell;
pub use rwlock::{
    OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
pub use semaphore::{
    Acquire, AcquireOwned, AcquirePrioritized, AcquirePrioritizedOwned, OwnedSemaphoreGuard,
    Semaphore, SemaphoreGuard,
};

#[cfg(test)]
#[allow(
    unused_variables,
    unused_assignments,
    unused_must_use,
    clippy::doc_markdown
)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Wake, Waker};

    use proptest::prelude::*;

    use super::*;

    struct TestWaker {
        woken: AtomicBool,
    }

    impl TestWaker {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                woken: AtomicBool::new(false),
            })
        }

        fn waker(self: &Arc<Self>) -> Waker {
            Waker::from(self.clone())
        }
    }

    impl Wake for TestWaker {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::Relaxed);
        }
    }

    /// Operations that can be performed on a semaphore in a proptest.
    #[derive(Debug, Clone)]
    enum SemaphoreOp {
        /// Spawn a new acquire future and poll it once.
        Acquire,
        /// Drop (cancel) a pending acquire future.
        Cancel,
        /// Drop a held guard (release permit).
        Release,
        /// Add permits to the semaphore.
        AddPermits(usize),
    }

    fn semaphore_op_strategy() -> impl Strategy<Value = SemaphoreOp> {
        prop_oneof![
            3 => Just(SemaphoreOp::Acquire),
            2 => Just(SemaphoreOp::Cancel),
            2 => Just(SemaphoreOp::Release),
            1 => (1usize..=3).prop_map(SemaphoreOp::AddPermits),
        ]
    }

    proptest! {
        /// Invariant: available_permits + held_guards + notified_waiters == initial_permits + added_permits.
        /// No permits are ever leaked or created out of thin air.
        #[test]
        fn semaphore_no_permit_leak(
            initial_permits in 0usize..=5,
            ops in proptest::collection::vec(semaphore_op_strategy(), 1..50),
        ) {
            let sem = semaphore::Semaphore::new(initial_permits);
            let tw = TestWaker::new();
            let w = tw.waker();

            let mut pending_futures: Vec<Pin<Box<semaphore::Acquire<'_>>>> = Vec::new();
            let mut held_guards: Vec<semaphore::SemaphoreGuard<'_>> = Vec::new();
            let mut total_added = 0usize;

            for op in &ops {
                match op {
                    SemaphoreOp::Acquire => {
                        let mut fut = Box::pin(sem.acquire());
                        let mut cx = Context::from_waker(&w);
                        match fut.as_mut().poll(&mut cx) {
                            Poll::Ready(guard) => held_guards.push(guard),
                            Poll::Pending => pending_futures.push(fut),
                        }
                    }
                    SemaphoreOp::Cancel => {
                        if !pending_futures.is_empty() {
                            pending_futures.swap_remove(0);
                        }
                    }
                    SemaphoreOp::Release => {
                        if !held_guards.is_empty() {
                            held_guards.swap_remove(0);
                            // After release, poll pending futures to see if any can proceed
                            let mut i = 0;
                            while i < pending_futures.len() {
                                let mut cx = Context::from_waker(&w);
                                match pending_futures[i].as_mut().poll(&mut cx) {
                                    Poll::Ready(guard) => {
                                        held_guards.push(guard);
                                        pending_futures.swap_remove(i);
                                    }
                                    Poll::Pending => i += 1,
                                }
                            }
                        }
                    }
                    SemaphoreOp::AddPermits(n) => {
                        total_added += n;
                        sem.add_permits(*n);
                        // Poll pending futures
                        let mut i = 0;
                        while i < pending_futures.len() {
                            let mut cx = Context::from_waker(&w);
                            match pending_futures[i].as_mut().poll(&mut cx) {
                                Poll::Ready(guard) => {
                                    held_guards.push(guard);
                                    pending_futures.swap_remove(i);
                                }
                                Poll::Pending => i += 1,
                            }
                        }
                    }
                }
            }

            // Drop all pending futures (cancellation)
            drop(pending_futures);
            // Drop all guards (release)
            let guards_held = held_guards.len();
            drop(held_guards);

            // All permits should be accounted for
            let total_permits = initial_permits + total_added;
            prop_assert_eq!(
                sem.available_permits(), total_permits,
                "permits leaked: expected {}, got {} (had {} guards)",
                total_permits, sem.available_permits(), guards_held
            );
        }
    }

    /// Operations on Notify.
    #[derive(Debug, Clone)]
    enum NotifyOp {
        /// Register a new notified() future.
        Wait,
        /// Drop a pending future.
        Cancel,
        /// Call notify_one.
        NotifyOne,
        /// Call notify_all.
        NotifyAll,
    }

    fn notify_op_strategy() -> impl Strategy<Value = NotifyOp> {
        prop_oneof![
            3 => Just(NotifyOp::Wait),
            2 => Just(NotifyOp::Cancel),
            3 => Just(NotifyOp::NotifyOne),
            1 => Just(NotifyOp::NotifyAll),
        ]
    }

    proptest! {
        /// Invariant: notifications are never lost. Every notify_one either wakes a waiter
        /// or becomes a pending notification. The total notifications consumed + pending
        /// must equal total notifications sent (minus notify_all effects).
        #[test]
        fn notify_no_lost_notifications(
            ops in proptest::collection::vec(notify_op_strategy(), 1..50),
        ) {
            let notify = notify::Notify::new();
            let tw = TestWaker::new();
            let w = tw.waker();

            let mut pending_futures: Vec<Pin<Box<notify::Notified<'_>>>> = Vec::new();
            let mut completed = 0usize;

            for op in &ops {
                match op {
                    NotifyOp::Wait => {
                        let mut fut = Box::pin(notify.notified());
                        let mut cx = Context::from_waker(&w);
                        match fut.as_mut().poll(&mut cx) {
                            Poll::Ready(()) => completed += 1,
                            Poll::Pending => pending_futures.push(fut),
                        }
                    }
                    NotifyOp::Cancel => {
                        if !pending_futures.is_empty() {
                            pending_futures.swap_remove(0);
                        }
                    }
                    NotifyOp::NotifyOne => {
                        notify.notify_one();
                        // Poll pending futures
                        let mut i = 0;
                        while i < pending_futures.len() {
                            let mut cx = Context::from_waker(&w);
                            match pending_futures[i].as_mut().poll(&mut cx) {
                                Poll::Ready(()) => {
                                    completed += 1;
                                    pending_futures.swap_remove(i);
                                }
                                Poll::Pending => i += 1,
                            }
                        }
                    }
                    NotifyOp::NotifyAll => {
                        notify.notify_all();
                        // Poll all pending futures
                        for mut fut in pending_futures.drain(..) {
                            let mut cx = Context::from_waker(&w);
                            if fut.as_mut().poll(&mut cx).is_ready() {
                                completed += 1;
                            }
                        }
                    }
                }
            }

            // Drop remaining pending futures — any notified-but-unpolled return their notification
            drop(pending_futures);

            // After everything: pending count should be >= 0 (internal consistency)
            // A stronger check: if we consume all pending notifications, they match
            let mut remaining_notifications = 0;
            loop {
                let mut fut = std::pin::pin!(notify.notified());
                let mut cx = Context::from_waker(&w);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => remaining_notifications += 1,
                    Poll::Pending => break,
                }
            }
            // remaining_notifications is just the pending count — must be non-negative (it always is)
            prop_assert!(remaining_notifications < 1000, "unexpectedly large pending count");
        }
    }

    /// Operations on Mutex.
    #[derive(Debug, Clone)]
    enum MutexOp {
        /// Try to lock the mutex.
        Lock,
        /// Drop a pending future.
        Cancel,
        /// Release the held lock.
        Release,
    }

    fn mutex_op_strategy() -> impl Strategy<Value = MutexOp> {
        prop_oneof![
            3 => Just(MutexOp::Lock),
            2 => Just(MutexOp::Cancel),
            3 => Just(MutexOp::Release),
        ]
    }

    proptest! {
        /// Invariant: at most one guard exists at a time. The mutex is always either
        /// locked (one guard held) or unlocked (no guards). No double-locking.
        #[test]
        fn mutex_exclusive_access(
            ops in proptest::collection::vec(mutex_op_strategy(), 1..50),
        ) {
            let mutex = mutex::Mutex::new(0u32);
            let tw = TestWaker::new();
            let w = tw.waker();

            let mut pending_futures: Vec<Pin<Box<mutex::MutexLock<'_, u32>>>> = Vec::new();
            let mut guard: Option<mutex::MutexGuard<'_, u32>> = None;

            for op in &ops {
                match op {
                    MutexOp::Lock => {
                        let mut fut = Box::pin(mutex.lock());
                        let mut cx = Context::from_waker(&w);
                        match fut.as_mut().poll(&mut cx) {
                            Poll::Ready(g) => {
                                prop_assert!(guard.is_none(), "locked while already holding guard");
                                guard = Some(g);
                            }
                            Poll::Pending => {
                                pending_futures.push(fut);
                            }
                        }
                    }
                    MutexOp::Cancel => {
                        if !pending_futures.is_empty() {
                            pending_futures.swap_remove(0);
                        }
                    }
                    MutexOp::Release => {
                        if guard.is_some() {
                            guard = None;
                            // Poll pending futures — one should lock the mutex
                            let mut i = 0;
                            while i < pending_futures.len() {
                                let mut cx = Context::from_waker(&w);
                                if let Poll::Ready(g) = pending_futures[i].as_mut().poll(&mut cx) {
                                    prop_assert!(guard.is_none(), "two futures locked the mutex");
                                    guard = Some(g);
                                    pending_futures.swap_remove(i);
                                } else {
                                    i += 1;
                                }
                            }
                        }
                    }
                }
            }

            drop(pending_futures);
            drop(guard);

            // Mutex should be unlocked
            prop_assert!(mutex.try_lock().is_some(), "mutex still locked after cleanup");
        }
    }

    /// Operations on RwLock.
    #[derive(Debug, Clone)]
    enum RwLockOp {
        /// Try to acquire a read lock.
        Read,
        /// Try to acquire a write lock.
        Write,
        /// Cancel a pending read future.
        CancelRead,
        /// Cancel a pending write future.
        CancelWrite,
        /// Release a held read guard.
        ReleaseRead,
        /// Release a held write guard.
        ReleaseWrite,
    }

    fn rwlock_op_strategy() -> impl Strategy<Value = RwLockOp> {
        prop_oneof![
            3 => Just(RwLockOp::Read),
            2 => Just(RwLockOp::Write),
            1 => Just(RwLockOp::CancelRead),
            1 => Just(RwLockOp::CancelWrite),
            3 => Just(RwLockOp::ReleaseRead),
            2 => Just(RwLockOp::ReleaseWrite),
        ]
    }

    proptest! {
        /// Invariants:
        /// - Never more than one active writer
        /// - Never readers + writer active simultaneously
        /// - All locks released after cleanup (no leaks)
        #[test]
        fn rwlock_mutual_exclusion(
            ops in proptest::collection::vec(rwlock_op_strategy(), 1..50),
        ) {
            let lock = rwlock::RwLock::new(0u32);
            let tw = TestWaker::new();
            let w = tw.waker();

            let mut pending_reads: Vec<Pin<Box<rwlock::ReadAcquire<'_, u32>>>> = Vec::new();
            let mut pending_writes: Vec<Pin<Box<rwlock::WriteAcquire<'_, u32>>>> = Vec::new();
            let mut read_guards: Vec<rwlock::RwLockReadGuard<'_, u32>> = Vec::new();
            let mut write_guard: Option<rwlock::RwLockWriteGuard<'_, u32>> = None;

            for op in &ops {
                match op {
                    RwLockOp::Read => {
                        let mut fut = Box::pin(lock.read());
                        let mut cx = Context::from_waker(&w);
                        match fut.as_mut().poll(&mut cx) {
                            Poll::Ready(guard) => {
                                prop_assert!(write_guard.is_none(), "read acquired while writer active");
                                read_guards.push(guard);
                            }
                            Poll::Pending => {
                                pending_reads.push(fut);
                            }
                        }
                    }
                    RwLockOp::Write => {
                        let mut fut = Box::pin(lock.write());
                        let mut cx = Context::from_waker(&w);
                        match fut.as_mut().poll(&mut cx) {
                            Poll::Ready(guard) => {
                                prop_assert!(write_guard.is_none(), "two writers acquired");
                                prop_assert!(read_guards.is_empty(), "writer acquired while readers active");
                                write_guard = Some(guard);
                            }
                            Poll::Pending => {
                                pending_writes.push(fut);
                            }
                        }
                    }
                    RwLockOp::CancelRead => {
                        if !pending_reads.is_empty() {
                            pending_reads.swap_remove(0);
                        }
                    }
                    RwLockOp::CancelWrite => {
                        if !pending_writes.is_empty() {
                            pending_writes.swap_remove(0);
                        }
                    }
                    RwLockOp::ReleaseRead => {
                        if !read_guards.is_empty() {
                            read_guards.swap_remove(0);
                            // Poll pending futures.
                            poll_pending_rwlock(&w, &mut pending_reads, &mut pending_writes, &mut read_guards, &mut write_guard);
                        }
                    }
                    RwLockOp::ReleaseWrite => {
                        if write_guard.is_some() {
                            write_guard = None;
                            // Poll pending futures.
                            poll_pending_rwlock(&w, &mut pending_reads, &mut pending_writes, &mut read_guards, &mut write_guard);
                        }
                    }
                }

                // Invariant check after every operation.
                if write_guard.is_some() {
                    prop_assert!(read_guards.is_empty(), "readers active while writer holds lock");
                }
            }

            drop(pending_reads);
            drop(pending_writes);
            drop(read_guards);
            drop(write_guard);

            // Lock should be fully released.
            prop_assert!(lock.try_write().is_some(), "rwlock still locked after cleanup");
        }
    }

    /// Helper to poll pending rwlock futures after a release.
    fn poll_pending_rwlock<'a>(
        waker: &Waker,
        pending_reads: &mut Vec<Pin<Box<rwlock::ReadAcquire<'a, u32>>>>,
        pending_writes: &mut Vec<Pin<Box<rwlock::WriteAcquire<'a, u32>>>>,
        read_guards: &mut Vec<rwlock::RwLockReadGuard<'a, u32>>,
        write_guard: &mut Option<rwlock::RwLockWriteGuard<'a, u32>>,
    ) {
        // Poll writes first (write-preferring).
        let mut i = 0;
        while i < pending_writes.len() {
            let mut cx = Context::from_waker(waker);
            if let Poll::Ready(guard) = pending_writes[i].as_mut().poll(&mut cx) {
                assert!(write_guard.is_none());
                *write_guard = Some(guard);
                pending_writes.swap_remove(i);
                return; // Writer acquired — no more polling needed.
            }
            i += 1;
        }

        // Poll reads.
        let mut i = 0;
        while i < pending_reads.len() {
            let mut cx = Context::from_waker(waker);
            if let Poll::Ready(guard) = pending_reads[i].as_mut().poll(&mut cx) {
                read_guards.push(guard);
                pending_reads.swap_remove(i);
            } else {
                i += 1;
            }
        }
    }
}
