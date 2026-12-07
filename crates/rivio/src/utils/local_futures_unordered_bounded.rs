//! Bounded, unordered set of futures polled concurrently.
//!
//! [`LocalFuturesUnorderedBounded`] is optimized for thread-per-core runtimes: only
//! the waker mechanism uses atomics (required because [`Waker`] is unconditionally
//! `Send + Sync`). All other state is plain single-threaded data behind `&mut self`.
//!
//! # Fairness
//!
//! [`poll_next`](Stream::poll_next) returns after the first future completes,
//! rotating its scan start position so that no slot is perpetually polled last.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use futures_util::Stream;
use pin_project::pin_project;

const BITS: usize = usize::BITS as usize;
const SENTINEL: usize = usize::MAX;

/// A bounded, unordered collection of futures polled concurrently.
///
/// At most `capacity` futures may be held simultaneously. Futures are polled in
/// an order that rotates after each completion, ensuring fairness across slots.
///
/// The struct is `Unpin` regardless of `F` because futures are stored behind a
/// pinned heap allocation.
///
/// This type intentionally does **not** implement [`FusedStream`](futures_util::stream::FusedStream)
/// because it can be resumed by pushing new futures after returning `None`, which
/// conflicts with the "permanently done" semantics that combinators (e.g. `select!`)
/// expect from `is_terminated()`.
pub struct LocalFuturesUnorderedBounded<F> {
    slots: Pin<Box<[Slot<F>]>>,
    shared: Arc<SharedState>,
    free_head: usize,
    poll_start: usize,
    len: usize,
    cap: usize,
}

static_assertions::assert_impl_all!(
    LocalFuturesUnorderedBounded<std::future::Pending<()>>: Unpin
);

impl<F> fmt::Debug for LocalFuturesUnorderedBounded<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalFuturesUnorderedBounded")
            .field("len", &self.len)
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

#[pin_project]
struct Slot<F> {
    #[pin]
    state: SlotState<F>,
    waker: Waker,
}

#[pin_project(project = SlotStateProj)]
enum SlotState<F> {
    Occupied(#[pin] F),
    Vacant { next_free: usize },
}

struct SharedState {
    ready_words: Box<[AtomicUsize]>,
    /// Parent waker behind a Mutex because `SlotWaker::wake_by_ref` may be called
    /// from another thread (e.g., a future awaiting a cross-thread channel sends its
    /// waker to the sender side).
    parent_waker: Mutex<Option<Waker>>,
}

struct SlotWaker {
    shared: Arc<SharedState>,
    index: usize,
}

impl Wake for SlotWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    #[inline]
    fn wake_by_ref(self: &Arc<Self>) {
        let word_idx = self.index / BITS;
        let bit = self.index % BITS;
        self.shared.ready_words[word_idx].fetch_or(1 << bit, Ordering::Relaxed);

        if let Some(w) = self
            .shared
            .parent_waker
            .lock()
            .expect("parent waker mutex poisoned")
            .as_ref()
        {
            w.wake_by_ref();
        }
    }
}

impl<F> LocalFuturesUnorderedBounded<F> {
    /// Creates a new set with the given maximum capacity.
    ///
    /// # Panics
    ///
    /// Panics if `cap` is zero.
    #[must_use]
    pub fn new(cap: usize) -> Self {
        assert!(cap > 0, "capacity must be non-zero");

        let num_words = cap.div_ceil(BITS);
        let ready_words = (0..num_words)
            .map(|_| AtomicUsize::new(0))
            .collect::<Vec<_>>()
            .into_boxed_slice();

        let shared = Arc::new(SharedState {
            ready_words,
            parent_waker: Mutex::new(None),
        });

        let slots: Vec<Slot<F>> = (0..cap)
            .map(|i| {
                let waker: Waker = Arc::new(SlotWaker {
                    shared: Arc::clone(&shared),
                    index: i,
                })
                .into();
                Slot {
                    state: SlotState::Vacant {
                        next_free: if i + 1 < cap { i + 1 } else { SENTINEL },
                    },
                    waker,
                }
            })
            .collect();

        // SAFETY: The boxed slice will never be moved out of the Pin after this point.
        // Pin::new_unchecked is required because Slot<F> may not be Unpin (due to SlotState<F>).
        let slots = unsafe { Pin::new_unchecked(slots.into_boxed_slice()) };

        Self {
            slots,
            shared,
            free_head: 0,
            poll_start: 0,
            len: 0,
            cap,
        }
    }

    /// Returns the number of futures currently in the set.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` if the set contains no futures.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the maximum number of futures the set can hold.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Adds a future to the set.
    ///
    /// # Panics
    ///
    /// Panics if the set is at capacity.
    pub fn push(&mut self, future: F) {
        assert!(
            self.try_push(future).is_ok(),
            "LocalFuturesUnorderedBounded::push called at capacity"
        );
    }

    /// Attempts to add a future to the set.
    ///
    /// Returns `Err(future)` if the set is at capacity.
    ///
    /// # Errors
    ///
    /// Returns the future back if the set is full.
    ///
    /// # Panics
    ///
    /// Panics if internal invariants are violated (free-list points to an occupied slot).
    pub fn try_push(&mut self, future: F) -> Result<(), F> {
        if self.free_head == SENTINEL {
            return Err(future);
        }

        let index = self.free_head;
        let slot = project_slot(&mut self.slots, index);
        let proj = slot.project();

        // Read next_free before overwriting the slot state.
        let next_free = match proj.state.as_ref().get_ref() {
            SlotState::Vacant { next_free } => *next_free,
            SlotState::Occupied(_) => unreachable!("free_head pointed to an occupied slot"),
        };

        // SAFETY: We are writing a new value into a state that is currently Vacant.
        // This is equivalent to Pin::set — replacing the pointee when the old
        // value has no pinning requirements (Vacant contains only a usize).
        unsafe {
            let ptr = std::ptr::from_mut(Pin::into_inner_unchecked(proj.state));
            ptr.write(SlotState::Occupied(future));
        }

        self.free_head = next_free;
        self.len += 1;

        // Mark ready so it gets polled on the next poll_next.
        let word_idx = index / BITS;
        let bit = index % BITS;
        self.shared.ready_words[word_idx].fetch_or(1 << bit, Ordering::Relaxed);

        // Wake parent task if it is currently pending.
        if let Some(w) = self
            .shared
            .parent_waker
            .lock()
            .expect("parent waker mutex poisoned")
            .as_ref()
        {
            w.wake_by_ref();
        }

        Ok(())
    }
}

/// Projects a pinned slot array to a single pinned slot by index.
#[inline]
fn project_slot<F>(slots: &mut Pin<Box<[Slot<F>]>>, index: usize) -> Pin<&mut Slot<F>> {
    // SAFETY: Individual elements of a pinned slice are pinned.
    // Index bounds are checked by the slice indexing operator.
    unsafe { slots.as_mut().map_unchecked_mut(|s| &mut s[index]) }
}

impl<F: Future> LocalFuturesUnorderedBounded<F> {
    /// Pushes a future into the set and polls it exactly once.
    ///
    /// If the future completes immediately, its output is returned and the slot
    /// is reclaimed without ever marking it in `ready_words`. If the future
    /// returns [`Poll::Pending`], it remains in the set for subsequent
    /// [`poll_next`](Stream::poll_next) calls.
    ///
    /// # Panics
    ///
    /// Panics if the set is at capacity.
    pub fn push_and_poll(&mut self, future: F, cx: &mut Context<'_>) -> Poll<F::Output> {
        assert!(
            self.free_head != SENTINEL,
            "LocalFuturesUnorderedBounded::push_and_poll called at capacity"
        );

        let index = self.free_head;
        let slot = project_slot(&mut self.slots, index);
        let proj = slot.project();

        let next_free = match proj.state.as_ref().get_ref() {
            SlotState::Vacant { next_free } => *next_free,
            SlotState::Occupied(_) => unreachable!("free_head pointed to an occupied slot"),
        };

        // SAFETY: Writing Occupied into a Vacant slot (same as try_push).
        unsafe {
            let ptr = std::ptr::from_mut(Pin::into_inner_unchecked(proj.state));
            ptr.write(SlotState::Occupied(future));
        }

        self.free_head = next_free;
        self.len += 1;

        // Poll the future exactly once using the slot's waker.
        let slot = project_slot(&mut self.slots, index);
        let proj = slot.project();
        let slot_waker = proj.waker;

        // Register the parent waker so the slot waker can propagate wakes.
        {
            let mut guard = self
                .shared
                .parent_waker
                .lock()
                .expect("parent waker mutex poisoned");
            if !guard.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                *guard = Some(cx.waker().clone());
            }
        }

        let mut sub_cx = Context::from_waker(slot_waker);
        match proj.state.project() {
            SlotStateProj::Occupied(fut) => {
                if let Poll::Ready(output) = fut.poll(&mut sub_cx) {
                    // Reclaim the slot immediately.
                    // SAFETY: same as poll_ready_bits — replacing completed Occupied with Vacant.
                    unsafe {
                        let slots = self.slots.as_mut().get_unchecked_mut();
                        slots[index].state = SlotState::Vacant {
                            next_free: self.free_head,
                        };
                    }
                    self.free_head = index;
                    self.len -= 1;
                    return Poll::Ready(output);
                }
            }
            SlotStateProj::Vacant { .. } => unreachable!("just wrote Occupied"),
        }

        // Future is pending — mark ready for subsequent poll_next calls.
        let word_idx = index / BITS;
        let bit = index % BITS;
        self.shared.ready_words[word_idx].fetch_or(1 << bit, Ordering::Relaxed);
        Poll::Pending
    }
}

impl<F: Future> Stream for LocalFuturesUnorderedBounded<F> {
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if this.len == 0 {
            return Poll::Ready(None);
        }

        // Update parent waker only if it changed.
        {
            let mut guard = this
                .shared
                .parent_waker
                .lock()
                .expect("parent waker mutex poisoned");
            if !guard.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                *guard = Some(cx.waker().clone());
            }
        }

        let cap = this.cap;
        let num_words = this.shared.ready_words.len();
        let start_bit = this.poll_start;
        let start_word = start_bit / BITS;
        let start_offset = start_bit % BITS;

        // Scan words starting from start_word, wrapping around.
        for i in 0..num_words {
            let word_idx = (start_word + i) % num_words;

            // Fast check: skip empty words without an expensive atomic swap.
            let word = this.shared.ready_words[word_idx].load(Ordering::Relaxed);
            if word == 0 {
                continue;
            }
            let word = this.shared.ready_words[word_idx].swap(0, Ordering::Acquire);
            if word == 0 {
                continue;
            }

            // On the first word, skip bits below poll_start.
            let mask = if i == 0 && start_offset > 0 {
                !((1usize << start_offset) - 1)
            } else {
                usize::MAX
            };

            let mut remaining = word & mask;
            // Bits below poll_start in the first word — put them back immediately.
            let below_start = word & !mask;
            if below_start != 0 {
                this.shared.ready_words[word_idx].fetch_or(below_start, Ordering::Relaxed);
            }

            if let Some(output) = poll_ready_bits(this, word_idx, &mut remaining, cap) {
                return Poll::Ready(Some(output));
            }
        }

        // Handle wrap-around: if we started mid-word, scan the bits below poll_start.
        if start_offset > 0 {
            let word = this.shared.ready_words[start_word].load(Ordering::Relaxed);
            if word != 0 {
                let word = this.shared.ready_words[start_word].swap(0, Ordering::Acquire);
                if word != 0 {
                    let wrap_mask = (1usize << start_offset) - 1;
                    let mut remaining = word & wrap_mask;
                    let above = word & !wrap_mask;
                    if above != 0 {
                        this.shared.ready_words[start_word].fetch_or(above, Ordering::Relaxed);
                    }

                    if let Some(output) = poll_ready_bits(this, start_word, &mut remaining, cap) {
                        return Poll::Ready(Some(output));
                    }
                }
            }
        }

        if this.len == 0 {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len, Some(self.len))
    }
}

/// Polls futures corresponding to set bits in `remaining`. Returns `Some(output)` on
/// the first future that completes, writing unprocessed bits back to `ready_words`.
#[allow(clippy::inline_always)] // profiled hot path: inner loop of poll_next, 5.5% self-time
#[inline(always)]
fn poll_ready_bits<F: Future>(
    this: &mut LocalFuturesUnorderedBounded<F>,
    word_idx: usize,
    remaining: &mut usize,
    cap: usize,
) -> Option<F::Output> {
    while *remaining != 0 {
        let bit = remaining.trailing_zeros() as usize;
        *remaining &= *remaining - 1;

        let index = word_idx * BITS + bit;
        if index >= cap {
            break;
        }

        let slot = project_slot(&mut this.slots, index);
        let proj = slot.project();
        let mut sub_cx = Context::from_waker(proj.waker);
        match proj.state.project() {
            SlotStateProj::Occupied(fut) => {
                if let Poll::Ready(output) = fut.poll(&mut sub_cx) {
                    // Put remaining bits back before returning.
                    if *remaining != 0 {
                        this.shared.ready_words[word_idx].fetch_or(*remaining, Ordering::Relaxed);
                    }

                    // Reclaim the slot.
                    // SAFETY: The future completed — we replace Occupied with Vacant.
                    // The old future's drop runs via the assignment. The slot was
                    // pinned via map_unchecked_mut; assigning a Vacant value is valid
                    // because the pinned future is being dropped in place.
                    // We only overwrite the `state` field; the `waker` remains intact.
                    unsafe {
                        let slots = this.slots.as_mut().get_unchecked_mut();
                        slots[index].state = SlotState::Vacant {
                            next_free: this.free_head,
                        };
                    }
                    this.free_head = index;
                    this.len -= 1;
                    this.poll_start = (index + 1) % cap;

                    return Some(output);
                }
            }
            SlotStateProj::Vacant { .. } => {
                // Stale bit — slot was removed between wake and poll. Ignore.
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future::poll_fn;
    use std::rc::Rc;
    use std::task::Waker;

    use futures_util::StreamExt;

    use super::*;
    use crate::utils::tests::make_executor;

    #[test_log::test]
    fn test_new_empty() {
        let set = LocalFuturesUnorderedBounded::<std::future::Pending<()>>::new(16);
        assert_eq!(set.len(), 0);
        assert!(set.is_empty());
        assert_eq!(set.capacity(), 16);
    }

    #[test_log::test]
    #[should_panic(expected = "capacity must be non-zero")]
    fn test_new_zero_panics() {
        let _ = LocalFuturesUnorderedBounded::<std::future::Pending<()>>::new(0);
    }

    #[test_log::test]
    fn test_push_and_poll_ready() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(4);
                set.push(std::future::ready(42));
                let result = set.next().await;
                assert_eq!(result, Some(42));
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "push called at capacity")]
    fn test_push_panics_when_full() {
        let mut set = LocalFuturesUnorderedBounded::new(2);
        set.push(std::future::pending::<()>());
        set.push(std::future::pending::<()>());
        set.push(std::future::pending::<()>());
    }

    #[test_log::test]
    fn test_try_push_err_when_full() {
        let mut set = LocalFuturesUnorderedBounded::new(1);
        set.push(std::future::pending::<()>());
        let result = set.try_push(std::future::pending::<()>());
        assert!(result.is_err());
    }

    #[test_log::test]
    fn test_poll_next_empty() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::<std::future::Ready<i32>>::new(4);
                let result = set.next().await;
                assert_eq!(result, None);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_multiple_futures_complete() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(8);
                for i in 0..5 {
                    set.push(std::future::ready(i));
                }
                let mut results = Vec::new();
                while let Some(val) = set.next().await {
                    results.push(val);
                }
                results.sort_unstable();
                assert_eq!(results, vec![0, 1, 2, 3, 4]);
            })
            .unwrap();
    }

    /// A future that returns Pending on first poll, storing the waker, then Ready when
    /// polled again (after its waker has been triggered externally).
    struct WakeOnceFuture {
        waker: Rc<Cell<Option<Waker>>>,
        done: bool,
    }

    impl WakeOnceFuture {
        fn new() -> (Self, Rc<Cell<Option<Waker>>>) {
            let waker = Rc::new(Cell::new(None));
            (
                Self {
                    waker: Rc::clone(&waker),
                    done: false,
                },
                waker,
            )
        }
    }

    impl Future for WakeOnceFuture {
        type Output = &'static str;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.done {
                return Poll::Ready("woken");
            }
            self.waker.set(Some(cx.waker().clone()));
            self.done = true;
            Poll::Pending
        }
    }

    #[test_log::test]
    fn test_pending_then_wake() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(4);
                let (fut, stored_waker) = WakeOnceFuture::new();
                set.push(fut);

                // First poll: future returns Pending.
                let mut next = set.next();
                let poll_result = futures_util::poll!(&mut next);
                assert!(poll_result.is_pending());
                drop(next);

                // Trigger the waker — simulates an event making the future ready.
                stored_waker.take().unwrap().wake();

                // Second poll: future returns Ready.
                let result = set.next().await;
                assert_eq!(result, Some("woken"));
            })
            .unwrap();
    }

    /// A future that wakes itself on first poll and returns Ready on second.
    struct SelfWakingFuture {
        polled: bool,
    }

    impl Future for SelfWakingFuture {
        type Output = u32;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.polled {
                return Poll::Ready(99);
            }
            self.polled = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    #[test_log::test]
    fn test_self_waking_future() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(4);
                set.push(SelfWakingFuture { polled: false });
                let result = set.next().await;
                assert_eq!(result, Some(99));
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_interleaved_push_poll() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(4);
                set.push(std::future::ready(1));
                set.push(std::future::ready(2));

                let a = set.next().await.unwrap();
                set.push(std::future::ready(3));

                let b = set.next().await.unwrap();
                let c = set.next().await.unwrap();
                let done = set.next().await;

                let mut results = vec![a, b, c];
                results.sort_unstable();
                assert_eq!(results, vec![1, 2, 3]);
                assert_eq!(done, None);
            })
            .unwrap();
    }

    struct DropCounter {
        counter: Rc<Cell<u32>>,
    }

    impl Future for DropCounter {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            Poll::Pending
        }
    }

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.counter.set(self.counter.get() + 1);
        }
    }

    #[test_log::test]
    fn test_drop_cancels_futures() {
        let dropped = Rc::new(Cell::new(0u32));

        let mut set = LocalFuturesUnorderedBounded::new(4);
        set.push(DropCounter {
            counter: Rc::clone(&dropped),
        });
        set.push(DropCounter {
            counter: Rc::clone(&dropped),
        });
        assert_eq!(dropped.get(), 0);
        drop(set);
        assert_eq!(dropped.get(), 2);
    }

    #[test_log::test]
    fn test_push_and_poll_ready_immediate() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(4);
                let result = poll_fn(|cx| set.push_and_poll(std::future::ready(42), cx)).await;
                assert_eq!(result, 42);
                assert!(set.is_empty());
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_push_and_poll_pending_stays_in_set() {
        let executor = make_executor();
        executor
            .block_on(async {
                let mut set = LocalFuturesUnorderedBounded::new(4);
                let (fut, stored_waker) = WakeOnceFuture::new();
                let mut fut = Some(fut);
                let poll_result = futures_util::poll!(poll_fn(|cx| {
                    set.push_and_poll(fut.take().unwrap(), cx)
                }));
                assert!(poll_result.is_pending());
                assert_eq!(set.len(), 1);

                // Wake and poll via poll_next to verify it's still tracked.
                stored_waker.take().unwrap().wake();
                let output = set.next().await;
                assert_eq!(output, Some("woken"));
            })
            .unwrap();
    }

    #[test_log::test]
    #[should_panic(expected = "push_and_poll called at capacity")]
    fn test_push_and_poll_panics_at_capacity() {
        let mut set = LocalFuturesUnorderedBounded::new(1);
        set.push(SelfWakingFuture { polled: false });
        // This should panic — set is full.
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let _ = set.push_and_poll(SelfWakingFuture { polled: false }, &mut cx);
    }
}
