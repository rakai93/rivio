//! Low-level waiter queue for building async synchronization primitives.
//!
//! [`WaiterList`] is a FIFO queue of task wakers backed by an intrusive
//! doubly-linked list. It provides O(1) insertion, waking, and cancellation.
//!
//! This module is public so that downstream crates can compose custom
//! schedulers (e.g. priority-aware write schedulers for HTTP/2) on top of
//! the same waiter mechanics used internally by [`Mutex`](super::Mutex),
//! [`Notify`](super::Notify), and [`Semaphore`](super::Semaphore).
//!
//! # Safety
//!
//! All types are `!Send` and `!Sync` — they use zero atomics and must only
//! be used from a single thread.

use std::cell::{Cell, UnsafeCell};
use std::marker::{PhantomData, PhantomPinned};
use std::task::{Context, Waker};

use intrusive_collections::{LinkedList, LinkedListLink, UnsafeRef};
use rivio_uring::utils::MutCell;

/// A node in an intrusive waiter linked list.
///
/// Each acquire future embeds one `WaiterNode` directly (no heap allocation).
/// The node is inserted into the primitive's waiter list once pinned. It remains
/// in the list until the future is woken (notified) or dropped (cancelled).
///
/// `WaiterNode` is `!Unpin` because external pointers (the intrusive list)
/// reference it while linked. The containing future must use `#[pin]` for this
/// field.
pub struct WaiterNode {
    link: LinkedListLink,
    waker: UnsafeCell<Option<Waker>>,
    notified: Cell<bool>,
    _pin: PhantomPinned,
}

impl WaiterNode {
    /// Creates a new unlinked waiter node with no waker.
    ///
    /// The waker is set on the first [`WaiterList::register`] call after pinning.
    pub fn new() -> Self {
        Self {
            link: LinkedListLink::new(),
            waker: UnsafeCell::new(None),
            notified: Cell::new(false),
            _pin: PhantomPinned,
        }
    }

    /// Returns `true` if this node is currently linked in a waiter list.
    #[inline]
    pub fn is_linked(&self) -> bool {
        self.link.is_linked()
    }
}

impl Default for WaiterNode {
    fn default() -> Self {
        Self::new()
    }
}

// The intrusive_adapter! macro generates a Clone impl on a Copy type, which triggers
// clippy::expl_impl_clone_on_copy. This is upstream's pattern — suppress it.
#[allow(clippy::expl_impl_clone_on_copy)]
mod adapter {
    use intrusive_collections::{LinkedListLink, UnsafeRef, intrusive_adapter};

    use super::WaiterNode;

    intrusive_adapter!(pub(crate) WaiterAdapter = UnsafeRef<WaiterNode>: WaiterNode { link => LinkedListLink });
}
pub(crate) use adapter::WaiterAdapter;

/// Result of polling a waiter node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaiterPoll {
    /// The node was notified — the caller should return `Poll::Ready`.
    Notified,
    /// The node is still waiting — the caller should return `Poll::Pending`.
    Pending,
    /// No node is registered yet — the caller should attempt the fast path.
    Unregistered,
}

/// A FIFO queue of waiters backed by an intrusive doubly-linked list.
///
/// Compared to a `VecDeque`-based approach, this provides:
/// - O(1) cancellation (unlink on Drop) instead of O(n) scan
/// - Zero heap allocations (nodes are inlined in futures)
/// - No queue bloat from lingering cancelled entries
pub struct WaiterList {
    list: MutCell<LinkedList<WaiterAdapter>>,
    /// Number of nodes currently in the list. Used to short-circuit `wake_one`/`wake_all`
    /// without borrowing the `MutCell` in the common uncontended path.
    len: Cell<usize>,
    _marker: PhantomData<*const ()>,
}

impl std::fmt::Debug for WaiterList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WaiterList").finish_non_exhaustive()
    }
}

impl WaiterList {
    /// Creates an empty waiter list.
    pub fn new() -> Self {
        Self {
            list: MutCell::new(LinkedList::new(WaiterAdapter::new())),
            len: Cell::new(0),
            _marker: PhantomData,
        }
    }

    /// Returns `true` if there are no waiters in the queue.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len.get() == 0
    }

    /// Returns the number of waiters currently in the queue.
    pub fn len(&self) -> usize {
        self.len.get()
    }

    /// Checks the state of an inlined waiter node during a poll.
    ///
    /// If the node is linked and notified, unlinks it and returns `Notified`.
    /// If the node is linked but not notified, updates the waker and returns `Pending`.
    /// If the node is not linked and not notified, returns `Unregistered`.
    #[inline]
    pub fn poll_node(&self, node: &WaiterNode, cx: &Context<'_>) -> WaiterPoll {
        if node.notified.get() {
            if node.is_linked() {
                // SAFETY: node is linked in this list.
                unsafe { self.unlink(node) };
            }
            WaiterPoll::Notified
        } else if node.is_linked() {
            // Update waker only if it changed, avoiding a redundant Arc::clone.
            // SAFETY: Single-threaded; no concurrent access to the waker cell.
            let stored = unsafe { &*node.waker.get() };
            if !stored.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                // SAFETY: Single-threaded; no concurrent access. The shared reference
                // `stored` is not read past this point (NLL ends at line above).
                unsafe { *node.waker.get() = Some(cx.waker().clone()) };
            }
            WaiterPoll::Pending
        } else {
            WaiterPoll::Unregistered
        }
    }

    /// Registers a waiter node at the back of the list.
    ///
    /// The node must be pinned (guaranteed by the `#[pin]` projection in the
    /// containing future) and must not already be linked.
    pub fn register(&self, node: &WaiterNode, cx: &Context<'_>) {
        debug_assert!(!node.is_linked());
        debug_assert!(!node.notified.get());
        // SAFETY: Single-threaded; no concurrent access to the waker cell.
        unsafe { *node.waker.get() = Some(cx.waker().clone()) };
        // SAFETY: The node is pinned (structurally pinned in the caller's future)
        // and will remain valid until unlinked via cancel() or poll_node().
        unsafe { self.push_back_ref(node) };
    }

    /// Registers a waiter node at the front of the list (priority position).
    ///
    /// Same as [`register`](Self::register), but the node is inserted at the front
    /// so it will be woken before any existing back-registered waiters.
    pub fn register_front(&self, node: &WaiterNode, cx: &Context<'_>) {
        debug_assert!(!node.is_linked());
        debug_assert!(!node.notified.get());
        // SAFETY: Single-threaded; no concurrent access to the waker cell.
        unsafe { *node.waker.get() = Some(cx.waker().clone()) };
        // SAFETY: Same as register — node is pinned and valid until unlinked.
        unsafe { self.push_front_ref(node) };
    }

    /// Cancels a registered waiter on Drop.
    ///
    /// If the node is linked, removes it from the list. Returns `true` if the
    /// node was already notified (the caller should release the acquired resource
    /// back).
    #[inline]
    pub fn cancel(&self, node: &WaiterNode) -> bool {
        if !node.is_linked() {
            return node.notified.get();
        }
        let was_notified = node.notified.get();
        // SAFETY: node is linked in this list.
        unsafe { self.unlink(node) };
        was_notified
    }

    /// Wakes the first non-notified waiter in the list (FIFO order).
    ///
    /// Sets the node's `notified` flag to `true` and calls the stored waker.
    /// The node remains in the list — the future removes it on its next poll.
    ///
    /// Returns `true` if a waiter was woken, `false` if the list has no waiting nodes.
    #[inline]
    pub fn wake_one(&self) -> bool {
        if self.len.get() == 0 {
            return false;
        }

        let mut waker = None;

        {
            let mut list = self.list.borrow_mut();
            let mut cursor = list.front_mut();
            while let Some(node) = cursor.get() {
                if !node.notified.get() {
                    node.notified.set(true);
                    // SAFETY: Single-threaded; no concurrent access to the waker cell.
                    waker = unsafe { (*node.waker.get()).take() };
                    break;
                }
                cursor.move_next();
            }
        }

        if let Some(w) = waker {
            w.wake();
            true
        } else {
            false
        }
    }

    /// Wakes all non-notified waiters in the list.
    pub fn wake_all(&self) {
        if self.len.get() == 0 {
            return;
        }

        let mut wakers = Vec::new();

        {
            let mut list = self.list.borrow_mut();
            let mut cursor = list.front_mut();
            while let Some(node) = cursor.get() {
                if !node.notified.get() {
                    node.notified.set(true);
                    // SAFETY: Single-threaded; no concurrent access to the waker cell.
                    if let Some(w) = unsafe { (*node.waker.get()).take() } {
                        wakers.push(w);
                    }
                }
                cursor.move_next();
            }
        }

        for w in wakers {
            w.wake();
        }
    }

    /// Inserts a node reference at the back of the list.
    ///
    /// # Safety
    ///
    /// The node must be pinned and remain valid (not dropped) until unlinked.
    unsafe fn push_back_ref(&self, node: &WaiterNode) {
        // SAFETY: Caller guarantees the node is pinned and will outlive its list membership.
        let unsafe_ref = unsafe { UnsafeRef::from_raw(std::ptr::from_ref(node)) };
        self.list.borrow_mut().push_back(unsafe_ref);
        self.len.set(self.len.get() + 1);
    }

    /// Inserts a node reference at the front of the list.
    ///
    /// # Safety
    ///
    /// The node must be pinned and remain valid (not dropped) until unlinked.
    unsafe fn push_front_ref(&self, node: &WaiterNode) {
        // SAFETY: Caller guarantees the node is pinned and will outlive its list membership.
        let unsafe_ref = unsafe { UnsafeRef::from_raw(std::ptr::from_ref(node)) };
        self.list.borrow_mut().push_front(unsafe_ref);
        self.len.set(self.len.get() + 1);
    }

    /// Removes a specific node from the list.
    ///
    /// # Safety
    ///
    /// `node` must be currently linked in this list.
    unsafe fn unlink(&self, node: &WaiterNode) {
        let ptr = std::ptr::from_ref(node);
        let mut list = self.list.borrow_mut();
        // SAFETY: Caller guarantees the node is linked in this list.
        let mut cursor = unsafe { list.cursor_mut_from_ptr(ptr) };
        let _removed = cursor
            .remove()
            .expect("node must be linked when unlink is called");
        drop(list);
        self.len.set(self.len.get() - 1);
        // `_removed` is an UnsafeRef — dropping it is a no-op (no deallocation).
    }
}

impl Default for WaiterList {
    fn default() -> Self {
        Self::new()
    }
}
