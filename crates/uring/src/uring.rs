use std::{
    fmt::Debug,
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    pin::Pin,
    ptr::{NonNull, null_mut},
    sync::atomic::{AtomicU32, Ordering},
    task::{RawWaker, RawWakerVTable, Waker},
};

use error_stack::{IntoReport, ResultExt, ensure};
use smallvec::SmallVec;

use crate::{
    Cqe, CqeFlags, OpKey, Result, Sqe, SqeFlags, Sqpoll, check_io_error,
    liburing::{
        io_uring, io_uring_cq_advance, io_uring_cqe, io_uring_cqe_get_data, io_uring_cqe_seen,
        io_uring_get_sqe, io_uring_params, io_uring_peek_batch_cqe, io_uring_prep_cancel,
        io_uring_queue_exit, io_uring_queue_init_params, io_uring_register_buffers,
        io_uring_register_files, io_uring_register_files_update, io_uring_sq_space_left,
        io_uring_sqe_set_data, io_uring_submit, io_uring_submit_and_get_events,
        io_uring_unregister_buffers, io_uring_wait_cqe, iovec,
    },
    memory::{PinnedRawSlice, StableRawSlice, registered_slice::RegisteredSlice},
    op::{KernelResidual, Op, StoresOp},
    probe::Probe,
};

/// Raw waker components stored without ownership.
///
/// Stores the data pointer and vtable of a [`Waker`] without performing a
/// clone on construction or a drop on destruction. This avoids the refcount
/// operations that a full [`Waker`] would require.
///
/// # Safety
///
/// The waker's backing allocation must remain valid (not freed) for as long
/// as this value exists. Callers must ensure the slot is removed (via
/// [`Uring::cancel_slot`] or CQE processing) or upgraded (via
/// [`Uring::detach_slot`]) before the allocation is freed.
#[derive(Clone, Copy)]
pub(crate) struct BorrowedWakerRef {
    data: *const (),
    vtable: &'static RawWakerVTable,
}

impl BorrowedWakerRef {
    /// Extracts raw components from a waker reference without cloning.
    #[inline]
    fn from_waker(waker: &Waker) -> Self {
        Self {
            data: waker.data(),
            vtable: waker.vtable(),
        }
    }

    /// Wakes the referenced waker without consuming it.
    ///
    /// # Safety
    ///
    /// The waker's backing allocation must still be valid.
    #[inline]
    unsafe fn wake_by_ref(&self) {
        // Reconstruct a Waker without ownership. ManuallyDrop prevents
        // the waker's drop function from running on scope exit.
        let raw = RawWaker::new(self.data, self.vtable);
        // SAFETY: The caller guarantees the backing allocation is valid,
        // so data+vtable form a valid RawWaker. ManuallyDrop prevents
        // the reconstructed Waker from calling waker_drop on scope exit.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw) });
        waker.wake_by_ref();
    }

    /// Upgrades to an owned [`Waker`] by invoking the vtable's clone.
    ///
    /// This performs whatever reference counting the waker implementation
    /// requires (e.g., refcount increment for ref-counted wakers, no-op for
    /// noop wakers).
    ///
    /// # Safety
    ///
    /// The waker's backing allocation must still be valid.
    #[inline]
    unsafe fn clone_into_waker(&self) -> Waker {
        let raw = RawWaker::new(self.data, self.vtable);
        // SAFETY: The caller guarantees the backing allocation is valid,
        // so data+vtable form a valid RawWaker. ManuallyDrop prevents
        // the reconstructed Waker from calling waker_drop on scope exit.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw) });
        (*waker).clone()
    }

    /// Returns `true` if this references the same waker as `other`.
    #[inline]
    fn will_wake(&self, other: &Waker) -> bool {
        self.data == other.data() && std::ptr::eq(self.vtable, other.vtable())
    }
}

/// State of a single in-flight operation slot in the ring's slab.
///
/// Each slot tracks either a live (active/detached) operation or a cancelled
/// tombstone that absorbs residual CQEs.
pub(crate) enum OpSlot {
    /// Operation is pinned inline in the caller's future/stream.
    /// The raw pointer borrows into the caller and is valid as long as
    /// the caller maintains the pin guarantee.
    Active {
        /// Raw pointer to the pinned operation.
        op: *mut dyn Op,
        /// Borrowed waker reference — not cloned on store, not dropped on
        /// removal. Valid because the caller guarantees the waker's backing
        /// allocation outlives the slot.
        waker: BorrowedWakerRef,
    },
    /// Operation was detached — ownership moved to a heap allocation held here.
    /// The slab calls [`StoresOp::op_mut`] to access the inner operation for CQE
    /// processing, then drops the box after the final CQE (no MORE flag).
    Detached {
        /// Heap-allocated future/stream that owns the pinned operation.
        op: Pin<Box<dyn StoresOp>>,
        /// Waker to notify when a CQE arrives (typically a no-op waker for detached ops).
        waker: Waker,
    },
    /// The caller dropped its future/stream while the operation was in-flight.
    /// The residual keeps kernel-referenced memory alive until the CQE arrives.
    Cancelled {
        /// Heap-allocated data the kernel may still reference (buffers, address
        /// output slots). `None` for operations with no kernel-referenced data.
        #[allow(dead_code)] // Intentionally held alive for its Drop impl
        residual: KernelResidual,
    },
}

/// Slab-based storage for in-flight operations tracked by a [`Uring`] instance.
///
/// Each operation is assigned a slab index on enqueue, which is stored in the
/// `io_uring` SQE's `user_data` field. On completion, the index is recovered from
/// the CQE's `user_data` to retrieve the operation in O(1) without hashing.
type OpSlab = slab::Slab<OpSlot>;

/// Builder object for a [`Uring`] struct.
///
/// Obtained via [`Uring::builder`].  Use the builder when the default configuration (128
/// submission-queue entries, no pre-registered buffers) is not suitable for your workload.
///
/// # Examples
///
/// ```no_run
/// use rivio_uring::prelude::*;
/// use rivio_uring::memory::IntoStableRawSlice;
///
/// let mut builder = Uring::builder();
/// builder.entries(256);
///
/// // Pre-register a buffer so the kernel maps it once at ring creation.
/// let buf = vec![0u8; 4096].into_stable_raw_slice();
/// let _registered = builder.register_buffer(buf);
///
/// let mut uring = builder.build().expect("failed to create ring");
/// ```
#[must_use]
pub struct UringBuilder<U = Uring> {
    entries: u32,
    params: io_uring_params,
    registered_slices: Vec<NonNull<PinnedRawSlice>>,
    phantom: PhantomData<fn() -> U>,
}

impl<U> Default for UringBuilder<U> {
    #[inline]
    fn default() -> Self {
        Self {
            entries: 128,
            // SAFETY: an all zeroed `io_uring_params` instance is valid
            params: unsafe { std::mem::zeroed() },
            registered_slices: vec![],
            phantom: PhantomData,
        }
    }
}

impl<U> UringBuilder<U> {
    /// Sets the number of submission-queue entries for the ring.
    ///
    /// The value is rounded up to the next power of two by the kernel.
    /// The default is `128`.
    #[inline]
    pub fn entries(&mut self, entries: u32) -> &mut Self {
        self.entries = entries;
        self
    }

    /// Replaces all [`io_uring_params`] at once.
    ///
    /// This overwrites every field set by individual builder methods such as
    /// [`UringBuilder::entries`].  Prefer [`UringBuilder::edit_params`] when only a
    /// subset of fields needs to be changed.
    #[inline]
    pub fn params(&mut self, params: io_uring_params) -> &mut Self {
        self.params = params;
        self
    }

    /// Calls the provided closure to modify the inner [`io_uring_params`].
    ///
    /// Use this instead of [`UringBuilder::params`] when only a subset of fields needs
    /// adjustment, leaving the rest at their default values.
    #[inline]
    pub fn edit_params(&mut self, f: impl FnOnce(&mut io_uring_params)) -> &mut Self {
        f(&mut self.params);
        self
    }

    /// Adds a new buffer that will be registered immediately once the [`Uring`] object is created.
    ///
    /// Adding multiple buffers upfront is more efficient than adding them one by one using [`Uring::register_buffer`].
    ///
    /// # Panics
    ///
    /// This method pancis if too many buffers are already registered.
    #[inline]
    pub fn register_buffer<B: StableRawSlice>(&mut self, mut buffer: B) -> RegisteredSlice<B> {
        let index = self
            .registered_slices
            .len()
            .try_into()
            .expect("too many registered buffers");
        let pinned_slice = buffer.get_pinned_slice_mut().as_non_null();
        self.registered_slices.push(pinned_slice);
        RegisteredSlice::new(buffer, index)
    }

    /// Enables SQPOLL mode where a dedicated kernel thread polls the submission queue.
    ///
    /// In SQPOLL mode the kernel thread picks up SQEs from shared memory without
    /// userspace needing to call `io_uring_enter` for submission.  Under sustained
    /// load this enables a zero-syscall I/O path.
    ///
    /// The configuration specifies the idle timeout (how long the kernel thread
    /// stays active after running out of work) and optional CPU affinity.
    ///
    /// # Panics
    ///
    /// Panics if the idle timeout exceeds `u32::MAX` milliseconds (~49 days).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    /// use rivio_uring::{Sqpoll, Uring};
    ///
    /// let mut uring = Uring::builder()
    ///     .sqpoll(&Sqpoll::new(Duration::from_millis(1000)))
    ///     .build()
    ///     .expect("failed to create SQPOLL ring");
    /// ```
    #[inline]
    pub fn sqpoll(&mut self, config: &Sqpoll) -> &mut Self {
        self.params.flags |= rivio_liburing_sys::IORING_SETUP_SQPOLL;
        self.params.sq_thread_idle = u32::try_from(config.idle.as_millis())
            .expect("sqpoll idle timeout exceeds u32::MAX ms");
        if let Some(cpu) = config.cpu {
            self.params.flags |= rivio_liburing_sys::IORING_SETUP_SQ_AFF;
            self.params.sq_thread_cpu = cpu;
        }
        self
    }

    /// Enables SQPOLL mode by attaching to an existing ring's kernel poll thread.
    ///
    /// The new ring shares the kernel poll thread of the ring identified by
    /// `leader_ring_fd`.  The leader must have been created with SQPOLL mode.
    /// Idle timeout and CPU affinity are inherited from the leader.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use rivio_uring::Uring;
    ///
    /// let leader = Uring::builder()
    ///     .sqpoll(&rivio_uring::Sqpoll::new(std::time::Duration::from_millis(1000)))
    ///     .build()
    ///     .unwrap();
    ///
    /// let _follower = Uring::builder()
    ///     .sqpoll_attach(leader.ring_fd())
    ///     .build()
    ///     .unwrap();
    /// ```
    #[inline]
    pub fn sqpoll_attach(&mut self, leader_ring_fd: i32) -> &mut Self {
        self.params.flags |=
            rivio_liburing_sys::IORING_SETUP_SQPOLL | rivio_liburing_sys::IORING_SETUP_ATTACH_WQ;
        self.params.wq_fd = leader_ring_fd.cast_unsigned();
        self
    }
}

impl<U: UringImpl> UringBuilder<U> {
    /// Creates a [`Uring`] instance based on the values from this builder.
    ///
    /// # Errors
    ///
    /// If the [`io_uring_queue_init_params`] call fails, the result is turned into a [`std::io::Error`] and returned.
    pub fn build(&mut self) -> Result<U> {
        let entries = self.entries;
        let params = &mut self.params;
        U::init(entries, params, &self.registered_slices)
    }
}

/// Handle to an ``io_uring`` ring.
///
/// `Uring` owns the underlying ring resources for its entire lifetime.  The ring is
/// initialized on creation and torn down in the [`Drop`] implementation via
/// `io_uring_queue_exit`.
///
/// # Lifecycle
///
/// 1. **Create** — call [`Uring::new`] for default settings or [`Uring::builder`] for
///    fine-grained control.  The ring is immediately ready to accept operations.
/// 2. **Enqueue** — call [`Uring::enqueue`] to place an operation into the submission
///    queue. The ring stores a raw pointer to the operation alongside a waker.
/// 3. **Poll** — call [`Uring::poll`] (non-blocking) or [`Uring::poll_wait`] (blocks
///    until at least one completion arrives) to submit pending SQEs to the kernel and
///    drain completed CQEs. Each completed CQE triggers [`Op::complete`] on the
///    operation and wakes the stored waker.
/// 4. **Drop** — when the `Uring` value is dropped, `io_uring_queue_exit` is called.
///    Any in-flight operations whose slots are still active will never receive their
///    completions; callers should ensure no in-flight operations outlive the ring.
pub struct Uring {
    params: io_uring_params,
    ring: io_uring,
    registered_slices: Vec<NonNull<PinnedRawSlice>>,
    ops: OpSlab,
    has_pending: bool,
}

impl Debug for Uring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Uring")
            .field("params", &self.params)
            .field("ring", &std::ptr::from_ref(&self.ring))
            .finish_non_exhaustive()
    }
}

impl Uring {
    /// Initialize a new ring based on the given parameters.
    ///
    /// This is the real implementation of [`UringImpl::init`], but it is moved into this impl block
    /// so `mockall::automock` can generate a mock implementation of it.
    #[doc(hidden)]
    pub fn init(
        entries: u32,
        params: &mut io_uring_params,
        registered_slices: &[NonNull<PinnedRawSlice>],
    ) -> Result<Self> {
        tracing::trace!(entries, ?params, "Creating io_uring ring");

        let mut ring = MaybeUninit::<io_uring>::uninit();
        // SAFETY: ffi
        let result = unsafe { io_uring_queue_init_params(entries, ring.as_mut_ptr(), params) };
        check_io_error(result).attach("failed to create ring")?;
        // SAFETY: `ring` is initialized if the ffi call succeeded.
        let ring = unsafe { ring.assume_init() };

        let mut uring = Uring {
            params: *params,
            ring,
            registered_slices: registered_slices.to_vec(),
            ops: OpSlab::new(),
            has_pending: false,
        };
        uring.register_all_buffers()?;
        Ok(uring)
    }

    /// Creates a new ring using default configuration values.
    ///
    /// # Errors
    ///
    /// If the [`io_uring_queue_init_params`] call fails, the result is turned into a [`std::io::Error`] and returned.
    #[inline]
    pub fn new() -> Result<Self> {
        Self::builder().build()
    }

    /// Creates a builder instance that can be used to create a ring
    /// using specific configuration values.
    #[inline]
    pub fn builder() -> UringBuilder {
        UringBuilder::default()
    }

    /// Returns the parameters that were used to create this ring.
    #[inline]
    pub fn params(&self) -> &io_uring_params {
        &self.params
    }

    /// Returns `true` if this ring was created with SQPOLL mode enabled.
    ///
    /// In SQPOLL mode a dedicated kernel thread polls the submission queue,
    /// eliminating syscalls on the submission path under sustained load.
    #[inline]
    pub fn is_sqpoll(&self) -> bool {
        self.params.flags & rivio_liburing_sys::IORING_SETUP_SQPOLL != 0
    }

    /// Returns the ring's file descriptor.
    #[inline]
    pub fn ring_fd(&self) -> i32 {
        self.ring.ring_fd
    }

    /// Returns a probe object that holds capabilities of this ring.
    ///
    /// # Errors
    ///
    /// This method can fail if the probe cannot be acquired.
    #[inline]
    pub fn probe(&mut self) -> Result<Probe> {
        Probe::from_ring(&raw mut self.ring)
    }

    /// Registers a buffer with the kernel.
    ///
    /// The returned buffer index can be used in fixed read or write operations.
    ///
    /// # Errors
    ///
    /// If unregistering old or registering new buffers fails, the error is returned.
    ///
    /// # Panics
    ///
    /// Panics if there are too many buffers registered. Since ``io_uring`` uses signed 32-bit integers
    /// as buffer index, only `i32::MAX` buffers can be registered.
    #[inline]
    pub fn register_buffer<B: StableRawSlice + 'static>(
        &mut self,
        mut buffer: B,
    ) -> Result<RegisteredSlice<B>> {
        let index = self
            .registered_slices
            .len()
            .try_into()
            .expect("too many buffers registered");

        if !self.registered_slices.is_empty() {
            tracing::trace!(
                "Unregistering {} buffer(s) before re-registering updated buffers",
                self.registered_slices.len()
            );
            // SAFETY: ffi
            let result = unsafe { io_uring_unregister_buffers(&raw mut self.ring) };
            check_io_error(result).attach("failed to unregister buffers")?;
        }

        let pinned_slice = buffer.get_pinned_slice_mut().as_non_null();
        self.registered_slices.push(pinned_slice);
        self.register_all_buffers()?;
        Ok(RegisteredSlice::new(buffer, index))
    }

    /// Registers all buffers currently tracked in `registered_slices` with the kernel.
    ///
    /// Called during ring creation and whenever a new buffer is added via
    /// [`Uring::register_buffer`].  The entire buffer list must be re-registered on each
    /// addition because `io_uring` does not support partial updates to the buffer table.
    fn register_all_buffers(&mut self) -> Result<()> {
        if self.registered_slices.is_empty() {
            return Ok(());
        }

        let iovecs = self
            .registered_slices
            .iter()
            .map(|slice| {
                let slice = PinnedRawSlice::unwrap_ptr(*slice).as_ptr();
                let ptr = slice.cast();
                // Remove the `ptr_meta` dependency once `std::ptr::metadata` is stable
                let len = ptr_meta::metadata(slice);
                tracing::debug!(?ptr, len, "Registering new fixed buffer");
                iovec {
                    iov_base: ptr,
                    iov_len: len,
                }
            })
            .collect::<Vec<_>>();
        let nr_iovecs = iovecs
            .len()
            .try_into()
            .expect("too many buffers registered");

        // SAFETY: ffi, iovecs are pointing to valid memory
        unsafe {
            let result =
                io_uring_register_buffers(&raw mut self.ring, iovecs.first().unwrap(), nr_iovecs);
            check_io_error(result).attach_with(|| register_buffers_error_msg(&iovecs))?;
        }

        Ok(())
    }

    /// Enqueues an operation at the ring.
    ///
    /// The operation pointer is stored alongside the given waker. When the kernel
    /// delivers a CQE for this operation, [`Op::complete`] is called through the
    /// pointer and the waker is notified.
    ///
    /// Returns the slab index assigned to this operation. The caller should store
    /// this index to later call [`set_waker`](Self::set_waker) or
    /// [`cancel_slot`](Self::cancel_slot).
    ///
    /// # Safety
    ///
    /// - `op` must point to a pinned, valid operation that will not be moved or
    ///   dropped until either:
    ///   - The CQE is processed (and [`Op::complete`] is called), or
    ///   - The slot is transitioned via [`cancel_slot`](Self::cancel_slot).
    ///
    /// - The waker's backing allocation must remain valid until the slot is
    ///   removed — by CQE processing, by [`cancel_slot`](Self::cancel_slot),
    ///   or by [`detach_slot`](Self::detach_slot) (which upgrades to an owned
    ///   clone). The waker is NOT cloned on enqueue.
    ///
    /// # Errors
    ///
    /// If the submission queue is full, [`std::io::Error`] with kind
    /// [`std::io::ErrorKind::ResourceBusy`] is returned.
    pub unsafe fn enqueue(&mut self, op: *mut dyn Op, waker: &Waker) -> Result<OpKey> {
        // SAFETY: Caller provides the safety guarantees for the op pointer.
        unsafe { self.enqueue_on_next_sqe(op, waker, SqeFlags::empty()) }
    }

    /// Returns the number of free submission queue entry (SQE) slots available.
    ///
    /// This can be used to check capacity before submitting a batch of operations.
    #[inline]
    pub fn sq_space_left(&self) -> u32 {
        // SAFETY: ffi — ring is a valid io_uring instance
        unsafe { io_uring_sq_space_left(&raw const self.ring) }
    }

    /// Returns `true` if the ring has no pending submissions and no in-flight operations.
    ///
    /// When idle, calling [`poll`](Self::poll) would only issue a no-op syscall
    /// and cannot produce any completion events. Callers can use this to skip
    /// unnecessary poll cycles.
    #[inline]
    #[must_use]
    pub fn is_idle(&self) -> bool {
        !self.has_pending && self.ops.is_empty()
    }

    /// Enqueues a sequence of operations linked via [`SqeFlags::IO_LINK`].
    ///
    /// All operations are placed into the submission queue atomically (all-or-nothing).
    /// The kernel guarantees they execute in order: each starts only after the previous
    /// completes successfully. If any operation fails, subsequent linked operations
    /// receive `-ECANCELED`.
    ///
    /// Each operation produces its own CQE. Returns the slab indices assigned to each
    /// operation in submission order.
    ///
    /// # Safety
    ///
    /// All pointers must remain valid (pinned, not dropped) until their CQEs are
    /// processed or slots are cancelled via [`cancel_slot`](Self::cancel_slot).
    ///
    /// # Errors
    ///
    /// Returns [`std::io::ErrorKind::ResourceBusy`] if the submission queue does not have
    /// enough free slots for all operations.
    /// Returns [`std::io::ErrorKind::InvalidInput`] if fewer than 2 operations are provided.
    pub unsafe fn enqueue_linked(
        &mut self,
        ops: &[*mut dyn Op],
        waker: &Waker,
    ) -> Result<SmallVec<[OpKey; 3]>> {
        // SAFETY: Caller provides the safety guarantees for all pointers.
        unsafe { self.enqueue_linked_impl(ops, waker, SqeFlags::IO_LINK) }
    }

    /// Enqueues a sequence of operations linked via [`SqeFlags::IO_HARDLINK`].
    ///
    /// Like [`Uring::enqueue_linked`], but the chain continues even if an intermediate
    /// operation fails. Each operation still produces its own CQE.
    ///
    /// # Safety
    ///
    /// All pointers must remain valid (pinned, not dropped) until their CQEs are
    /// processed or slots are cancelled via [`cancel_slot`](Self::cancel_slot).
    ///
    /// # Errors
    ///
    /// Returns [`std::io::ErrorKind::ResourceBusy`] if the submission queue does not have
    /// enough free slots for all operations.
    /// Returns [`std::io::ErrorKind::InvalidInput`] if fewer than 2 operations are provided.
    pub unsafe fn enqueue_hardlinked(
        &mut self,
        ops: &[*mut dyn Op],
        waker: &Waker,
    ) -> Result<SmallVec<[OpKey; 3]>> {
        // SAFETY: Caller provides the safety guarantees for all pointers.
        unsafe { self.enqueue_linked_impl(ops, waker, SqeFlags::IO_HARDLINK) }
    }

    /// Shared implementation for [`enqueue_linked`](Self::enqueue_linked) and
    /// [`enqueue_hardlinked`](Self::enqueue_hardlinked).
    ///
    /// # Safety
    ///
    /// All pointers in `ops` must point to pinned, valid operations that will not
    /// be moved or dropped until their CQEs are processed or slots are cancelled
    /// via [`cancel_slot`](Self::cancel_slot).
    unsafe fn enqueue_linked_impl(
        &mut self,
        ops: &[*mut dyn Op],
        waker: &Waker,
        link_flag: SqeFlags,
    ) -> Result<SmallVec<[OpKey; 3]>> {
        ensure!(
            ops.len() >= 2,
            std::io::Error::from(std::io::ErrorKind::InvalidInput)
                .into_report()
                .attach("linked operation chain must contain at least 2 operations")
        );

        let required = u32::try_from(ops.len()).expect("chain length exceeds u32::MAX");
        ensure!(
            self.sq_space_left() >= required,
            std::io::Error::from(std::io::ErrorKind::ResourceBusy)
                .into_report()
                .attach("ring does not have enough free SQE slots for the linked chain")
        );

        let last_index = ops.len() - 1;
        let mut indices = SmallVec::with_capacity(ops.len());
        for (i, &op) in ops.iter().enumerate() {
            let flags = if i < last_index {
                link_flag
            } else {
                SqeFlags::empty()
            };
            // SAFETY: Caller guarantees all pointers are valid and pinned.
            let index = unsafe {
                self.enqueue_on_next_sqe(op, waker, flags)
                    .expect("io_uring_get_sqe returned null after capacity check")
            };
            indices.push(index);
        }

        tracing::trace!(count = ops.len(), "Enqueued linked operation chain");
        Ok(indices)
    }

    /// Updates the stored waker for an in-flight operation.
    ///
    /// If the new waker is equivalent to the currently stored one (determined by
    /// pointer comparison for Active slots or [`Waker::will_wake`] for Detached
    /// slots), no work is performed.
    ///
    /// If the slot has been cancelled, the waker is woken immediately as a
    /// defensive safety net (the future should re-poll and discover the op is gone).
    ///
    /// # Safety
    ///
    /// - `index` must refer to a live slot returned by [`enqueue`](Self::enqueue)
    ///   that has not yet been removed by [`process_cqe`](Self::process_cqe).
    /// - For Active slots: the new waker's backing allocation must remain valid
    ///   for the remaining lifetime of the slot (same requirement as
    ///   [`enqueue`](Self::enqueue)).
    pub unsafe fn set_waker(&mut self, key: OpKey, waker: &Waker) {
        // SAFETY: caller guarantees `key` is a live slot.
        let slot = unsafe { self.ops.get_unchecked_mut(key.index()) };
        match slot {
            OpSlot::Active { waker: stored, .. } => {
                if !stored.will_wake(waker) {
                    *stored = BorrowedWakerRef::from_waker(waker);
                }
            }
            OpSlot::Detached { waker: stored, .. } => {
                if !stored.will_wake(waker) {
                    stored.clone_from(waker);
                }
            }
            OpSlot::Cancelled { .. } => {
                // Defensive: wake immediately so the caller re-polls and sees the op is done.
                waker.wake_by_ref();
            }
        }
    }

    /// Transitions an active slot to cancelled, storing kernel-referenced data.
    ///
    /// The residual keeps any memory alive that the kernel may still reference
    /// until the CQE arrives. An `AsyncCancel` operation targeting this index
    /// is enqueued to request early termination from the kernel.
    ///
    /// # Safety
    ///
    /// `index` must refer to a live slot returned by [`enqueue`](Self::enqueue)
    /// that has not yet been removed by [`process_cqe`](Self::process_cqe).
    ///
    /// # Panics
    ///
    /// Framework bug: panics if the slot is not `Active` (double-cancel or
    /// cancel of a detached slot indicates a logic error in the runtime).
    pub unsafe fn cancel_slot(&mut self, key: OpKey, residual: KernelResidual) {
        let index = key.index();
        // SAFETY: caller guarantees `key` is a live slot.
        let slot = unsafe { self.ops.get_unchecked_mut(index) };
        match slot {
            OpSlot::Active { .. } => {
                *slot = OpSlot::Cancelled { residual };
                self.enqueue_cancel(index);
            }
            OpSlot::Detached { .. } => {
                panic!("cannot cancel a detached slot — it owns its operation")
            }
            OpSlot::Cancelled { .. } => {
                panic!("slot is already cancelled (double-cancel)")
            }
        }
    }

    /// Submits a fire-and-forget `AsyncCancel` operation targeting the given slab index.
    ///
    /// The cancel op gets its own slab slot (a `Cancelled` tombstone with no residual)
    /// so its CQE can be routed and silently discarded. If the target has already
    /// completed, the cancel CQE arrives with `-ENOENT` or `-EALREADY` — both harmless.
    ///
    /// If the submission queue is full, the cancel is not submitted. The original
    /// operation's CQE will still arrive eventually and be absorbed by the `Cancelled`
    /// tombstone — the cancel merely accelerates cleanup.
    fn enqueue_cancel(&mut self, target_index: usize) {
        // SAFETY: `self.ring` is a valid io_uring instance.
        let sqe_ptr = unsafe { io_uring_get_sqe(&raw mut self.ring) };
        if sqe_ptr.is_null() {
            tracing::warn!(
                target_index,
                "Could not enqueue AsyncCancel (SQ full); \
                 residual will be freed when CQE arrives naturally"
            );
            return;
        }
        // SAFETY: sqe_ptr is non-null (checked above).
        let sqe = unsafe { Sqe::from_sqe_ptr(sqe_ptr) };
        let user_data = std::ptr::without_provenance_mut(target_index);
        // SAFETY: ffi — sqe is valid, user_data encodes the target slab index.
        unsafe { io_uring_prep_cancel(sqe.as_sqe_ptr(), user_data, 0) };

        // The cancel op needs its own slab slot so process_cqe can route its CQE.
        let cancel_slot = OpSlot::Cancelled { residual: None };
        let cancel_index = self.ops.insert(cancel_slot);
        // SAFETY: ffi — sqe is valid, cancel_index is the routing key for this CQE.
        unsafe {
            io_uring_sqe_set_data(
                sqe.as_sqe_ptr(),
                std::ptr::without_provenance_mut(cancel_index),
            );
        }
        self.has_pending = true;
    }

    /// Transitions an active slot to a detached slot, transferring operation
    /// ownership to the slab via a pinned heap allocation.
    ///
    /// The existing waker is preserved. The slab calls [`StoresOp::op_mut`] on
    /// CQE arrival to invoke [`Op::complete`], then drops the box after the final
    /// CQE (no MORE flag).
    ///
    /// # Safety
    ///
    /// `index` must refer to a live slot returned by [`enqueue`](Self::enqueue)
    /// that has not yet been removed by [`process_cqe`](Self::process_cqe).
    ///
    /// # Panics
    ///
    /// Framework bug: panics if the slot is not `Active`.
    pub unsafe fn detach_slot(&mut self, key: OpKey, op: Pin<Box<dyn StoresOp>>) {
        // SAFETY: caller guarantees `key` is a live slot.
        let slot = unsafe { self.ops.get_unchecked_mut(key.index()) };
        match slot {
            OpSlot::Active { waker, .. } => {
                // SAFETY: The slot is Active, so the waker lifetime guarantee
                // from enqueue still holds — the backing allocation is valid.
                let owned = unsafe { waker.clone_into_waker() };
                *slot = OpSlot::Detached { op, waker: owned };
            }
            _ => panic!("detach_slot called on non-Active slot"),
        }
    }

    /// Acquires the next SQE, prepares the operation on it, sets additional flags,
    /// and inserts it into the operation slab.
    ///
    /// # Safety
    ///
    /// `op` must point to a pinned, valid operation. See [`enqueue`](Self::enqueue).
    #[inline]
    unsafe fn enqueue_on_next_sqe(
        &mut self,
        op: *mut dyn Op,
        waker: &Waker,
        extra_flags: SqeFlags,
    ) -> Result<OpKey> {
        // SAFETY: `self.ring` is a valid io_uring instance initialized during build/new.
        let sqe_ptr = unsafe { io_uring_get_sqe(&raw mut self.ring) };
        if sqe_ptr.is_null() {
            return Err(std::io::Error::from(std::io::ErrorKind::ResourceBusy)
                .into_report()
                .attach("ring is full and must be polled before submitting new operations"));
        }
        // SAFETY: sqe_ptr is valid (not null, checked above)
        let sqe = unsafe { Sqe::from_sqe_ptr(sqe_ptr) };

        // SAFETY: Caller guarantees op is pinned and valid. We construct a Pin
        // from the raw pointer — valid because the operation is pinned inline
        // in the caller's future which upholds the Pin contract.
        unsafe {
            Pin::new_unchecked(&mut *op).prepare(sqe);
        }

        sqe.flags |= extra_flags;

        let slot = OpSlot::Active {
            op,
            waker: BorrowedWakerRef::from_waker(waker),
        };
        let index = self.ops.insert(slot);
        // SAFETY: ffi — sqe is valid. We store the slab index as user_data so that
        // process_cqe can recover the OpSlot in O(1) without hashing.
        unsafe {
            io_uring_sqe_set_data(sqe.as_sqe_ptr(), std::ptr::without_provenance_mut(index));
        }
        self.has_pending = true;
        Ok(OpKey::from_index(index))
    }

    /// Returns the number of CQEs available in the completion queue.
    ///
    /// This is a pure Rust check that reads the kernel-mapped CQ head/tail pointers
    /// directly, avoiding the FFI call to `io_uring_peek_batch_cqe`. Used to
    /// short-circuit poll cycles when no completions are pending.
    #[allow(clippy::inline_always)] // profiled hot path: checked on every executor loop iteration
    #[inline(always)]
    fn cq_ready(&self) -> u32 {
        let ktail = self.ring.cq.ktail;
        if ktail.is_null() {
            // Mock uring in unit tests: CQ pointers are uninitialized.
            // Return 1 to force the full poll path (mocked peek will handle it).
            return 1;
        }
        // SAFETY: `self.ring.cq.ktail` is a kernel-mapped pointer initialized by
        // `io_uring_queue_init_params`, valid for the ring's lifetime. The kernel
        // writes it with release semantics; acquire ordering synchronizes with CQE
        // data writes.
        let tail = unsafe { AtomicU32::from_ptr(ktail).load(Ordering::Acquire) };
        // SAFETY: `self.ring.cq.khead` is a kernel-mapped pointer initialized by
        // `io_uring_queue_init_params`, valid for the ring's lifetime. Only
        // userspace writes it (in `io_uring_cq_advance`), so a plain read suffices.
        let head = unsafe { *self.ring.cq.khead };
        tail.wrapping_sub(head)
    }

    /// Submits enqueued operations to the kernel and triggers callbacks on completed operations
    /// without blocking the caller, e.g. to wait for completed operations.
    ///
    /// This method should be called frequently to drive I/O operations forward.
    ///
    /// Short-circuits immediately when there are no pending submissions and no
    /// completions available, avoiding the FFI call entirely.
    ///
    /// # Errors
    ///
    /// If the [`io_uring_submit_and_get_events`] or [`io_uring_peek_batch_cqe`] call fails,
    /// the result is turned into a [`std::io::Error`] and returned.
    /// [`std::io::ErrorKind::WouldBlock`] errors are silently ignored.
    #[inline]
    pub fn poll(&mut self) -> Result<()> {
        if !self.has_pending && self.cq_ready() == 0 {
            return Ok(());
        }
        self.submit_pending()?;
        self.internal_poll_nowait();
        Ok(())
    }

    /// Submits enqueued operations to the kernel and triggers callbacks on completed operations.
    /// This method will block until at least one operation is processed.
    /// Afterwards, it will attempt to process more completed operations but will not wait for more
    /// to be available, similar to how [`Uring::poll`] operates.
    ///
    /// # Errors
    ///
    /// If the [`io_uring_submit_and_get_events`], [`io_uring_wait_cqe`] or [`io_uring_peek_batch_cqe`] call fails,
    /// the result is turned into a [`std::io::Error`] and returned.
    /// [`std::io::ErrorKind::WouldBlock`] errors from [`io_uring_peek_batch_cqe`] calls are silently ignored.
    #[inline]
    pub fn poll_wait(&mut self) -> Result<()> {
        self.submit_pending()?;
        self.internal_poll_one_wait()?;
        self.internal_poll_nowait();
        Ok(())
    }

    /// Spin-polls the completion queue for up to `max_iterations` without issuing a syscall.
    ///
    /// Returns `true` if at least one CQE became available during the spin (meaning
    /// [`poll()`](Uring::poll) should be called next). Returns `false` if the budget
    /// was exhausted with no completions appearing.
    ///
    /// This avoids the cost of an `io_uring_enter` round-trip when completions are
    /// expected imminently.
    #[inline]
    #[must_use]
    pub fn poll_spin(&self, max_iterations: u32) -> bool {
        for _ in 0..max_iterations {
            if self.cq_ready() > 0 {
                return true;
            }
            std::hint::spin_loop();
        }
        false
    }

    /// Submit pending events and drive I/O operations and events forward.
    ///
    /// This method is internally called by [`Uring::poll`] and [`Uring::poll_wait`], so users
    /// rarely need to call this manually.
    ///
    /// In SQPOLL mode the kernel poll thread picks up SQEs from shared memory,
    /// so no submission syscall is needed unless the thread has gone idle.  This
    /// enables a zero-syscall I/O path under sustained load.
    ///
    /// # Errors
    ///
    /// If the submission syscall fails, the result is turned into a
    /// [`std::io::Error`] and returned.
    #[inline]
    pub fn submit_pending(&mut self) -> Result<()> {
        if !self.has_pending {
            return Ok(());
        }
        if self.is_sqpoll() {
            // In SQPOLL mode, io_uring_submit flushes the SQ tail so the kernel
            // thread can see new SQEs, and only enters the kernel if the thread
            // went idle (IORING_SQ_NEED_WAKEUP). Under sustained load this means
            // zero syscalls — just a shared-memory write + flag check.
            //
            // SAFETY: `self.ring` is a valid, initialized io_uring instance created by
            // `io_uring_queue_init_params` during `build()`. The raw pointer is derived
            // from a mutable reference and remains valid for the duration of the call.
            let result = unsafe { io_uring_submit(&raw mut self.ring) };
            check_io_error(result).attach("failed to submit events")?;
            if result > 0 {
                tracing::trace!("Submitted {result} operation(s) to the kernel (SQPOLL)");
            }
        } else {
            // SAFETY: `self.ring` is a valid, initialized io_uring instance created by
            // `io_uring_queue_init_params` during `build()`. The raw pointer is derived
            // from a mutable reference and remains valid for the duration of the call.
            let result = unsafe { io_uring_submit_and_get_events(&raw mut self.ring) };
            check_io_error(result).attach("failed to submit events")?;
            if result > 0 {
                tracing::trace!("Submitted {result} operation(s) to the kernel");
            }
        }
        self.has_pending = false;
        Ok(())
    }

    /// Registers file descriptors with the kernel for use as fixed files.
    ///
    /// After registration, operations can use fixed file indices instead of raw fds,
    /// avoiding per-operation `fget`/`fput` overhead in the kernel.
    ///
    /// # Errors
    ///
    /// Returns an error if the kernel registration fails.
    ///
    /// # Panics
    ///
    /// Panics if the number of file descriptors exceeds `u32::MAX`.
    pub fn register_files(&mut self, fds: &[std::os::fd::RawFd]) -> Result<()> {
        let nr_files: std::os::raw::c_uint =
            fds.len().try_into().expect("too many files to register");
        // SAFETY: ffi — fds points to a valid slice of RawFd values
        let result = unsafe { io_uring_register_files(&raw mut self.ring, fds.as_ptr(), nr_files) };
        check_io_error(result).attach("failed to register files")?;
        tracing::debug!(
            count = nr_files,
            "Registered fixed file descriptors with the kernel"
        );
        Ok(())
    }

    /// Updates a single slot in the kernel's registered file table.
    ///
    /// Use this to add a new fd to an existing registration or to remove one
    /// (by passing `-1` as the fd).
    ///
    /// # Errors
    ///
    /// Returns an error if the kernel update fails.
    pub fn update_registered_file(&mut self, index: u32, fd: std::os::fd::RawFd) -> Result<()> {
        // SAFETY: ffi — &raw const fd points to a single valid RawFd
        let result =
            unsafe { io_uring_register_files_update(&raw mut self.ring, index, &raw const fd, 1) };
        check_io_error(result).attach("failed to update registered file")?;
        tracing::debug!(
            index,
            fd,
            "Updated fixed file descriptor slot in the kernel"
        );
        Ok(())
    }

    /// Blocks until at least one CQE is available, then processes it.
    ///
    /// Returns early with [`std::io::ErrorKind::WouldBlock`] when there are no operations
    /// in flight, since waiting would block indefinitely.
    fn internal_poll_one_wait(&mut self) -> Result<()> {
        ensure!(
            !self.ops.is_empty(),
            std::io::Error::from(std::io::ErrorKind::WouldBlock)
        );

        let mut cqe_ptr = null_mut();
        // SAFETY: ffi
        let result = unsafe { io_uring_wait_cqe(&raw mut self.ring, &raw mut cqe_ptr) };
        check_io_error(result).attach("failed to await single CQE")?;
        let Some(cqe_ptr) = NonNull::new(cqe_ptr) else {
            tracing::warn!("Received CQE null pointer, this should not happen");
            return Ok(());
        };
        tracing::trace!("Awaited one completed operation from the kernel");
        self.process_cqe(cqe_ptr);

        // SAFETY: ffi
        unsafe {
            io_uring_cqe_seen(&raw mut self.ring, cqe_ptr.as_ptr());
        }

        Ok(())
    }

    /// Drains all available CQEs without blocking, processing each one in batches of 5.
    fn internal_poll_nowait(&mut self) {
        const BATCH_SIZE: u32 = 5;

        let mut cqes = [std::ptr::null_mut(); BATCH_SIZE as _];
        loop {
            // SAFETY: ffi
            let num_cqes = unsafe {
                io_uring_peek_batch_cqe(&raw mut self.ring, &raw mut cqes[0], BATCH_SIZE)
            };
            if num_cqes == 0 {
                break;
            }
            tracing::trace!("Retrieved {num_cqes} completed operation(s) from the kernel");

            for i in 0..num_cqes {
                // SAFETY: `io_uring_peek_batch_cqe` initializes those entries
                let cqe_ptr = unsafe { NonNull::new_unchecked(cqes[i as usize]) };
                self.process_cqe(cqe_ptr);
            }

            // SAFETY: ffi
            unsafe {
                io_uring_cq_advance(&raw mut self.ring, num_cqes);
            }
        }
    }

    /// Dispatches a single CQE to its associated operation.
    ///
    /// - **Active**: calls `Op::complete` via the raw pointer, then wakes.
    ///   If MORE flag is set, the slot stays (multishot); otherwise it is removed.
    /// - **Detached**: calls `Op::complete` on the boxed op, then wakes.
    ///   If no MORE flag, the Box is dropped and the slot removed.
    /// - **Cancelled**: discards the CQE. If no MORE flag, removes the tombstone.
    #[inline]
    fn process_cqe(&mut self, cqe_ptr: NonNull<io_uring_cqe>) {
        // SAFETY: cqe is valid
        let cqe = unsafe { Cqe::from_cqe_ptr(cqe_ptr.as_ptr()) };

        // SAFETY: ffi — user_data was set to the slab index during enqueue
        let index = unsafe { io_uring_cqe_get_data(cqe.as_cqe_ptr()) }.addr();

        let is_multishot = cqe.flags.contains(CqeFlags::MORE);

        let Some(slot) = self.ops.get_mut(index) else {
            tracing::warn!(index, "Got CQE for unknown operation");
            return;
        };

        match slot {
            OpSlot::Active { op, waker } => {
                // SAFETY: The caller guarantees the pointer remains valid until
                // complete is called (or the slot is cancelled). The op is pinned
                // in the caller's future.
                unsafe {
                    Pin::new_unchecked(&mut **op).complete(cqe);
                }
                // SAFETY: The slot is Active (not cancelled), so the waker
                // lifetime guarantee from enqueue still holds — the backing
                // allocation is valid.
                unsafe {
                    waker.wake_by_ref();
                }
                if !is_multishot {
                    self.ops.remove(index);
                }
            }
            OpSlot::Detached { op, waker } => {
                // SAFETY: The boxed future is pinned and owns the operation.
                unsafe {
                    op.as_mut().op_mut().complete(cqe);
                }
                if is_multishot {
                    waker.wake_by_ref();
                } else {
                    // Same remove-then-wake pattern as Active (see comment above).
                    let OpSlot::Detached { waker, .. } = self.ops.remove(index) else {
                        unreachable!()
                    };
                    waker.wake();
                }
            }
            OpSlot::Cancelled { .. } => {
                tracing::trace!(
                    index,
                    is_multishot,
                    "Discarding CQE for cancelled operation"
                );
                if !is_multishot {
                    self.ops.remove(index);
                }
            }
        }
    }
}

/// Formats a human-readable description of the iovec list for use as an error attachment
/// when `io_uring_register_buffers` fails.  Marked `#[cold]` because registration
/// failures are exceptional.
#[cold]
fn register_buffers_error_msg(iovecs: &[iovec]) -> String {
    use std::fmt::Write;

    let mut iovecs = iovecs.iter();
    let first = iovecs.next().unwrap();

    let mut message = format!(
        "failed to register buffers: {:p}/{}",
        first.iov_base, first.iov_len
    );
    for iovec in iovecs {
        write!(&mut message, ", {:p}/{}", iovec.iov_base, iovec.iov_len).unwrap();
    }
    message
}

impl Drop for Uring {
    fn drop(&mut self) {
        // SAFETY: ffi
        unsafe {
            io_uring_queue_exit(&raw mut self.ring);
        }
    }
}

/// Trait implemented by the real [`Uring`] struct as well as test implementations.
#[doc(hidden)]
pub trait UringImpl: Sized {
    /// Initializes a new ring object from the given parameters.
    fn init(
        entries: u32,
        params: &mut io_uring_params,
        registered_slices: &[NonNull<PinnedRawSlice>],
    ) -> Result<Self>;
}

impl UringImpl for Uring {
    #[inline]
    fn init(
        entries: u32,
        params: &mut io_uring_params,
        registered_slices: &[NonNull<PinnedRawSlice>],
    ) -> Result<Self> {
        Self::init(entries, params, registered_slices)
    }
}

#[cfg(test)]
#[allow(clippy::undocumented_unsafe_blocks)] // test mocks use trivially-safe pointer writes
mod tests {
    use std::{
        cell::Cell,
        pin::Pin,
        rc::Rc,
        sync::{Arc, Mutex},
        task::{Wake, Waker},
        time::Duration,
    };

    use mockall::{
        Sequence,
        predicate::{always, eq},
    };
    use rivio_liburing_sys::io_uring_probe;

    use crate::{
        SqeFlags,
        liburing::{
            io_uring_cq_advance_context, io_uring_cqe_seen_context, io_uring_free_probe_context,
            io_uring_get_probe_ring_context, io_uring_get_sqe_context,
            io_uring_peek_batch_cqe_context, io_uring_prep_cancel_context,
            io_uring_queue_exit_context, io_uring_queue_init_params_context,
            io_uring_register_buffers_context, io_uring_sq_space_left_context,
            io_uring_submit_and_get_events_context, io_uring_unregister_buffers_context,
            io_uring_wait_cqe_context,
        },
        memory::{IntoStableRawSlice, registered_slice::Registered},
        op::{CheckedOpWrapper, KernelResidual, Nop, Op, StoresOp},
        probe::UringOperation,
        tests::utils::{iovecs_eq, ptr_eq},
    };

    use super::*;

    /// Test waker that records whether it was woken.
    struct WakeFlag(Arc<Mutex<bool>>);
    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            *self.0.lock().unwrap() = true;
        }
    }

    fn test_waker() -> (Waker, Arc<Mutex<bool>>) {
        let flag = Arc::new(Mutex::new(false));
        let waker = Waker::from(Arc::new(WakeFlag(flag.clone())));
        (waker, flag)
    }

    #[derive(Debug, Default)]
    struct DummyOp(Cell<i32>);

    impl Op for DummyOp {
        fn op_code(&self) -> UringOperation {
            UringOperation::Nop
        }

        unsafe fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
            assert!(
                sqe.flags.contains(SqeFlags::FIXED_FILE),
                "DummyOp expects FIXED_FILE flag on SQE"
            );
            sqe.fd = 1;
        }

        unsafe fn complete(self: Pin<&mut Self>, cqe: &mut Cqe) {
            self.0.set(self.0.get() + cqe.result);
        }

        fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
            None
        }
    }

    fn init_default_return(_: u32, ptr: *mut io_uring, _: *mut io_uring_params) -> i32 {
        // SAFETY: The pointer is valid, a zeroed ring is fine for testing purposes
        unsafe {
            let mut ring: io_uring = std::mem::zeroed();
            ring.flags = 42;
            ptr.write(ring);
        }
        0
    }

    fn configure_init_default() -> crate::liburing::__io_uring_queue_init_params::Context {
        let context = io_uring_queue_init_params_context();
        context.expect().once().returning(init_default_return);
        context
    }

    fn configure_exit_default() -> crate::liburing::__io_uring_queue_exit::Context {
        let context = io_uring_queue_exit_context();
        context.expect().once().return_const(());
        context
    }

    #[test_log::test]
    fn test_builder() {
        let slice0 = vec![0u8; 64].into_stable_raw_slice();
        let slice1 = vec![0u8; 64].into_stable_raw_slice();
        let mut builder = UringBuilder::<Uring>::default();
        builder
            .entries(32)
            // SAFETY: Zeroed params are valid
            .params(unsafe {
                let mut params: io_uring_params = std::mem::zeroed();
                params.flags = 1;
                params
            })
            .edit_params(|params| {
                params.sq_entries = 64;
            });
        let mut registered0 = builder.register_buffer(slice0);
        let mut registered1 = builder.register_buffer(slice1);

        assert_eq!(builder.entries, 32, "entries should match configured value");
        assert_eq!(builder.params.flags, 1, "params flags should match");
        assert_eq!(builder.params.sq_entries, 64, "sq_entries should match");
        assert_eq!(
            builder.registered_slices.len(),
            2,
            "should have 2 registered slices"
        );
        assert_eq!(
            builder.registered_slices[0],
            registered0.get_pinned_slice_mut().as_non_null(),
            "first slice pointer should match"
        );
        assert_eq!(
            registered0.index(),
            Some(0),
            "first slice should have index 0"
        );
        assert_eq!(
            builder.registered_slices[1],
            registered1.get_pinned_slice_mut().as_non_null(),
            "second slice pointer should match"
        );
        assert_eq!(
            registered1.index(),
            Some(1),
            "second slice should have index 1"
        );
    }

    #[test_log::test]
    fn test_builder_build() {
        let mut builder = Uring::builder();
        builder.entries(32).edit_params(|params| params.flags = 42);

        let init_context = io_uring_queue_init_params_context();
        init_context
            .expect()
            .once()
            .with(eq(32), always(), ptr_eq(&raw mut builder.params))
            .returning(init_default_return);

        // Boxing the ring makes it possible to assert exit is called with the correct address
        let mut ring = Box::new(builder.build().expect("builder failed"));
        init_context.checkpoint();
        assert_eq!(ring.params().flags, 42, "params flags should survive build");

        let exit_context = io_uring_queue_exit_context();
        exit_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(());
        drop(ring);
        exit_context.checkpoint();
    }

    #[test_log::test]
    fn test_builder_build_error() {
        let mut builder = Uring::builder();

        let init_context = io_uring_queue_init_params_context();
        init_context
            .expect()
            .once()
            .with(eq(128), always(), ptr_eq(&raw mut builder.params))
            .returning(|_, _, _| -1);
        let exit_context = io_uring_queue_exit_context();
        exit_context.expect().never();

        let err = builder.build().expect_err("builder worked");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test_log::test]
    fn test_builder_build_with_registered_buffer() {
        let mut slice = vec![0u8; 32].into_stable_raw_slice();
        let slice_ptr = slice.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice_len = slice.get_pinned_slice().len();

        let mut builder = Uring::builder();
        let _registered = builder.register_buffer(slice);

        let init_context = configure_init_default();
        let register_context = io_uring_register_buffers_context();
        register_context
            .expect()
            .once()
            .with(always(), iovecs_eq(vec![(slice_ptr, slice_len)]), eq(1))
            .return_const(0);

        let ring = builder.build().expect("builder failed");
        init_context.checkpoint();
        register_context.checkpoint();

        let _exit_context = configure_exit_default();
        drop(ring);
    }

    #[test_log::test]
    fn test_builder_build_with_registered_buffer_failed() {
        let mut slice = vec![0u8; 32].into_stable_raw_slice();
        let slice_ptr = slice.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice_len = slice.get_pinned_slice().len();

        let mut builder = Uring::builder();
        let _registered = builder.register_buffer(slice);

        let _init_context = configure_init_default();
        let register_context = io_uring_register_buffers_context();
        register_context
            .expect()
            .once()
            .with(always(), iovecs_eq(vec![(slice_ptr, slice_len)]), eq(1))
            .return_const(-1);
        let exit_context = io_uring_queue_exit_context();
        exit_context.expect().once().with(always()).return_const(());

        // Boxing the ring makes it possible to assert exit is called with the correct address
        let err = builder.build().expect_err("builder worked");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::PermissionDenied
        );

        let expected = format!("failed to register buffers: {slice_ptr:p}/{slice_len}");
        assert!(
            format!("{err:?}").contains(&expected),
            "error should contain buffer registration details"
        );
    }

    #[test_log::test]
    fn test_new() {
        let _init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let ring = Uring::new().expect("failed to create ring");
        assert!(
            format!("{ring:?}").contains("Uring"),
            "Debug output should contain type name"
        );
        drop(ring);
    }

    #[test_log::test]
    fn test_probe() {
        let probe_ptr = std::ptr::dangling_mut::<io_uring_probe>();

        let mut sequence = Sequence::new();
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let get_probe_context = io_uring_get_probe_ring_context();
        get_probe_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(probe_ptr);
        let free_probe_context = io_uring_free_probe_context();
        free_probe_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(probe_ptr))
            .return_const(());

        let _probe = ring.probe().expect("creating probe failed");
    }

    #[test_log::test]
    fn test_register_buffer() {
        let mut slice = vec![0u8; 32].into_stable_raw_slice();
        let slice_ptr = slice.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice_len = slice.get_pinned_slice().len();

        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let register_context = io_uring_register_buffers_context();
        register_context
            .expect()
            .once()
            .with(always(), iovecs_eq(vec![(slice_ptr, slice_len)]), eq(1))
            .return_const(0);
        let _registered = ring
            .register_buffer(slice)
            .expect("failed to register buffer");
    }

    #[test_log::test]
    fn test_register_buffer_twice() {
        let mut slice0 = vec![0u8; 32].into_stable_raw_slice();
        let slice0_ptr = slice0.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice0_len = slice0.get_pinned_slice().len();
        let mut slice1 = vec![0u8; 16].into_stable_raw_slice();
        let slice1_ptr = slice1.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice1_len = slice1.get_pinned_slice().len();

        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut sequence = Sequence::new();
        let register_context = io_uring_register_buffers_context();
        let unregister_context = io_uring_unregister_buffers_context();
        register_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(always(), iovecs_eq(vec![(slice0_ptr, slice0_len)]), eq(1))
            .return_const(0);
        unregister_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        register_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(
                always(),
                iovecs_eq(vec![(slice0_ptr, slice0_len), (slice1_ptr, slice1_len)]),
                eq(2),
            )
            .return_const(0);
        let _registered = ring
            .register_buffer(slice0)
            .expect("failed to register buffer");
        let _registered = ring
            .register_buffer(slice1)
            .expect("failed to register buffer");
    }

    #[test_log::test]
    fn test_register_buffer_failed() {
        let mut slice = vec![0u8; 32].into_stable_raw_slice();
        let slice_ptr = slice.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice_len = slice.get_pinned_slice().len();

        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let register_context = io_uring_register_buffers_context();
        register_context
            .expect()
            .once()
            .with(always(), iovecs_eq(vec![(slice_ptr, slice_len)]), eq(1))
            .return_const(-1);
        let err = ring
            .register_buffer(slice)
            .expect_err("register buffer worked");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test_log::test]
    fn test_register_buffer_twice_unregister_failed() {
        let mut slice0 = vec![0u8; 32].into_stable_raw_slice();
        let slice0_ptr = slice0.get_pinned_slice_mut().as_non_null().as_ptr().cast();
        let slice0_len = slice0.get_pinned_slice().len();
        let slice1 = vec![0u8; 16].into_stable_raw_slice();

        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut sequence = Sequence::new();
        let register_context = io_uring_register_buffers_context();
        let unregister_context = io_uring_unregister_buffers_context();
        register_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(always(), iovecs_eq(vec![(slice0_ptr, slice0_len)]), eq(1))
            .return_const(0);
        unregister_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(-1);
        let _registered = ring
            .register_buffer(slice0)
            .expect("failed to register buffer");
        let err = ring
            .register_buffer(slice1)
            .expect_err("register buffer worked");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test_log::test]
    fn test_enqueue() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, _flag) = test_waker();

        let mut sqe = Sqe::ZEROED_RAW;
        sqe.flags = SqeFlags::FIXED_FILE.bits();
        let sqe_context = io_uring_get_sqe_context();
        sqe_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe);

        // SAFETY: op outlives the ring usage in this test.
        let index = unsafe { ring.enqueue(&raw mut op, &waker) }.expect("failed to enqueue op");
        sqe_context.checkpoint();
        assert_eq!(sqe.fd, 1, "prepare should set fd to 1");
        assert_eq!(sqe.user_data, 0, "first slab index should be 0");
        assert_eq!(index.index(), 0, "returned index should match slab index");
        assert!(ring.ops.contains(0), "op should be tracked in slab");
    }

    #[test_log::test]
    fn test_enqueue_out_of_sqe() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, _flag) = test_waker();

        let sqe_context = io_uring_get_sqe_context();
        sqe_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(std::ptr::null_mut());

        // SAFETY: op outlives ring usage in this test.
        let err = unsafe { ring.enqueue(&raw mut op, &waker) }.expect_err("enqueue op worked");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::ResourceBusy
        );
    }

    #[rstest::rstest]
    #[case::empty(0)]
    #[case::one(1)]
    #[test_log::test]
    fn test_submit_pending(#[case] result: i32) {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        ring.has_pending = true;
        let submit_context = io_uring_submit_and_get_events_context();
        submit_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(result);
        ring.submit_pending().expect("failed to submit pending");
    }

    #[test_log::test]
    fn test_submit_pending_error() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        ring.has_pending = true;
        let submit_context = io_uring_submit_and_get_events_context();
        submit_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(-1);
        let err = ring.submit_pending().expect_err("submit pending worked");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test_log::test]
    fn test_poll_empty() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        // Mock CQ pointers are null → cq_ready() returns 1 (assume work available)
        // → peek is called and returns 0 (no actual CQEs).
        let peek_context = io_uring_peek_batch_cqe_context();
        peek_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .return_const(0u32);

        ring.poll().expect("failed to poll");
    }

    #[test_log::test]
    fn test_poll_one() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, woke) = test_waker();
        let op_idx = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        ring.has_pending = true;
        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        cqe.res = 42;
        let cqe_ptr = &raw mut cqe;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(len >= 1, "peek batch should have space for at least 1 CQE");
                // SAFETY: array has enough space
                unsafe {
                    array.write(cqe_ptr);
                }
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        peek_context.checkpoint();
        advance_context.checkpoint();
        assert_eq!(
            op.0.get(),
            42,
            "op should have been completed with result 42"
        );
        assert!(
            ring.ops.is_empty(),
            "op should be removed from slab after CQE"
        );
        assert!(*woke.lock().unwrap(), "waker should have been woken");
    }

    #[test_log::test]
    fn test_poll_same_op_twice_more() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, woke) = test_waker();
        let op_idx = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        ring.has_pending = true;

        // First CQE with MORE flag
        let mut cqe0 = Cqe::ZEROED_RAW;
        cqe0.user_data = op_idx as u64;
        cqe0.res = 42;
        cqe0.flags = CqeFlags::MORE.bits();
        let cqe0_ptr = &raw mut cqe0;

        // Second CQE without MORE flag (final)
        let mut cqe1 = Cqe::ZEROED_RAW;
        cqe1.user_data = op_idx as u64;
        cqe1.res = 1;
        let cqe1_ptr = &raw mut cqe1;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(len >= 1, "peek batch should have space for at least 1 CQE");
                unsafe { array.write(cqe0_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        peek_context.checkpoint();
        advance_context.checkpoint();
        assert_eq!(op.0.get(), 42, "first CQE should set result to 42");
        assert!(!ring.ops.is_empty(), "slot should stay for multishot");
        assert!(*woke.lock().unwrap(), "waker should be woken (by_ref)");

        // Reset woke flag for second poll
        *woke.lock().unwrap() = false;

        // Second poll: final CQE (no MORE)
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(len >= 1, "peek batch should have space for at least 1 CQE");
                unsafe { array.write(cqe1_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        peek_context.checkpoint();
        advance_context.checkpoint();
        assert_eq!(op.0.get(), 43, "cumulative result should be 42+1=43");
        assert!(
            ring.ops.is_empty(),
            "slot should be removed after final CQE"
        );
        assert!(*woke.lock().unwrap(), "waker should be woken on final CQE");
    }

    #[test_log::test]
    fn test_poll_cancelled_slot_discards_cqe() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let op_idx = ring.ops.insert(OpSlot::Cancelled { residual: None });
        ring.has_pending = true;
        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        cqe.res = 42;
        let cqe_ptr = &raw mut cqe;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert!(ring.ops.is_empty(), "tombstone should be removed");
    }

    #[test_log::test]
    fn test_set_waker_updates_active_slot() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker1, _) = test_waker();
        let (waker2, woke2) = test_waker();
        let index = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker1),
        });

        // Different waker should cause a clone
        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.set_waker(OpKey::from_index(index), &waker2) };

        // Verify by checking that waking the slot uses waker2
        if let OpSlot::Active { waker, .. } = &ring.ops[index] {
            // SAFETY: test_waker is stack-allocated and alive.
            unsafe {
                waker.wake_by_ref();
            }
        }
        assert!(*woke2.lock().unwrap(), "waker2 should be stored and woken");
    }

    #[test_log::test]
    fn test_set_waker_no_clone_when_same() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, _) = test_waker();
        let index = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });

        // Same waker should not trigger a clone (will_wake returns true)
        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.set_waker(OpKey::from_index(index), &waker) };
        // No assertion needed — just verifying no panic/crash
    }

    #[test_log::test]
    fn test_set_waker_on_cancelled_wakes_immediately() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let index = ring.ops.insert(OpSlot::Cancelled { residual: None });
        let (waker, woke) = test_waker();

        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.set_waker(OpKey::from_index(index), &waker) };
        assert!(
            *woke.lock().unwrap(),
            "waker should be woken immediately on Cancelled slot"
        );
    }

    #[test_log::test]
    fn test_cancel_slot() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, _) = test_waker();
        let index = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });

        let mut sqe = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().once().return_const_st(&raw mut sqe);
        let cancel_context = io_uring_prep_cancel_context();
        cancel_context.expect().once().return_const(());

        // SAFETY: index is a live Active slot we just inserted.
        unsafe { ring.cancel_slot(OpKey::from_index(index), None) };
        sqe_context.checkpoint();
        cancel_context.checkpoint();
        assert!(
            matches!(ring.ops[index], OpSlot::Cancelled { .. }),
            "slot should transition to Cancelled"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "already cancelled")]
    fn test_cancel_slot_double_cancel_panics() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let index = ring.ops.insert(OpSlot::Cancelled { residual: None });
        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.cancel_slot(OpKey::from_index(index), None) };
    }

    #[test_log::test]
    fn test_detach_slot() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, woke) = test_waker();
        let index = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });

        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        // SAFETY: index is a live Active slot we just inserted.
        unsafe { ring.detach_slot(OpKey::from_index(index), boxed) };
        assert!(
            matches!(ring.ops[index], OpSlot::Detached { .. }),
            "slot should transition to Detached"
        );

        // Verify waker was preserved
        if let OpSlot::Detached { waker: stored, .. } = &ring.ops[index] {
            stored.wake_by_ref();
        }
        assert!(*woke.lock().unwrap(), "original waker should be preserved");
    }

    #[test_log::test]
    fn test_poll_never_panic() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut cqe = Cqe::ZEROED_RAW;
        // Does not belong to any op
        cqe.user_data = 1234;
        let cqe_ptr = &raw mut cqe;

        ring.has_pending = true;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(len >= 1, "peek batch should have space for at least 1 CQE");
                unsafe { array.write(cqe_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
    }

    #[test_log::test]
    fn test_poll_wait_one() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, woke) = test_waker();
        let op_idx = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        ring.has_pending = true;
        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        cqe.res = 42;
        let cqe_ptr = &raw mut cqe;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let wait_context = io_uring_wait_cqe_context();
        let seen_context = io_uring_cqe_seen_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        wait_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always())
            .returning_st(move |_, ptr| {
                unsafe { ptr.write(cqe_ptr) };
                0
            });
        seen_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), ptr_eq(cqe_ptr))
            .return_const(());
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .return_const(0u32);

        ring.poll_wait().expect("failed to poll");
        assert_eq!(op.0.get(), 42, "op should complete with result 42");
        assert!(ring.ops.is_empty(), "op should be removed after completion");
        assert!(*woke.lock().unwrap(), "waker should have been woken");
    }

    #[test_log::test]
    fn test_poll_wait_would_block() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let wait_context = io_uring_wait_cqe_context();
        wait_context.expect().never();

        let err = ring.poll_wait().expect_err("failed to poll");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::WouldBlock,
            "should return WouldBlock when no ops are in-flight"
        );
    }

    /// A simpler op that does not assert on flags.
    #[derive(Debug, Default)]
    struct SimpleOp {
        fd: i32,
    }

    impl SimpleOp {
        fn with_fd(fd: i32) -> Self {
            Self { fd }
        }
    }

    impl Op for SimpleOp {
        fn op_code(&self) -> UringOperation {
            UringOperation::Nop
        }

        unsafe fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
            sqe.fd = self.fd;
        }

        unsafe fn complete(self: Pin<&mut Self>, _cqe: &mut Cqe) {}

        fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
            None
        }
    }

    #[test_log::test]
    fn test_sq_space_left() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let space_context = io_uring_sq_space_left_context();
        space_context
            .expect()
            .once()
            .with(always())
            .return_const(8u32);

        assert_eq!(ring.sq_space_left(), 8, "should report 8 free SQE slots");
    }

    #[test_log::test]
    fn test_is_idle_on_fresh_ring() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        assert!(ring.is_idle(), "fresh ring with no ops should be idle");
    }

    #[test_log::test]
    fn test_enqueue_linked_sets_link_flags() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op1 = SimpleOp::with_fd(10);
        let mut op2 = SimpleOp::with_fd(20);
        let mut op3 = SimpleOp::with_fd(30);
        let (waker, _) = test_waker();

        let space_context = io_uring_sq_space_left_context();
        space_context.expect().once().return_const(8u32);

        let mut sqe1 = Sqe::ZEROED_RAW;
        let mut sqe2 = Sqe::ZEROED_RAW;
        let mut sqe3 = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        let mut seq = Sequence::new();
        sqe_context
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe1);
        sqe_context
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe2);
        sqe_context
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe3);

        let ops: &[*mut dyn Op] = &[&raw mut op1, &raw mut op2, &raw mut op3];
        // SAFETY: ops are local and live for the duration of this test
        let indices =
            // SAFETY: op is pinned on the stack and outlives the poll cycle.
            // SAFETY: op is pinned on the stack and outlives the poll cycle.
            unsafe { ring.enqueue_linked(ops, &waker) }.expect("enqueue_linked should succeed");

        assert_eq!(indices.len(), 3, "should return 3 slab indices");

        // SAFETY: sqe1/sqe2/sqe3 are local variables with the same repr(C) layout as Sqe
        let sqe1_wrapped = unsafe { &*(&raw const sqe1).cast::<Sqe>() };
        let sqe2_wrapped = unsafe { &*(&raw const sqe2).cast::<Sqe>() };
        let sqe3_wrapped = unsafe { &*(&raw const sqe3).cast::<Sqe>() };

        assert!(
            sqe1_wrapped.flags.contains(SqeFlags::IO_LINK),
            "first SQE should have IO_LINK flag"
        );
        assert!(
            sqe2_wrapped.flags.contains(SqeFlags::IO_LINK),
            "second SQE should have IO_LINK flag"
        );
        assert!(
            !sqe3_wrapped.flags.contains(SqeFlags::IO_LINK),
            "last SQE should NOT have IO_LINK flag"
        );

        assert_eq!(sqe1_wrapped.fd, 10, "first op should set fd=10");
        assert_eq!(sqe2_wrapped.fd, 20, "second op should set fd=20");
        assert_eq!(sqe3_wrapped.fd, 30, "third op should set fd=30");

        assert_eq!(ring.ops.len(), 3, "all 3 ops should be tracked in slab");
    }

    #[test_log::test]
    fn test_enqueue_linked_too_few_ops() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = SimpleOp::default();
        let (waker, _) = test_waker();
        let ops: &[*mut dyn Op] = &[&raw mut op];
        // SAFETY: op is local
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        let err = unsafe { ring.enqueue_linked(ops, &waker) }
            .expect_err("enqueue_linked with 1 op should fail");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::InvalidInput,
        );
    }

    #[test_log::test]
    fn test_enqueue_linked_not_enough_space() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op1 = SimpleOp::default();
        let mut op2 = SimpleOp::default();
        let mut op3 = SimpleOp::default();
        let (waker, _) = test_waker();

        let space_context = io_uring_sq_space_left_context();
        space_context.expect().once().return_const(2u32);

        let ops: &[*mut dyn Op] = &[&raw mut op1, &raw mut op2, &raw mut op3];
        // SAFETY: ops are local
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        let err = unsafe { ring.enqueue_linked(ops, &waker) }
            .expect_err("enqueue_linked with insufficient space should fail");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::ResourceBusy,
        );
    }

    #[test_log::test]
    fn test_sqpoll_sets_params_flags() {
        let init_context = io_uring_queue_init_params_context();
        init_context.expect().once().returning(init_default_return);
        let _exit_context = configure_exit_default();

        let ring = Uring::builder()
            .sqpoll(&Sqpoll::new(Duration::from_millis(500)))
            .build()
            .expect("failed to build ring");
        init_context.checkpoint();

        assert!(
            ring.params().flags & rivio_liburing_sys::IORING_SETUP_SQPOLL != 0,
            "SQPOLL flag should be set in params"
        );
        assert_eq!(
            ring.params().sq_thread_idle,
            500,
            "sq_thread_idle should match configured duration"
        );
        assert!(ring.is_sqpoll(), "is_sqpoll() should return true");
    }

    #[test_log::test]
    fn test_sqpoll_with_cpu_affinity() {
        let init_context = io_uring_queue_init_params_context();
        init_context.expect().once().returning(init_default_return);
        let _exit_context = configure_exit_default();

        let ring = Uring::builder()
            .sqpoll(&Sqpoll::new(Duration::from_millis(200)).cpu(7))
            .build()
            .expect("failed to build ring");
        init_context.checkpoint();

        assert!(
            ring.params().flags & rivio_liburing_sys::IORING_SETUP_SQPOLL != 0,
            "SQPOLL flag should be set"
        );
        assert!(
            ring.params().flags & rivio_liburing_sys::IORING_SETUP_SQ_AFF != 0,
            "SQ_AFF flag should be set when cpu is specified"
        );
        assert_eq!(
            ring.params().sq_thread_idle,
            200,
            "sq_thread_idle should be 200"
        );
        assert_eq!(ring.params().sq_thread_cpu, 7, "sq_thread_cpu should be 7");
    }

    #[test_log::test]
    fn test_is_sqpoll_false_by_default() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();

        let ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        assert!(!ring.is_sqpoll(), "is_sqpoll() should be false by default");
    }

    #[test_log::test]
    fn test_ring_fd_returns_fd_from_ring() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();

        let ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        // The mock initializes io_uring with zeroed memory, so ring_fd is 0.
        assert_eq!(
            ring.ring_fd(),
            0,
            "ring_fd must return the fd from the ring struct"
        );
    }

    #[test_log::test]
    fn test_sqpoll_attach_sets_flags_and_wq_fd() {
        let init_context = io_uring_queue_init_params_context();
        init_context.expect().once().returning(init_default_return);
        let _exit_context = configure_exit_default();

        let ring = Uring::builder()
            .sqpoll_attach(42)
            .build()
            .expect("failed to build ring");
        init_context.checkpoint();

        assert!(
            ring.params().flags & rivio_liburing_sys::IORING_SETUP_SQPOLL != 0,
            "SQPOLL flag should be set"
        );
        assert!(
            ring.params().flags & rivio_liburing_sys::IORING_SETUP_ATTACH_WQ != 0,
            "ATTACH_WQ flag should be set"
        );
        assert_eq!(ring.params().wq_fd, 42, "wq_fd should match leader fd");
    }

    #[test_log::test]
    fn test_poll_two() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op0 = DummyOp::default();
        let mut op1 = DummyOp::default();
        let (waker0, woke0) = test_waker();
        let (waker1, woke1) = test_waker();
        let idx0 = ring.ops.insert(OpSlot::Active {
            op: &raw mut op0,
            waker: BorrowedWakerRef::from_waker(&waker0),
        });
        let idx1 = ring.ops.insert(OpSlot::Active {
            op: &raw mut op1,
            waker: BorrowedWakerRef::from_waker(&waker1),
        });
        ring.has_pending = true;

        let mut cqe0 = Cqe::ZEROED_RAW;
        cqe0.user_data = idx0 as u64;
        cqe0.res = 42;
        let cqe0_ptr = &raw mut cqe0;

        let mut cqe1 = Cqe::ZEROED_RAW;
        cqe1.user_data = idx1 as u64;
        cqe1.res = 43;
        let cqe1_ptr = &raw mut cqe1;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(len >= 2, "peek batch should have space for at least 2 CQEs");
                unsafe {
                    array.write(cqe0_ptr);
                    array.add(1).write(cqe1_ptr);
                }
                2
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(2))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert_eq!(op0.0.get(), 42, "first op should complete with 42");
        assert_eq!(op1.0.get(), 43, "second op should complete with 43");
        assert!(ring.ops.is_empty(), "all ops should be removed from slab");
        assert!(*woke0.lock().unwrap(), "first waker should be woken");
        assert!(*woke1.lock().unwrap(), "second waker should be woken");
    }

    #[test_log::test]
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::too_many_lines
    )]
    fn test_poll_two_batches() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        // Create 8 ops — exceeds BATCH_SIZE (5), forcing two peek iterations.
        let mut ops: Vec<DummyOp> = (0..8).map(|_| DummyOp::default()).collect();
        let (waker, _) = test_waker();
        let indices: Vec<usize> = ops
            .iter_mut()
            .map(|op| {
                ring.ops.insert(OpSlot::Active {
                    op: &raw mut *op,
                    waker: BorrowedWakerRef::from_waker(&waker),
                })
            })
            .collect();
        ring.has_pending = true;

        let mut batch0_cqes: Vec<_> = indices[..5]
            .iter()
            .enumerate()
            .map(|(i, &idx)| {
                let mut cqe: io_uring_cqe = unsafe { std::mem::zeroed() };
                cqe.user_data = idx as u64;
                cqe.res = (42 + i) as i32;
                cqe
            })
            .collect();
        let mut batch1_cqes: Vec<_> = indices[5..]
            .iter()
            .enumerate()
            .map(|(i, &idx)| {
                let mut cqe: io_uring_cqe = unsafe { std::mem::zeroed() };
                cqe.user_data = idx as u64;
                cqe.res = (47 + i) as i32;
                cqe
            })
            .collect();

        let batch0_ptrs: Vec<_> = batch0_cqes.iter_mut().map(std::ptr::from_mut).collect();
        let batch1_ptrs: Vec<_> = batch1_cqes.iter_mut().map(std::ptr::from_mut).collect();

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(
                    len as usize >= batch0_ptrs.len(),
                    "peek batch should have space for first batch"
                );
                unsafe {
                    for (i, ptr) in batch0_ptrs.iter().copied().enumerate() {
                        array.add(i).write(ptr);
                    }
                }
                batch0_ptrs.len() as u32
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(5))
            .return_const(());
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, len| {
                assert!(
                    len as usize >= batch1_ptrs.len(),
                    "peek batch should have space for second batch"
                );
                unsafe {
                    for (i, ptr) in batch1_ptrs.iter().copied().enumerate() {
                        array.add(i).write(ptr);
                    }
                }
                batch1_ptrs.len() as u32
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(3))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        for (i, op) in ops.iter().enumerate() {
            assert_eq!(
                op.0.get(),
                (42 + i) as i32,
                "op {i} should complete with result {}",
                42 + i
            );
        }
        assert!(ring.ops.is_empty(), "all ops should be drained");
    }

    #[test_log::test]
    fn test_poll_wait_two() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op0 = DummyOp::default();
        let mut op1 = DummyOp::default();
        let (waker, _) = test_waker();
        let idx0 = ring.ops.insert(OpSlot::Active {
            op: &raw mut op0,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        let idx1 = ring.ops.insert(OpSlot::Active {
            op: &raw mut op1,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        ring.has_pending = true;

        let mut cqe0 = Cqe::ZEROED_RAW;
        cqe0.user_data = idx0 as u64;
        cqe0.res = 42;
        let cqe0_ptr = &raw mut cqe0;

        let mut cqe1 = Cqe::ZEROED_RAW;
        cqe1.user_data = idx1 as u64;
        cqe1.res = 43;
        let cqe1_ptr = &raw mut cqe1;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let wait_context = io_uring_wait_cqe_context();
        let seen_context = io_uring_cqe_seen_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        wait_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always())
            .returning_st(move |_, ptr| {
                unsafe { ptr.write(cqe0_ptr) };
                0
            });
        seen_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), ptr_eq(cqe0_ptr))
            .return_const(());
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe1_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll_wait().expect("failed to poll");
        assert_eq!(op0.0.get(), 42, "first op should complete with 42");
        assert_eq!(op1.0.get(), 43, "second op should complete with 43");
        assert!(ring.ops.is_empty(), "all ops should be drained");
    }

    #[test_log::test]
    fn test_poll_wait_error() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, _) = test_waker();
        ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        ring.has_pending = true;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let wait_context = io_uring_wait_cqe_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        wait_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always())
            .return_const(-1);

        let err = ring.poll_wait().expect_err("poll_wait should fail");
        assert_eq!(
            err.current_context().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test_log::test]
    fn test_is_idle_false_after_enqueue() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = SimpleOp::with_fd(5);
        let (waker, _) = test_waker();
        let mut sqe = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().once().return_const_st(&raw mut sqe);

        // SAFETY: op is local and outlives the ring usage
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        unsafe { ring.enqueue(&raw mut op, &waker) }.expect("enqueue should succeed");

        assert!(!ring.is_idle(), "ring should not be idle after enqueue");
    }

    #[test_log::test]
    fn test_is_idle_true_after_poll_drains_all_ops() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, _) = test_waker();
        let op_idx = ring.ops.insert(OpSlot::Active {
            op: &raw mut op,
            waker: BorrowedWakerRef::from_waker(&waker),
        });
        ring.has_pending = true;

        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        let cqe_ptr = &raw mut cqe;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(1);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("poll should succeed");
        assert!(
            ring.is_idle(),
            "ring should be idle after poll drains all ops"
        );
    }

    #[test_log::test]
    fn test_enqueue_hardlinked_sets_hardlink_flags() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op1 = SimpleOp::with_fd(1);
        let mut op2 = SimpleOp::with_fd(2);
        let (waker, _) = test_waker();

        let space_context = io_uring_sq_space_left_context();
        space_context.expect().once().return_const(4u32);

        let mut sqe1 = Sqe::ZEROED_RAW;
        let mut sqe2 = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        let mut seq = Sequence::new();
        sqe_context
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe1);
        sqe_context
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe2);

        let ops: &[*mut dyn Op] = &[&raw mut op1, &raw mut op2];
        // SAFETY: ops are local
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        unsafe { ring.enqueue_hardlinked(ops, &waker) }.expect("enqueue_hardlinked should succeed");

        let sqe1_wrapped = unsafe { &*(&raw const sqe1).cast::<Sqe>() };
        let sqe2_wrapped = unsafe { &*(&raw const sqe2).cast::<Sqe>() };

        assert!(
            sqe1_wrapped.flags.contains(SqeFlags::IO_HARDLINK),
            "first SQE should have IO_HARDLINK flag"
        );
        assert!(
            !sqe2_wrapped.flags.contains(SqeFlags::IO_HARDLINK),
            "last SQE should NOT have IO_HARDLINK flag"
        );
    }

    #[test_log::test]
    fn test_process_cqe_detached_slot() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        let (waker, woke) = test_waker();
        let op_idx = ring.ops.insert(OpSlot::Detached { op: boxed, waker });
        ring.has_pending = true;

        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        cqe.res = 0;
        let cqe_ptr = &raw mut cqe;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert!(
            ring.ops.is_empty(),
            "detached slot should be removed after CQE"
        );
        assert!(*woke.lock().unwrap(), "waker should be woken");
    }

    #[test_log::test]
    fn test_poll_cancelled_slot_with_more_flag_keeps_tombstone() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let op_idx = ring.ops.insert(OpSlot::Cancelled { residual: None });
        ring.has_pending = true;

        // CQE with MORE flag — tombstone should stay
        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        cqe.res = 42;
        cqe.flags = CqeFlags::MORE.bits();
        let cqe_ptr = &raw mut cqe;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert!(
            !ring.ops.is_empty(),
            "tombstone should remain when MORE flag is set"
        );
        assert!(
            matches!(ring.ops[op_idx], OpSlot::Cancelled { .. }),
            "slot should remain as Cancelled"
        );
    }

    #[test_log::test]
    fn test_set_waker_updates_detached_slot() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        let (waker1, _) = test_waker();
        let (waker2, woke2) = test_waker();
        let index = ring.ops.insert(OpSlot::Detached {
            op: boxed,
            waker: waker1,
        });

        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.set_waker(OpKey::from_index(index), &waker2) };

        if let OpSlot::Detached { waker, .. } = &ring.ops[index] {
            waker.wake_by_ref();
        }
        assert!(*woke2.lock().unwrap(), "waker2 should be stored");
    }

    #[test_log::test]
    #[should_panic(expected = "detach_slot called on non-Active slot")]
    fn test_detach_slot_panics_on_cancelled() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let index = ring.ops.insert(OpSlot::Cancelled { residual: None });

        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.detach_slot(OpKey::from_index(index), boxed) };
    }

    #[test_log::test]
    #[should_panic(expected = "detach_slot called on non-Active slot")]
    fn test_detach_slot_panics_on_detached() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let (waker, _) = test_waker();
        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        let index = ring.ops.insert(OpSlot::Detached { op: boxed, waker });

        // Double-detach should panic
        let boxed2: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.detach_slot(OpKey::from_index(index), boxed2) };
    }

    #[test_log::test]
    #[should_panic(expected = "cannot cancel a detached slot")]
    fn test_cancel_slot_panics_on_detached() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let (waker, _) = test_waker();
        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        let index = ring.ops.insert(OpSlot::Detached { op: boxed, waker });

        // SAFETY: index is a live slot we just inserted.
        unsafe { ring.cancel_slot(OpKey::from_index(index), None) };
    }

    #[test_log::test]
    fn test_process_cqe_detached_slot_with_more_flag() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let boxed: Pin<Box<dyn StoresOp>> = Box::pin(CheckedOpWrapper::new(Nop));
        let (waker, woke) = test_waker();
        let op_idx = ring.ops.insert(OpSlot::Detached { op: boxed, waker });
        ring.has_pending = true;

        // First CQE with MORE flag — slot should stay
        let mut cqe0 = Cqe::ZEROED_RAW;
        cqe0.user_data = op_idx as u64;
        cqe0.res = 1;
        cqe0.flags = CqeFlags::MORE.bits();
        let cqe0_ptr = &raw mut cqe0;

        let mut sequence = Sequence::new();
        let submit_context = io_uring_submit_and_get_events_context();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        submit_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(0);
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe0_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert!(
            !ring.ops.is_empty(),
            "detached slot should remain when MORE flag is set"
        );
        assert!(
            matches!(ring.ops[op_idx], OpSlot::Detached { .. }),
            "slot should remain as Detached"
        );
        assert!(
            *woke.lock().unwrap(),
            "waker should be woken via wake_by_ref"
        );

        // Second poll: final CQE (no MORE) — slot should be removed
        *woke.lock().unwrap() = false;
        let mut cqe1 = Cqe::ZEROED_RAW;
        cqe1.user_data = op_idx as u64;
        cqe1.res = 0;
        let cqe1_ptr = &raw mut cqe1;

        let submit_context = io_uring_submit_and_get_events_context();
        submit_context.expect().return_const(0i32);
        peek_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe1_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert!(
            ring.ops.is_empty(),
            "detached slot should be removed after final CQE"
        );
        assert!(*woke.lock().unwrap(), "waker should be woken on final CQE");
    }

    #[test_log::test]
    fn test_enqueue_poll_wake_roundtrip() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();
        let (waker, woke) = test_waker();

        let mut sqe = Sqe::ZEROED_RAW;
        sqe.flags = SqeFlags::FIXED_FILE.bits();
        let sqe_context = io_uring_get_sqe_context();
        sqe_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe);

        // SAFETY: op outlives ring usage in this test
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        let index = unsafe { ring.enqueue(&raw mut op, &waker) }.expect("enqueue failed");
        sqe_context.checkpoint();
        assert_eq!(index.index(), 0, "first slab index should be 0");
        assert!(!ring.is_idle(), "ring should not be idle after enqueue");

        // Now simulate CQE arrival
        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = index.index() as u64;
        cqe.res = 99;
        let cqe_ptr = &raw mut cqe;

        let submit_context = io_uring_submit_and_get_events_context();
        submit_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const(1i32);

        let mut sequence = Sequence::new();
        let peek_context = io_uring_peek_batch_cqe_context();
        let advance_context = io_uring_cq_advance_context();
        peek_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), eq(5))
            .returning_st(move |_, array, _| {
                unsafe { array.write(cqe_ptr) };
                1
            });
        advance_context
            .expect()
            .once()
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), eq(1))
            .return_const(());
        peek_context
            .expect()
            .times(1..)
            .in_sequence(&mut sequence)
            .with(ptr_eq(&raw mut ring.ring), always(), always())
            .return_const(0u32);

        ring.poll().expect("failed to poll");
        assert_eq!(
            op.0.get(),
            99,
            "op should have been completed with result 99"
        );
        assert!(
            *woke.lock().unwrap(),
            "waker passed to enqueue should be woken"
        );
        assert!(ring.is_idle(), "ring should be idle after all ops complete");
    }

    #[test_log::test]
    fn test_cancel_slot_stores_residual() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = SimpleOp::default();
        let (waker, _) = test_waker();
        let mut sqe = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().return_const_st(&raw mut sqe);
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        let index = unsafe { ring.enqueue(&raw mut op, &waker) }.expect("enqueue");
        sqe_context.checkpoint();

        let mut sqe2 = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().once().return_const_st(&raw mut sqe2);
        let cancel_context = io_uring_prep_cancel_context();
        cancel_context.expect().once().return_const(());

        let residual: Box<dyn std::any::Any> = Box::new(42u32);
        // SAFETY: index was returned by enqueue above and the slot is still live.
        unsafe { ring.cancel_slot(index, Some(residual)) };
        sqe_context.checkpoint();
        cancel_context.checkpoint();
        assert!(
            matches!(&ring.ops[index.index()], OpSlot::Cancelled { residual } if residual.is_some()),
            "slot should hold the residual"
        );
    }

    #[test_log::test]
    fn test_cancel_slot_with_none_residual() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = SimpleOp::default();
        let (waker, _) = test_waker();
        let mut sqe = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().return_const_st(&raw mut sqe);
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        let index = unsafe { ring.enqueue(&raw mut op, &waker) }.expect("enqueue");
        sqe_context.checkpoint();

        let mut sqe2 = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().once().return_const_st(&raw mut sqe2);
        let cancel_context = io_uring_prep_cancel_context();
        cancel_context.expect().once().return_const(());

        // SAFETY: index was returned by enqueue above and the slot is still live.
        unsafe { ring.cancel_slot(index, None) };
        sqe_context.checkpoint();
        cancel_context.checkpoint();
        assert!(
            matches!(&ring.ops[index.index()], OpSlot::Cancelled { residual } if residual.is_none()),
            "slot should be Cancelled with no residual"
        );
    }

    #[test_log::test]
    fn test_cancel_slot_enqueues_async_cancel() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = SimpleOp::default();
        let (waker, _) = test_waker();
        let mut sqe1 = Sqe::ZEROED_RAW;
        let sqe_context = io_uring_get_sqe_context();
        // First call: for the original enqueue
        sqe_context.expect().once().return_const_st(&raw mut sqe1);
        // SAFETY: op is pinned on the stack and outlives the poll cycle.
        let index = unsafe { ring.enqueue(&raw mut op, &waker) }.expect("enqueue");
        sqe_context.checkpoint();

        // Second call: for the cancel SQE
        let mut sqe2 = Sqe::ZEROED_RAW;
        let cancel_context = io_uring_prep_cancel_context();
        cancel_context.expect().once().return_const(());
        let sqe_context = io_uring_get_sqe_context();
        sqe_context.expect().once().return_const_st(&raw mut sqe2);

        // SAFETY: index was returned by enqueue above and the slot is still live.
        unsafe { ring.cancel_slot(index, None) };
        sqe_context.checkpoint();
        cancel_context.checkpoint();

        // The cancel op itself got a slot
        assert_eq!(ring.ops.len(), 2, "should have original + cancel slot");
        assert!(ring.has_pending, "should have pending submissions");
    }

    struct DropDetector(Rc<Cell<bool>>);
    impl Drop for DropDetector {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    #[test_log::test]
    fn test_process_cqe_cancelled_drops_residual() {
        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let drop_flag = Rc::new(Cell::new(false));
        let residual: Box<dyn std::any::Any> = Box::new(DropDetector(drop_flag.clone()));
        let op_idx = ring.ops.insert(OpSlot::Cancelled {
            residual: Some(residual),
        });

        let mut cqe = Cqe::ZEROED_RAW;
        cqe.user_data = op_idx as u64;
        let cqe_ptr = NonNull::new(&raw mut cqe).unwrap();

        ring.process_cqe(cqe_ptr);
        assert!(
            drop_flag.get(),
            "residual should be dropped when CQE arrives"
        );
        assert!(ring.ops.get(op_idx).is_none(), "slot should be removed");
    }

    /// Waker vtable whose clone panics — used to prove enqueue never clones.
    static NO_CLONE_VTABLE: RawWakerVTable = RawWakerVTable::new(
        |_| panic!("waker_clone must not be called on enqueue"),
        |_| {},
        |_| {},
        |_| {},
    );

    #[test_log::test]
    fn test_enqueue_does_not_clone_waker() {
        let raw = RawWaker::new(std::ptr::null(), &NO_CLONE_VTABLE);
        // SAFETY: Our vtable functions satisfy the RawWaker contract.
        let waker = ManuallyDrop::new(unsafe { Waker::from_raw(raw) });

        let init_context = configure_init_default();
        let _exit_context = configure_exit_default();
        let mut ring = Uring::new().expect("failed to create ring");
        init_context.checkpoint();

        let mut op = DummyOp::default();

        let mut sqe = Sqe::ZEROED_RAW;
        sqe.flags = SqeFlags::FIXED_FILE.bits();
        let sqe_context = io_uring_get_sqe_context();
        sqe_context
            .expect()
            .once()
            .with(ptr_eq(&raw mut ring.ring))
            .return_const_st(&raw mut sqe);

        // SAFETY: op is pinned on the stack, waker's static vtable + null data
        // is valid for the slot's lifetime (until we manually remove below).
        let index = unsafe { ring.enqueue(&raw mut op, &waker) };
        sqe_context.checkpoint();
        assert!(index.is_ok(), "enqueue should succeed without cloning");

        // Manually remove the slot to clean up (cancel_slot would need another
        // SQE mock for the AsyncCancel op).
        ring.ops.remove(index.unwrap().index());
    }
}
