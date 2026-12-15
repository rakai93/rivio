use std::alloc::Layout;
use std::cell::Cell;
use std::fmt;
use std::io;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::ptr::NonNull;

use bytes::{Buf, BufMut, buf::UninitSlice};
use rivio_uring::{
    memory::{
        PinnedRawSlice, SplittableRawSlice, StableRawSlice,
        boxed_slice::BorrowedRawSlice,
        provided_buffer::ProvidedChunk,
        registered_slice::{Registered, RegisteredChunk, RegisteredSlice},
    },
    op::{
        IntoReadKind, IntoRecvKind, IntoSendKind, IntoWriteKind, KernelResidual,
        ProvidedBufferSource, ResumableReadKind, ResumableRecvKind, ResumableSendKind,
        ResumableWriteKind, UsingBufMutRegistered, UsingBufRegistered, using_buf_mut_registered,
        using_buf_registered,
    },
};

use crate::{
    memory::{
        AllocatedChunk,
        aligned::Aligned,
        allocator::Allocator,
        io_owner::{MemorySource, OwnerPtr},
        io_view::IoBufferView,
    },
    utils::PowerOfTwo,
};

/// Describes requirements that must be fulfilled by an I/O buffer.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoRequirements {
    /// If set, the memory must be aligned by the given alignment.
    pub alignment: Option<PowerOfTwo>,
    /// If set, a write operation using the buffer must always write data with the size
    /// being a multiple of this value. If required, the data must be extended e.g. by zeros
    /// to match the size.
    pub minimum_write_size: Option<PowerOfTwo>,
}

impl IoRequirements {
    /// Merges multiple I/O requirements into a single object that fulfills the minimal requirements
    /// of both objects.
    #[must_use]
    pub fn merge(self, other: Self) -> Self {
        let alignment = match (self.alignment, other.alignment) {
            (None, None) => None,
            (None, Some(align)) | (Some(align), None) => Some(align),
            (Some(align1), Some(align2)) => Some(align1.max(align2)),
        };

        let minimum_write_size = match (self.minimum_write_size, other.minimum_write_size) {
            (None, None) => None,
            (None, Some(size)) | (Some(size), None) => Some(size),
            (Some(size1), Some(size2)) => Some(size1.max(size2)),
        };

        Self {
            alignment,
            minimum_write_size,
        }
    }
}

/// A contiguous memory region suitable for use with `io_uring` operations.
///
/// When the executor is configured with a non-zero `io_memory` value, `IoMemory` allocates
/// from the pre-registered memory pool, enabling kernel-side buffer reuse without per-operation
/// mapping overhead. When no registered pool is available (e.g., outside an executor or when
/// the pool is exhausted), allocation transparently falls back to the system heap.
///
/// `IoMemory` implements [`rivio_uring::memory::StableRawSlice`] and
/// [`rivio_uring::memory::SplittableRawSlice`], so it can be used directly with `io_uring`
/// operations via the `rivio-uring` abstraction layer.
///
/// Callers should typically use [`IoBuffer`] rather than `IoMemory` directly. `IoBuffer`
/// wraps an `IoMemory` in a [`rivio_uring::memory::cursor::Cursor`] and implements the
/// [`bytes::Buf`] and [`bytes::BufMut`] traits, making it easier to work with in I/O pipelines.
#[derive(Debug)]
pub struct IoMemory {
    kind: IoMemoryKind,
    // The I/O memory has been allocated to satisfy those requirements
    requirements: IoRequirements,
}

impl fmt::Pointer for IoMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            IoMemoryKind::Registered(chunk) => fmt::Pointer::fmt(chunk, f),
            IoMemoryKind::Fallback(aligned) => fmt::Pointer::fmt(aligned, f),
        }
    }
}

#[derive(Debug)]
enum IoMemoryKind {
    Registered(AllocatedChunk<RegisteredSlice<Aligned>>),
    Fallback(Aligned),
}

impl IoMemory {
    /// Allocates I/O memory, optionally from a pre-registered allocator.
    ///
    /// Falls back to a heap allocation when no allocator is provided or when
    /// the pool cannot satisfy the request.
    #[allow(clippy::inline_always)] // profiled hot path: per-request allocation
    #[inline(always)]
    pub(crate) fn alloc_with(
        allocator: Option<&Allocator<RegisteredSlice<Aligned>>>,
        len: usize,
        requirements: IoRequirements,
    ) -> Self {
        if requirements.minimum_write_size.is_some() || len == 0 {
            return Self::alloc_with_slow(allocator, len, requirements);
        }

        let alignment = requirements.alignment.map_or(1, PowerOfTwo::get);
        let layout = Layout::from_size_align(len, alignment).expect("invalid layout");

        if let Some(buffer_slice) = allocator.and_then(|alloc| alloc.alloc(layout)) {
            tracing::trace!(buf = ?buffer_slice.get_pinned_slice().as_ptr(), ?layout, "Allocated I/O memory");
            IoMemory {
                kind: IoMemoryKind::Registered(buffer_slice),
                requirements,
            }
        } else {
            Self::alloc_with_slow(allocator, len, requirements)
        }
    }

    #[inline(never)]
    fn alloc_with_slow(
        allocator: Option<&Allocator<RegisteredSlice<Aligned>>>,
        mut len: usize,
        requirements: IoRequirements,
    ) -> Self {
        if let Some(minimum_write_size) = requirements.minimum_write_size {
            len = len
                .checked_next_multiple_of(minimum_write_size.get())
                .expect("overflow when applying minimum write size");
        }

        if len == 0 {
            let align = requirements.alignment.unwrap_or(PowerOfTwo::ONE);
            return IoMemory {
                kind: IoMemoryKind::Fallback(Aligned::empty(align)),
                requirements,
            };
        }

        let alignment = requirements.alignment.map_or(1, PowerOfTwo::get);
        let layout = Layout::from_size_align(len, alignment).expect("invalid layout");

        let kind = if let Some(buffer_slice) = allocator.and_then(|alloc| alloc.alloc(layout)) {
            tracing::trace!(buf = ?buffer_slice.get_pinned_slice().as_ptr(), ?layout, "Allocated I/O memory");
            IoMemoryKind::Registered(buffer_slice)
        } else {
            let aligned = Aligned::new(layout);
            tracing::trace!(buf = ?aligned.get_pinned_slice().as_ptr(), ?layout, "Allocated from system heap");
            IoMemoryKind::Fallback(aligned)
        };
        IoMemory { kind, requirements }
    }

    #[inline]
    fn is_io_memory(&self) -> bool {
        matches!(self.kind, IoMemoryKind::Registered(_))
    }
}

// SAFETY: All variants implement `StableRawSlice` and we simply forward.
unsafe impl StableRawSlice for IoMemory {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        match &self.kind {
            IoMemoryKind::Registered(allocated) => allocated.get_pinned_slice(),
            IoMemoryKind::Fallback(aligned) => aligned.get_pinned_slice(),
        }
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        match &mut self.kind {
            IoMemoryKind::Registered(allocated) => allocated.get_pinned_slice_mut(),
            IoMemoryKind::Fallback(aligned) => aligned.get_pinned_slice_mut(),
        }
    }
}

impl SplittableRawSlice for IoMemory {
    type Chunk = IoMemoryChunk;

    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        // SAFETY: Safety requirements are propagated to the caller
        unsafe {
            match &mut self.kind {
                IoMemoryKind::Registered(allocated) => {
                    IoMemoryChunk::Registered(allocated.chunk(slice))
                }
                IoMemoryKind::Fallback(aligned) => IoMemoryChunk::Fallback(aligned.chunk(slice)),
            }
        }
    }

    fn empty_chunk(&self) -> Self::Chunk {
        match &self.kind {
            IoMemoryKind::Registered(chunk) => IoMemoryChunk::Registered(chunk.empty_chunk()),
            IoMemoryKind::Fallback(aligned) => IoMemoryChunk::Fallback(aligned.empty_chunk()),
        }
    }
}

impl ProvidedBufferSource for IoMemory {
    type Buffer = IoBuffer;
    type Metadata = Box<[Cell<u32>]>;

    fn create_metadata(num_chunks: usize) -> Self::Metadata {
        vec![Cell::new(0); num_chunks].into_boxed_slice()
    }

    fn chunk_into_buffer(&mut self, chunk: ProvidedChunk<Self>) -> Self::Buffer {
        let allocated_len = u32::try_from(chunk.get_ref().get_pinned_slice().len())
            .expect("chunk exceeds u32::MAX");
        let ptr = if allocated_len > 0 {
            // SAFETY: non-zero len guarantees valid pointer
            unsafe {
                NonNull::new_unchecked(
                    chunk
                        .get_ref()
                        .get_pinned_slice()
                        .as_ptr()
                        .cast::<u8>()
                        .cast_mut(),
                )
            }
        } else {
            NonNull::dangling()
        };
        let group = chunk.group();
        let raw_owner = group.raw_owner();
        let is_registered = self.is_io_memory();
        // Prevent ProvidedChunk from running its drop — IoBuffer::Drop handles return_chunk_by_ptr
        std::mem::forget(chunk);
        // SAFETY: raw_owner is a valid aligned Rc::into_raw pointer from the group.
        let owner = unsafe { OwnerPtr::provided(raw_owner, is_registered) };
        IoBuffer {
            ptr,
            owner,
            allocated_len,
            pos: 0,
            initialized: 0,
            capacity_or_zero: 0,
        }
    }
}

impl Registered for IoMemory {
    fn index(&self) -> Option<i32> {
        match &self.kind {
            IoMemoryKind::Registered(chunk) => chunk.index(),
            IoMemoryKind::Fallback(_) => None,
        }
    }
}

/// A sub-region of an [`IoMemory`] allocation obtained via [`SplittableRawSlice::chunk`].
///
/// Like `IoMemory`, a chunk is either backed by pre-registered memory (`Registered` variant)
/// or by a plain heap allocation (`Fallback` variant). The variant matches the source
/// `IoMemory` it was derived from.
///
/// Chunks are primarily used internally by the `io_uring` operation layer and by the provided
/// buffer group machinery. Callers generally interact with [`IoBuffer`] instead.
#[derive(Debug)]
pub enum IoMemoryChunk {
    Registered(RegisteredChunk<BorrowedRawSlice>),
    Fallback(BorrowedRawSlice),
}

impl fmt::Pointer for IoMemoryChunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IoMemoryChunk::Registered(chunk) => fmt::Pointer::fmt(chunk, f),
            IoMemoryChunk::Fallback(aligned) => fmt::Pointer::fmt(aligned, f),
        }
    }
}

impl IoMemoryChunk {
    /// Checks if this memory chunk is backed by I/O memory.
    #[inline]
    pub fn is_io_memory(&self) -> bool {
        matches!(self, Self::Registered(_))
    }
}

// SAFETY: All variants implement `StableRawSlice` and we simply forward.
unsafe impl StableRawSlice for IoMemoryChunk {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        match self {
            IoMemoryChunk::Registered(chunk) => chunk.get_pinned_slice(),
            IoMemoryChunk::Fallback(aligned) => aligned.get_pinned_slice(),
        }
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        match self {
            IoMemoryChunk::Registered(chunk) => chunk.get_pinned_slice_mut(),
            IoMemoryChunk::Fallback(aligned) => aligned.get_pinned_slice_mut(),
        }
    }
}

impl SplittableRawSlice for IoMemoryChunk {
    type Chunk = IoMemoryChunk;

    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        // SAFETY: Safety requirements are propagated to the caller
        unsafe {
            match self {
                IoMemoryChunk::Registered(allocated) => {
                    IoMemoryChunk::Registered(allocated.chunk(slice))
                }
                IoMemoryChunk::Fallback(aligned) => IoMemoryChunk::Fallback(aligned.chunk(slice)),
            }
        }
    }

    fn empty_chunk(&self) -> Self::Chunk {
        match self {
            IoMemoryChunk::Registered(chunk) => IoMemoryChunk::Registered(chunk.empty_chunk()),
            IoMemoryChunk::Fallback(aligned) => IoMemoryChunk::Fallback(aligned.empty_chunk()),
        }
    }
}

impl Registered for IoMemoryChunk {
    fn index(&self) -> Option<i32> {
        match self {
            IoMemoryChunk::Registered(chunk) => chunk.index(),
            IoMemoryChunk::Fallback(_) => None,
        }
    }
}

/// A buffer suited for use with `io_uring` read, write, send, and recv operations.
///
/// `IoBuffer` is a compact (32-byte) handle that wraps a stable memory region with
/// position-tracking cursor semantics. It exposes the standard [`bytes::Buf`] and
/// [`bytes::BufMut`] traits and implements [`IntoReadKind`], [`IntoWriteKind`],
/// [`IntoRecvKind`], and [`IntoSendKind`], so it can be passed directly to file and
/// socket I/O methods such as [`crate::io::AsyncRead::read`] and
/// [`crate::net::socket::SocketMethods::send`].
///
/// # Buffer size limit
///
/// All position and size fields use `u32`, limiting the maximum buffer to 4 GiB.
/// This is not a practical restriction: `io_uring` operations are bounded by `i32::MAX`
/// (2 GiB) per SQE, and network I/O typically uses much smaller buffers.
///
/// # Creating buffers
///
/// - [`IoBuffer::copy_from_slice`] — allocates a new buffer and copies data into it.
/// - [`crate::alloc_io_buffer`] — allocates a buffer of a given size, trying
///   registered memory first.
///
/// # Reusing buffers
///
/// Call [`IoBuffer::reset`] to return a buffer to its empty state without deallocating the
/// underlying memory, allowing the same allocation to be reused across multiple I/O operations.
///
/// # Cloning
///
/// A cloned `IoBuffer` does *not* have the same allocation size and semantics as the
/// original — it allocates a fresh buffer sized to the currently readable content and
/// copies that content into it. The clone is always a heap or registered allocation from
/// the current executor's I/O memory pool.
///
/// # Safety invariants
///
/// 1. `ptr` is valid for `allocated_len` bytes; memory never moves for the buffer's lifetime.
///    When `allocated_len == 0`, `ptr` is `NonNull::dangling()` and never dereferenced
///    — except for **Static** buffers where `ptr` points to valid `&'static` memory
///    (readable for `initialized` bytes) even though `allocated_len == 0`.
/// 2. `pos <= initialized <= effective_capacity() <= allocated_len` (all `u32`).
///    **Static** buffers relax this: `allocated_len == 0` but `initialized` holds the
///    slice length. This is safe because Static buffers are read-only (zero capacity)
///    and `allocated_len == 0` causes `IoBufferView` to skip refcount operations.
/// 3. Ownership lifecycle (exactly-once Rc reconstruction):
///    - **Heap**: `owner` is an odd sentinel encoding alignment metadata. No Rc involved.
///      Deallocation uses `std::alloc::dealloc` with the encoded layout in `Drop`.
///    - **Pool**: `owner` holds one strong Rc reference (from `Rc::into_raw` in
///      `from_io_memory`). `Drop` calls `into_allocator_rc()` **exactly once** to
///      reconstruct and release it. Calling twice is UB (double-free).
///    - **Provided**: `owner` holds one strong Rc reference (from `Group::raw_owner`
///      in `chunk_into_buffer`). `Drop` calls `into_group()` **exactly once** to
///      reconstruct and release it. Calling twice is UB (double-free).
///    - **Static**: `owner` is `OwnerPtr::STATIC` (sentinel `usize::MAX`). No Rc, no
///      deallocation. `Drop` is a no-op.
#[repr(C)]
pub struct IoBuffer {
    /// Raw data pointer. Stable for the buffer's lifetime. Never null.
    pub(super) ptr: NonNull<u8>,

    /// Tagged ownership pointer encoding variant (Heap/Registered/Provided),
    /// alignment (for Heap), and the Rc raw pointer (for Registered/Provided).
    /// See [`OwnerPtr`] for the encoding scheme.
    pub(super) owner: OwnerPtr,

    /// Total allocation size in bytes (max 4 GiB).
    pub(super) allocated_len: u32,

    /// Read cursor — bytes consumed from the front.
    pub(super) pos: u32,

    /// Initialized watermark — bytes written from buffer start.
    pub(super) initialized: u32,

    /// Usable capacity. 0 = use `allocated_len` (common case, avoids a branch via cmov).
    /// Non-zero = explicit capacity set via [`set_capacity`](IoBuffer::set_capacity).
    pub(super) capacity_or_zero: u32,
}

const _: () = assert!(std::mem::size_of::<IoBuffer>() == 32);
const _: () = assert!(std::mem::size_of::<Option<IoBuffer>>() == 32);
const _: () = assert!(std::mem::align_of::<IoBuffer>() == 8);

impl IoBuffer {
    /// Returns the effective capacity (respecting explicit capacity reduction).
    #[allow(clippy::inline_always)] // profiled hot path: called from every Buf/BufMut method
    #[inline(always)]
    fn effective_capacity(&self) -> u32 {
        if self.capacity_or_zero == 0 {
            self.allocated_len
        } else {
            self.capacity_or_zero
        }
    }

    /// Allocates a buffer from the currently entered executor without cloning
    /// any reference-counted handles.
    ///
    /// Falls back to a heap allocation when no executor is entered or no
    /// registered I/O memory pool is configured.
    #[allow(clippy::inline_always)] // profiled hot path: allocation entry point on every request
    #[inline(always)]
    pub(crate) fn alloc_from_current(len: usize, requirements: Option<IoRequirements>) -> Self {
        let requirements = requirements.unwrap_or_default();
        let memory = crate::executor::context::with_current(|executor| {
            IoMemory::alloc_with(executor.io_memory_allocator(), len, requirements)
        })
        .unwrap_or_else(|| Self::alloc_from_current_slow(len, requirements));
        Self::from_io_memory(memory)
    }

    #[inline(never)]
    fn alloc_from_current_slow(len: usize, requirements: IoRequirements) -> IoMemory {
        IoMemory::alloc_with(None, len, requirements)
    }

    /// Converts an `IoMemory` into an `IoBuffer`.
    #[inline]
    fn from_io_memory(memory: IoMemory) -> Self {
        let requirements = memory.requirements;
        #[allow(clippy::cast_possible_truncation)] // max value is 12 (4096 alignment)
        let align_log2 = requirements
            .alignment
            .map_or(0u8, |p| p.get().trailing_zeros() as u8);
        #[allow(clippy::cast_possible_truncation)]
        let min_write_log2 = requirements
            .minimum_write_size
            .map_or(0u8, |p| p.get().trailing_zeros() as u8);

        match memory.kind {
            IoMemoryKind::Registered(chunk) => {
                let allocated_len = u32::try_from(chunk.get_pinned_slice().len())
                    .expect("allocation exceeds u32::MAX");
                let ptr = if allocated_len > 0 {
                    // SAFETY: non-zero len guarantees a valid pointer
                    unsafe {
                        NonNull::new_unchecked(
                            chunk.get_pinned_slice().as_ptr().cast::<u8>().cast_mut(),
                        )
                    }
                } else {
                    NonNull::dangling()
                };
                let raw_owner = chunk.allocator.raw_owner();
                // Prevent AllocatedChunk from running its drop (we handle dealloc manually now)
                std::mem::forget(chunk);
                // SAFETY: raw_owner is a valid aligned Rc::into_raw pointer from the allocator.
                let owner = unsafe { OwnerPtr::pool(raw_owner) };
                Self {
                    ptr,
                    owner,
                    allocated_len,
                    pos: 0,
                    initialized: 0,
                    capacity_or_zero: 0,
                }
            }
            IoMemoryKind::Fallback(aligned) => {
                let allocated_len = u32::try_from(aligned.get_pinned_slice().len())
                    .expect("allocation exceeds u32::MAX");
                let ptr = if allocated_len > 0 {
                    // SAFETY: non-zero len guarantees a valid pointer
                    unsafe {
                        NonNull::new_unchecked(
                            aligned.get_pinned_slice().as_ptr().cast::<u8>().cast_mut(),
                        )
                    }
                } else {
                    NonNull::dangling()
                };
                // Prevent Aligned from running its drop (we handle dealloc manually)
                std::mem::forget(aligned);
                let owner = OwnerPtr::heap(align_log2, min_write_log2);
                let buf = Self {
                    ptr,
                    owner,
                    allocated_len,
                    pos: 0,
                    initialized: 0,
                    capacity_or_zero: 0,
                };
                tracing::trace!(
                    ptr = ?buf.ptr, owner = ?buf.owner,
                    allocated_len = buf.allocated_len,
                    "Created heap I/O buffer"
                );
                buf
            }
        }
    }

    pub(super) fn requirements(&self) -> IoRequirements {
        match self.owner.source() {
            MemorySource::Heap => {
                let align_log2 = self.owner.heap_align_log2();
                let min_write_log2 = self.owner.heap_min_write_log2();
                IoRequirements {
                    alignment: if align_log2 == 0 {
                        None
                    } else {
                        // SAFETY: 1 << log2 is always a power of two.
                        Some(unsafe { PowerOfTwo::new_unchecked(1 << align_log2) })
                    },
                    minimum_write_size: if min_write_log2 == 0 {
                        None
                    } else {
                        // SAFETY: 1 << log2 is always a power of two.
                        Some(unsafe { PowerOfTwo::new_unchecked(1 << min_write_log2) })
                    },
                }
            }
            MemorySource::Pool => {
                // SAFETY: owner variant is Registered, pointer is valid.
                let inner = unsafe { self.owner.as_allocator_inner() };
                inner.io_requirements
            }
            MemorySource::Provided => {
                // For Provided, we don't store requirements inline. The typical case
                // is that provided buffers have the same requirements as the IoMemory backing.
                // Since provided buffers are used for receive operations (not DIO writes),
                // requirements are rarely needed. Return default.
                IoRequirements::default()
            }
            MemorySource::Static => IoRequirements::default(),
        }
    }

    fn apply_minimum_write_size(&mut self) {
        if let Some(minimum_write_size) = self.requirements().minimum_write_size {
            let current_size = self.remaining();
            let aligned_size = current_size.next_multiple_of(minimum_write_size.get());
            if let Some(padding) = aligned_size.checked_sub(current_size) {
                self.put_bytes(0, padding);
            }
        }
    }

    /// Asserts (in debug builds only) that the buffer's data pointer satisfies
    /// the alignment requirement stored in the buffer's [`IoRequirements`].
    ///
    /// This is a no-op in release builds and when no alignment is set.
    fn debug_assert_aligned(&self) {
        if cfg!(debug_assertions)
            && let Some(alignment) = self.requirements().alignment
        {
            let ptr = self.ptr.as_ptr() as usize;
            debug_assert_eq!(
                ptr % alignment.get(),
                0,
                "IoBuffer data pointer {ptr:#x} is not aligned to {} bytes \
                 (required by IoRequirements). Use DioFile::alloc_dio_buffer() \
                 or alloc_io_buffer_with_requirements() for direct I/O buffers.",
                alignment.get(),
            );
        }
    }

    /// Returns an empty buffer without allocating any memory.
    ///
    /// Equivalent to [`alloc_io_buffer(0)`](crate::alloc_io_buffer) but available as a
    /// `const` function.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            ptr: NonNull::dangling(),
            owner: OwnerPtr::HEAP_DEFAULT,
            allocated_len: 0,
            pos: 0,
            initialized: 0,
            capacity_or_zero: 0,
        }
    }

    /// Creates a new I/O buffer by copying from the given slice.
    ///
    /// If possible, the memory is allocated from the executor's pre-registered I/O memory.
    pub fn copy_from_slice(slice: &[u8]) -> Self {
        let mut buffer = Self::alloc_from_current(slice.len(), None);
        buffer.put(slice);
        buffer
    }

    /// Creates a new I/O buffer by copying from the given slice, respecting the
    /// given I/O requirements.
    ///
    /// This is useful when the resulting buffer must satisfy alignment or minimum
    /// write size constraints, e.g. because it will be written to disk using direct I/O.
    pub fn copy_from_slice_with_requirements(slice: &[u8], requirements: IoRequirements) -> Self {
        let mut buffer = Self::alloc_from_current(slice.len(), Some(requirements));
        buffer.put(slice);
        buffer
    }

    /// Wraps a static byte slice without any allocation.
    ///
    /// The resulting buffer is read-only (zero writable capacity). When frozen
    /// into an [`IoBufferView`], Clone and Drop become no-ops since the backing
    /// memory has static lifetime and requires no reference counting.
    ///
    /// # Panics
    ///
    /// Panics if `data.len()` exceeds `u32::MAX`.
    #[must_use]
    #[inline]
    pub fn from_static(data: &'static [u8]) -> Self {
        let len = u32::try_from(data.len()).expect("static slice exceeds u32::MAX");
        Self {
            ptr: NonNull::new(data.as_ptr().cast_mut()).unwrap_or(NonNull::dangling()),
            owner: OwnerPtr::STATIC,
            allocated_len: 0,
            pos: 0,
            initialized: len,
            capacity_or_zero: 0,
        }
    }

    /// Wraps a static string slice without any allocation.
    ///
    /// Equivalent to [`IoBuffer::from_static(data.as_bytes())`](Self::from_static). The
    /// resulting buffer is read-only (zero writable capacity). When frozen into an
    /// [`IoBufferView`], Clone and Drop become no-ops.
    ///
    /// # Panics
    ///
    /// Panics if `data.len()` exceeds `u32::MAX`.
    #[must_use]
    #[inline]
    pub fn from_static_str(data: &'static str) -> Self {
        Self::from_static(data.as_bytes())
    }

    /// Returns true if this I/O buffer is allocated from pre-registered I/O memory.
    #[allow(clippy::inline_always)] // profiled hot path: queried per buffer operation
    #[inline(always)]
    pub fn is_io_memory(&self) -> bool {
        self.owner.is_registered()
    }

    /// Resets this buffer, reclaiming full capacity.
    ///
    /// Clears all read/write positions and restores the capacity to the full
    /// allocation size, undoing any prior [`set_capacity`](Self::set_capacity) call.
    #[inline]
    pub fn reset(&mut self) {
        self.pos = 0;
        self.initialized = 0;
        // Clear capacity bits (0 = use allocated_len) while preserving flags and align
        self.capacity_or_zero = 0;
    }

    /// Returns the total length of the underlying memory allocation.
    ///
    /// This is the maximum value that can be passed to [`set_capacity`](IoBuffer::set_capacity).
    #[allow(clippy::inline_always)] // profiled hot path: forwarding accessor
    #[inline(always)]
    pub fn allocated_len(&self) -> usize {
        self.allocated_len as usize
    }

    /// Returns the current usable capacity of this buffer.
    ///
    /// The capacity limits how many bytes can be written. It is always
    /// `<= allocated_len()`.
    #[allow(clippy::inline_always)] // profiled hot path: field accessor
    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.effective_capacity() as usize
    }

    /// Sets the usable capacity of this buffer.
    ///
    /// This restricts the writable region without reallocating. Useful for
    /// receiving an exact number of bytes into a pre-existing buffer (e.g. after
    /// peeking at a socket to determine header length).
    ///
    /// # Panics
    ///
    /// Panics if `capacity` exceeds [`allocated_len`](IoBuffer::allocated_len).
    pub fn set_capacity(&mut self, capacity: usize) {
        let cap32 = u32::try_from(capacity).expect("capacity exceeds u32::MAX");
        assert!(
            cap32 <= self.allocated_len,
            "capacity {capacity} exceeds allocated length {}",
            self.allocated_len
        );

        if self.pos >= cap32 {
            self.pos = cap32;
            self.initialized = cap32;
        } else if self.initialized > cap32 {
            self.initialized = cap32;
        }

        // Store capacity (0 encodes "use allocated_len", so if cap == allocated_len, store 0)
        self.capacity_or_zero = if cap32 == self.allocated_len {
            0
        } else {
            cap32
        };
    }

    /// Sets the usable capacity relative to the current read position.
    ///
    /// Equivalent to `set_capacity(pos + capacity)` — restricts the buffer so
    /// that at most `capacity` bytes are readable/writable from the current
    /// position onwards.
    ///
    /// This is the position-aware counterpart to [`set_capacity`](Self::set_capacity)
    /// which operates on absolute offsets from the buffer start.
    ///
    /// # Panics
    ///
    /// Panics if `pos + capacity` exceeds [`allocated_len`](IoBuffer::allocated_len).
    pub fn set_relative_capacity(&mut self, capacity: usize) {
        let absolute = self.pos as usize + capacity;
        self.set_capacity(absolute);
    }

    /// Returns a growable [`IoBufferWriter`] that borrows this buffer mutably.
    ///
    /// The writer implements [`BufMut`] with automatic reallocation — writes
    /// that exceed the current capacity cause the buffer to grow (at least
    /// doubling). This is the intended way to append data to an `IoBuffer` when
    /// the final size is not known upfront.
    #[inline]
    #[must_use]
    pub fn buf_writer(&mut self) -> IoBufferWriter<'_> {
        IoBufferWriter(self)
    }

    /// Returns the uninitialized spare capacity of this buffer as a slice of
    /// [`MaybeUninit<u8>`](std::mem::MaybeUninit).
    ///
    /// The returned slice covers the region between `initialized` and the effective
    /// capacity — i.e. bytes that can be written but have not been initialized yet.
    /// This is symmetric to [`Vec::spare_capacity_mut`].
    ///
    /// After writing into the returned slice, call
    /// [`advance_mut`](bytes::BufMut::advance_mut) (via the [`BufMut`] trait) to mark
    /// the written bytes as initialized.
    ///
    /// Static buffers always return an empty slice.
    #[inline]
    pub fn spare_capacity_mut(&mut self) -> &mut [std::mem::MaybeUninit<u8>] {
        let start = self.initialized as usize;
        let end = self.effective_capacity() as usize;
        if start >= end {
            return &mut [];
        }
        // SAFETY: ptr + start..end is within the allocation, we have exclusive access,
        // and MaybeUninit<u8> is valid for any bit pattern.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.ptr
                    .as_ptr()
                    .add(start)
                    .cast::<std::mem::MaybeUninit<u8>>(),
                end - start,
            )
        }
    }

    /// Converts this buffer into a `Vec<u8>` containing the readable bytes.
    ///
    /// **Zero-copy** when the buffer is backed by a default-alignment heap allocation
    /// (the common case for buffers created via [`From<Vec<u8>>`](Self) or
    /// [`copy_from_slice`](Self::copy_from_slice) outside an executor). The Vec
    /// reclaims the original allocation with its full spare capacity.
    ///
    /// For all other memory sources (registered I/O memory, provided buffers, static
    /// slices, or DIO-aligned heap buffers), the readable bytes are copied into a
    /// freshly allocated Vec.
    #[must_use]
    pub fn into_vec(self) -> Vec<u8> {
        let source = self.owner.source();
        let can_transfer = source == MemorySource::Heap
            && self.owner.heap_align_log2() == 0
            && self.allocated_len > 0;

        if can_transfer {
            let ptr = self.ptr.as_ptr();
            let len = (self.initialized - self.pos) as usize;
            let capacity = self.allocated_len as usize;

            if self.pos > 0 {
                // Shift readable data to the allocation start so the Vec pointer is valid.
                // SAFETY: src and dst are within the same allocation, exclusive access held.
                unsafe { std::ptr::copy(ptr.add(self.pos as usize), ptr, len) };
            }

            // Prevent IoBuffer::drop from deallocating — Vec now owns the memory.
            std::mem::forget(self);

            // SAFETY: ptr was allocated via GlobalAlloc with Layout { size: capacity, align: 1 }.
            // len <= capacity. All bytes in 0..len are initialized (they are the readable region).
            unsafe { Vec::from_raw_parts(ptr, len, capacity) }
        } else {
            self.as_ref().to_vec()
        }
    }

    /// Converts this mutable buffer into an immutable, shareable [`IoBufferView`].
    ///
    /// This is analogous to `BytesMut::freeze()`. The underlying memory is not moved or
    /// reallocated (except in the rare case of a completely full heap/pool buffer, where a
    /// reallocation with 4 extra bytes is needed for the in-band refcount).
    ///
    /// The returned view covers the currently readable region (`pos..initialized`).
    /// If the buffer has no readable data, returns [`IoBufferView::empty()`] without
    /// allocating.
    #[must_use]
    #[allow(clippy::inline_always)] // profiled hot path: called on every BufAccumulator::push
    #[inline(always)]
    pub fn freeze(self) -> IoBufferView {
        if !self.has_remaining() {
            return IoBufferView::empty();
        }
        match self.owner.source() {
            MemorySource::Heap | MemorySource::Pool => {
                if self.allocated_len.saturating_sub(self.initialized) < 4 {
                    return self.freeze_with_realloc();
                }
                // Write initial refcount = 1 at the reserved trailing 4 bytes.
                // SAFETY: We verified allocated_len - initialized >= 4, so this write
                // is within bounds and does not overlap initialized data.
                unsafe {
                    self.ptr
                        .as_ptr()
                        .add(self.allocated_len as usize - 4)
                        .cast::<u32>()
                        .write_unaligned(1);
                }
            }
            MemorySource::Provided => {
                // SAFETY: owner is Provided and Rc is alive (we own the IoBuffer).
                let cell = unsafe { self.owner.provided_refcount_cell(self.ptr) };
                cell.set(1);
            }
            MemorySource::Static => {
                // No refcount needed — static memory lives forever.
            }
        }
        IoBufferView(ManuallyDrop::new(self))
    }

    /// Fallback path for `freeze()` when the buffer has no trailing space for a refcount.
    /// Reallocates as a heap buffer with 4 extra bytes, copies data, then freezes.
    #[inline(never)]
    #[cold]
    fn freeze_with_realloc(self) -> IoBufferView {
        let remaining = self.remaining();
        let mut new_buf = Self::alloc_from_current(remaining + 4, None);
        new_buf.put_slice(self.as_ref());
        drop(self);
        new_buf.freeze()
    }
}

impl Default for IoBuffer {
    fn default() -> Self {
        Self::empty()
    }
}

impl Clone for IoBuffer {
    fn clone(&self) -> Self {
        Self::copy_from_slice(self.chunk())
    }
}

impl fmt::Debug for IoBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoBuffer")
            .field("ptr", &self.ptr)
            .field("allocated_len", &self.allocated_len)
            .field("pos", &self.pos)
            .field("initialized", &self.initialized)
            .field("capacity", &self.effective_capacity())
            .field("source", &self.owner.source())
            .finish_non_exhaustive()
    }
}

impl fmt::Pointer for IoBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.ptr, f)
    }
}

impl Drop for IoBuffer {
    fn drop(&mut self) {
        match self.owner.source() {
            MemorySource::Heap => {
                if self.allocated_len > 0 {
                    let align = 1usize << self.owner.heap_align_log2();
                    // SAFETY: ptr was allocated with this layout; allocated_len > 0 guarantees
                    // the layout is valid. align is always a power of two.
                    unsafe {
                        std::alloc::dealloc(
                            self.ptr.as_ptr(),
                            std::alloc::Layout::from_size_align_unchecked(
                                self.allocated_len as usize,
                                align,
                            ),
                        );
                    }
                }
            }
            MemorySource::Pool => {
                // SAFETY: Invariant 3 (Pool): owner holds exactly one Rc strong ref
                // obtained via Rc::into_raw in from_io_memory. This is the paired
                // reconstruction — called exactly once. Dealloc first (ptr is still
                // valid because the Rc keeps the allocator alive), then drop Rc.
                unsafe {
                    let inner = self.owner.as_allocator_inner();
                    let align = inner.io_requirements.alignment.map_or(1, PowerOfTwo::get);
                    std::alloc::GlobalAlloc::dealloc(
                        &inner.allocator,
                        self.ptr.as_ptr(),
                        std::alloc::Layout::from_size_align_unchecked(
                            self.allocated_len as usize,
                            align,
                        ),
                    );
                    drop(self.owner.into_allocator_rc());
                }
            }
            MemorySource::Provided => {
                // SAFETY: Invariant 3 (Provided): owner holds exactly one Rc strong
                // ref obtained via Group::raw_owner in chunk_into_buffer. This is the
                // paired reconstruction — called exactly once.
                unsafe {
                    let group = self.owner.into_group();
                    if self.allocated_len > 0 {
                        group.return_chunk_by_ptr(self.ptr);
                    }
                    drop(group);
                }
            }
            MemorySource::Static => {
                // Static memory has 'static lifetime — nothing to free.
            }
        }
    }
}

/// Shortcut to acquire a reference to the currently filled part of this buffer.
impl AsRef<[u8]> for IoBuffer {
    #[allow(clippy::inline_always)] // profiled hot path: buffer data access
    #[inline(always)]
    fn as_ref(&self) -> &[u8] {
        // SAFETY: ptr is valid for allocated_len bytes, pos <= initialized
        unsafe {
            std::slice::from_raw_parts(
                self.ptr.as_ptr().add(self.pos as usize),
                (self.initialized - self.pos) as usize,
            )
        }
    }
}

/// Shortcut to acquire a mutable reference to the currently filled part of this buffer.
///
/// Static buffers (created via [`from_static`](IoBuffer::from_static)) always return an
/// empty slice because their backing memory is read-only.
impl AsMut<[u8]> for IoBuffer {
    #[allow(clippy::inline_always)] // profiled hot path: buffer data access
    #[inline(always)]
    fn as_mut(&mut self) -> &mut [u8] {
        if self.owner.source() == MemorySource::Static {
            return &mut [];
        }
        // SAFETY: ptr is valid for writes (non-Static sources own writable memory),
        // pos <= initialized, exclusive access via &mut self.
        unsafe {
            std::slice::from_raw_parts_mut(
                self.ptr.as_ptr().add(self.pos as usize),
                (self.initialized - self.pos) as usize,
            )
        }
    }
}

impl std::ops::Deref for IoBuffer {
    type Target = [u8];

    #[allow(clippy::inline_always)] // profiled hot path: buffer data access
    #[inline(always)]
    fn deref(&self) -> &[u8] {
        self.as_ref()
    }
}

impl std::ops::DerefMut for IoBuffer {
    #[allow(clippy::inline_always)] // profiled hot path: buffer data access
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut [u8] {
        self.as_mut()
    }
}

impl From<Vec<u8>> for IoBuffer {
    /// Creates an I/O buffer by taking ownership of a [`Vec<u8>`] allocation.
    ///
    /// This is a **zero-copy** operation: no data is copied or reallocated. The Vec's
    /// heap memory is transferred directly to the `IoBuffer`, and [`Drop`] will
    /// deallocate it using the same global allocator layout.
    ///
    /// The resulting buffer has:
    /// - [`remaining()`](bytes::Buf::remaining) equal to `vec.len()` (readable bytes)
    /// - [`remaining_mut()`](bytes::BufMut::remaining_mut) equal to `vec.capacity() - vec.len()`
    ///   (spare capacity available for writes)
    ///
    /// # Panics
    ///
    /// Panics if `vec.capacity()` exceeds `u32::MAX` (4 GiB).
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        let len = vec.len();
        let capacity = vec.capacity();

        if capacity == 0 {
            return Self::empty();
        }

        let allocated_len = u32::try_from(capacity).expect("Vec capacity exceeds u32::MAX");
        #[allow(clippy::cast_possible_truncation)] // bounded by allocated_len check above
        let initialized = len as u32;

        // SAFETY: capacity > 0 guarantees a valid, non-null heap pointer.
        let ptr = unsafe { NonNull::new_unchecked(vec.as_ptr().cast_mut()) };

        // Prevent Vec from deallocating — IoBuffer now owns the memory.
        std::mem::forget(vec);

        Self {
            ptr,
            owner: OwnerPtr::HEAP_DEFAULT,
            allocated_len,
            pos: 0,
            initialized,
            capacity_or_zero: 0,
        }
    }
}

impl From<String> for IoBuffer {
    /// Creates an I/O buffer by taking ownership of a [`String`]'s allocation.
    ///
    /// This is a **zero-copy** operation. Delegates to [`From<Vec<u8>>`](Self) via
    /// [`String::into_bytes()`].
    #[inline]
    fn from(s: String) -> Self {
        Self::from(s.into_bytes())
    }
}

impl From<&'static [u8]> for IoBuffer {
    /// Creates a read-only I/O buffer wrapping a static byte slice.
    ///
    /// **No allocation, no copy.** Equivalent to [`IoBuffer::from_static`].
    #[inline]
    fn from(data: &'static [u8]) -> Self {
        Self::from_static(data)
    }
}

impl From<&'static str> for IoBuffer {
    /// Creates a read-only I/O buffer wrapping a static string slice.
    ///
    /// **No allocation, no copy.** Equivalent to [`IoBuffer::from_static_str`].
    #[inline]
    fn from(data: &'static str) -> Self {
        Self::from_static_str(data)
    }
}

impl Buf for IoBuffer {
    #[allow(clippy::inline_always)] // profiled hot path: Buf trait on critical I/O path
    #[inline(always)]
    fn remaining(&self) -> usize {
        (self.initialized - self.pos) as usize
    }

    #[allow(clippy::inline_always)] // profiled hot path: Buf trait on critical I/O path
    #[inline(always)]
    fn chunk(&self) -> &[u8] {
        self.as_ref()
    }

    #[allow(clippy::inline_always)] // profiled hot path: Buf trait on critical I/O path
    #[inline(always)]
    fn advance(&mut self, cnt: usize) {
        let cnt32 = u32::try_from(cnt).expect("advance count exceeds u32::MAX");
        assert!(
            self.pos + cnt32 <= self.initialized,
            "advance past initialized: pos={}, cnt={cnt}, initialized={}",
            self.pos,
            self.initialized
        );
        self.pos += cnt32;
    }
}

// SAFETY: We cap remaining_mut at isize::MAX. advance_mut only moves initialized forward.
// chunk_mut returns a valid slice within the stable allocation.
unsafe impl BufMut for IoBuffer {
    #[allow(clippy::inline_always)] // profiled hot path: BufMut trait on critical I/O path
    #[inline(always)]
    fn remaining_mut(&self) -> usize {
        // Static buffers have effective_capacity() == 0 < initialized; saturating avoids underflow.
        (self.effective_capacity().saturating_sub(self.initialized)) as usize
    }

    #[allow(clippy::inline_always)] // profiled hot path: BufMut trait on critical I/O path
    #[inline(always)]
    unsafe fn advance_mut(&mut self, cnt: usize) {
        let cnt32 = u32::try_from(cnt).expect("advance_mut count exceeds u32::MAX");
        debug_assert!(
            self.initialized + cnt32 <= self.effective_capacity(),
            "advance_mut past capacity"
        );
        self.initialized += cnt32;
    }

    #[allow(clippy::inline_always)] // profiled hot path: BufMut trait on critical I/O path
    #[inline(always)]
    fn chunk_mut(&mut self) -> &mut UninitSlice {
        let start = self.initialized as usize;
        let end = self.effective_capacity() as usize;
        // SAFETY: ptr + start..end is within the allocation; we have exclusive access
        unsafe { UninitSlice::from_raw_parts_mut(self.ptr.as_ptr().add(start), end - start) }
    }
}

// SAFETY: IoBuffer wraps a stable allocation. chunk() returns a pointer into this stable
// region. advance() only moves the read cursor — previously accessible memory remains
// allocated at the same address.
unsafe impl rivio_uring::memory::StableBuf for IoBuffer {}

// SAFETY: Same backing as above. chunk_mut() returns a pointer into the stable allocation.
// advance_mut() only moves the initialized watermark — no reallocation occurs.
unsafe impl rivio_uring::memory::StableBufMut for IoBuffer {}

impl Registered for IoBuffer {
    #[inline]
    fn index(&self) -> Option<i32> {
        match self.owner.source() {
            MemorySource::Heap | MemorySource::Static => None,
            MemorySource::Pool => {
                // SAFETY: owner variant is Registered, pointer is valid.
                let inner = unsafe { self.owner.as_allocator_inner() };
                inner.slice.borrow_mut().index()
            }
            MemorySource::Provided => {
                if self.owner.is_registered() {
                    // SAFETY: owner variant is Provided, Rc is live.
                    let group = unsafe { self.owner.borrow_group() };
                    let idx = group.registered_index();
                    drop(group);
                    idx
                } else {
                    None
                }
            }
        }
    }
}

// SAFETY: Invariants upheld:
// 1. slice.len() = remaining().next_multiple_of(mws) — always a multiple of mws
// 2. slice[..initialized] = ptr[pos..initialized] = same as Buf::chunk()
// 3. slice stays within the allocation (pos + padded_len <= allocated_len)
// 4. Pointer alignment is guaranteed by the IoRequirements used at allocation time
// 5. StableBuf guarantees the allocation is pinned
unsafe impl super::DioBuffer for IoBuffer {
    fn dio_chunk(&self) -> super::DioChunk<'_> {
        let initialized = self.remaining();
        let mws = self
            .requirements()
            .minimum_write_size
            .map_or(1, PowerOfTwo::get);
        let padded_len = initialized.next_multiple_of(mws);
        debug_assert!(
            self.pos as usize + padded_len <= self.allocated_len as usize,
            "DIO padding extends beyond allocation: pos={}, padded_len={padded_len}, \
             allocated_len={}",
            self.pos,
            self.allocated_len,
        );
        // SAFETY: ptr is valid for allocated_len bytes from the base. pos + padded_len
        // is within bounds (asserted above). MaybeUninit<u8> is valid for any bit
        // pattern, including uninitialized memory.
        let slice = unsafe {
            std::slice::from_raw_parts(
                self.ptr
                    .as_ptr()
                    .add(self.pos as usize)
                    .cast::<std::mem::MaybeUninit<u8>>(),
                padded_len,
            )
        };
        super::DioChunk { slice, initialized }
    }
}

impl IntoWriteKind for IoBuffer {
    type Kind = UsingIoBufferWrite;

    #[inline]
    fn into_write_kind(self) -> UsingIoBufferWrite {
        using_io_buffer_write(self)
    }
}

impl IntoReadKind for IoBuffer {
    type Kind = UsingIoBufferRead;

    #[inline]
    fn into_read_kind(self) -> UsingIoBufferRead {
        using_io_buffer_read(self)
    }
}

impl IntoSendKind for IoBuffer {
    type Kind = UsingIoBufferWrite;

    #[inline]
    fn into_send_kind(self) -> UsingIoBufferWrite {
        using_io_buffer_write(self)
    }
}

impl IntoRecvKind for IoBuffer {
    type Kind = UsingIoBufferRead;

    #[inline]
    fn into_recv_kind(self) -> UsingIoBufferRead {
        using_io_buffer_read(self)
    }
}

/// Wraps an [`IoBuffer`] into a helper that supports read operations.
#[inline]
pub fn using_io_buffer_read(buffer: IoBuffer) -> UsingIoBufferRead {
    UsingIoBufferRead(using_buf_mut_registered(buffer))
}

/// Access helper that instructs write operations to use an [`IoBuffer`].
pub struct UsingIoBufferRead(UsingBufMutRegistered<IoBuffer>);

impl fmt::Debug for UsingIoBufferRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_tuple("UsingIoBufferRead");
        if let Some(buffer) = self.0.get_ref() {
            debug.field(buffer);
        } else {
            debug.field(&"<taken>");
        }
        debug.finish()
    }
}

impl rivio_uring::op::ReadKind for UsingIoBufferRead {
    type Ok = IoBuffer;

    fn remaining_mut(&self) -> usize {
        rivio_uring::op::ReadKind::remaining_mut(&self.0)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(using_buf_mut_registered(buffer))
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.description(f)
    }

    #[inline]
    fn op_code(&self) -> rivio_uring::probe::UringOperation {
        self.0.op_code()
    }

    #[inline]
    fn prepare(
        mut self: Pin<&mut Self>,
        sqe: &mut rivio_uring::Sqe,
        fd: &rivio_uring::fd::Fd<'static>,
        offset: u64,
    ) {
        Pin::new(&mut self.0).prepare(sqe, fd, offset);
    }

    #[inline]
    fn complete(
        mut self: Pin<&mut Self>,
        cqe: &rivio_uring::Cqe,
        fd: &rivio_uring::fd::Fd<'static>,
    ) -> Self::Ok {
        Pin::new(&mut self.0).complete(cqe, fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().0.take()?;
        Some(Box::new(buf))
    }
}

impl ResumableReadKind for UsingIoBufferRead {
    fn resume(buffer: Self::Ok) -> Option<Self> {
        if buffer.has_remaining_mut() {
            Some(using_io_buffer_read(buffer))
        } else {
            None
        }
    }
}

impl rivio_uring::op::RecvKind for UsingIoBufferRead {
    type Ok = IoBuffer;

    fn remaining_mut(&self) -> usize {
        rivio_uring::op::RecvKind::remaining_mut(self.0.as_unregistered())
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(using_buf_mut_registered(buffer))
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.as_unregistered().description(f)
    }

    #[inline]
    fn op_code(&self) -> rivio_uring::probe::UringOperation {
        self.0.as_unregistered().op_code()
    }

    #[inline]
    fn prepare(
        mut self: Pin<&mut Self>,
        sqe: &mut rivio_uring::Sqe,
        fd: &rivio_uring::fd::Fd<'static>,
        flags: rivio_uring::op::RecvFlags,
    ) {
        Pin::new(self.0.as_unregistered_mut()).prepare(sqe, fd, flags);
    }

    #[inline]
    fn complete(
        mut self: Pin<&mut Self>,
        cqe: &rivio_uring::Cqe,
        fd: &rivio_uring::fd::Fd<'static>,
    ) -> Self::Ok {
        Pin::new(self.0.as_unregistered_mut()).complete(cqe, fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().0.take()?;
        Some(Box::new(buf))
    }
}

impl ResumableRecvKind for UsingIoBufferRead {
    fn resume(buffer: Self::Ok) -> Option<Self> {
        if buffer.has_remaining_mut() {
            Some(using_io_buffer_read(buffer))
        } else {
            None
        }
    }
}

/// Wraps an [`IoBuffer`] into a helper that supports write operations.
#[inline]
pub fn using_io_buffer_write(buffer: IoBuffer) -> UsingIoBufferWrite {
    UsingIoBufferWrite(using_buf_registered(buffer))
}

/// Access helper that instructs write operations to use an [`IoBuffer`].
#[derive(Clone)]
pub struct UsingIoBufferWrite(UsingBufRegistered<IoBuffer>);

impl UsingIoBufferWrite {
    /// Returns a reference to the contained buffer, if not yet consumed.
    pub fn buffer(&self) -> Option<&IoBuffer> {
        self.0.get_ref()
    }
}

impl fmt::Debug for UsingIoBufferWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_tuple("UsingIoBufferWrite");
        if let Some(buffer) = self.0.get_ref() {
            debug.field(buffer);
        } else {
            debug.field(&"<taken>");
        }
        debug.finish()
    }
}

impl rivio_uring::op::WriteKind for UsingIoBufferWrite {
    type Ok = (IoBuffer, u64);

    fn remaining(&self) -> usize {
        rivio_uring::op::WriteKind::remaining(&self.0)
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(using_buf_registered(buffer))
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.description(f)
    }

    #[inline]
    fn op_code(&self) -> rivio_uring::probe::UringOperation {
        self.0.op_code()
    }

    #[inline]
    fn prepare(
        mut self: Pin<&mut Self>,
        sqe: &mut rivio_uring::Sqe,
        fd: &rivio_uring::fd::Fd<'static>,
        offset: u64,
    ) {
        let buf = self.0.get_mut().expect("operation already complete");
        buf.apply_minimum_write_size();
        buf.debug_assert_aligned();
        Pin::new(&mut self.0).prepare(sqe, fd, offset);
    }

    #[inline]
    fn complete(
        mut self: Pin<&mut Self>,
        cqe: &rivio_uring::Cqe,
        fd: &rivio_uring::fd::Fd<'static>,
    ) -> Self::Ok {
        Pin::new(&mut self.0).complete(cqe, fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().0.take()?;
        Some(Box::new(buf))
    }
}

impl ResumableWriteKind for UsingIoBufferWrite {
    /// # DIO alignment hazard
    ///
    /// When the underlying [`IoBuffer`] carries an
    /// [`IoRequirements::minimum_write_size`] (typically because the destination
    /// file was opened with `O_DIRECT`), every submission must transfer a
    /// multiple of that alignment. `prepare` pads the buffer to satisfy this on
    /// the *last* round, but if [`rivio_uring::op::Limited`] is used to split
    /// the transfer the caller must ensure that every intermediate chunk size
    /// is also a multiple of `minimum_write_size`. Submitting an unaligned
    /// chunk against an `O_DIRECT` file results in `EINVAL`.
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_written) = ok;
        if buffer.has_remaining() {
            Some(using_io_buffer_write(buffer))
        } else {
            None
        }
    }
}

impl rivio_uring::op::SendKind for UsingIoBufferWrite {
    type Ok = (IoBuffer, u64);

    fn remaining(&self) -> usize {
        rivio_uring::op::SendKind::remaining(self.0.as_unregistered())
    }

    fn recover(mut self: Pin<&mut Self>) -> Self {
        let buffer = self
            .0
            .take()
            .expect("recover called but buffer already taken");
        Self(using_buf_registered(buffer))
    }

    fn description(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.as_unregistered().description(f)
    }

    #[inline]
    fn op_code(&self) -> rivio_uring::probe::UringOperation {
        self.0.as_unregistered().op_code()
    }

    #[inline]
    fn prepare(
        mut self: Pin<&mut Self>,
        sqe: &mut rivio_uring::Sqe,
        fd: &rivio_uring::fd::Fd<'static>,
        flags: rivio_uring::op::SendFlags,
    ) {
        Pin::new(self.0.as_unregistered_mut()).prepare(sqe, fd, flags);
    }

    #[inline]
    fn complete(
        mut self: Pin<&mut Self>,
        cqe: &rivio_uring::Cqe,
        fd: &rivio_uring::fd::Fd<'static>,
    ) -> Self::Ok {
        Pin::new(self.0.as_unregistered_mut()).complete(cqe, fd)
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let buf = self.get_mut().0.take()?;
        Some(Box::new(buf))
    }

    #[inline]
    fn try_copy_buf(&mut self, dst: &mut impl BufMut) -> bool {
        self.0.as_unregistered_mut().try_copy_buf(dst)
    }
}

impl ResumableSendKind for UsingIoBufferWrite {
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_sent) = ok;
        if buffer.has_remaining() {
            Some(using_io_buffer_write(buffer))
        } else {
            None
        }
    }
}

/// Growable wrapper around an [`IoBuffer`] reference that implements [`BufMut`].
///
/// Unlike `IoBuffer` itself (which has a fixed capacity), `IoBufferWriter`
/// automatically reallocates when the referenced buffer runs out of space. The
/// growth strategy mirrors `Vec<u8>`: at least double the current capacity,
/// but always enough to fit the requested write.
///
/// `IoBufferWriter` borrows the buffer mutably — it does not own it. Structs
/// that need growable storage should hold an `IoBuffer` directly and create an
/// `IoBufferWriter` on demand via [`IoBuffer::buf_writer`].
///
/// # Examples
///
/// ```
/// use bytes::{Buf, BufMut};
/// use rivio::memory::io::IoBuffer;
///
/// #[rivio::main]
/// async fn main() {
///     let mut buf = rivio::alloc_io_buffer(4);
///     buf.buf_writer().put_slice(b"hello, world!");
///     assert_eq!(buf.chunk(), b"hello, world!");
/// }
/// ```
pub struct IoBufferWriter<'a>(&'a mut IoBuffer);

impl IoBufferWriter<'_> {
    /// Ensures the buffer can accommodate at least `additional` more bytes.
    ///
    /// If reallocation is needed, the existing contents are preserved by copying
    /// into a new buffer with at least double the current allocation size.
    #[allow(clippy::inline_always)] // profiled hot path: reserve fast-path check per write
    #[inline(always)]
    pub fn reserve(&mut self, additional: usize) {
        if self.0.remaining_mut() < additional {
            self.reserve_slow(additional);
        }
    }

    #[inline(never)]
    fn reserve_slow(&mut self, additional: usize) {
        let needed = self.0.remaining() + additional;
        let new_cap = (self.0.allocated_len() * 2).max(needed);
        let requirements = self.0.requirements();
        let requirements = if requirements == IoRequirements::default() {
            None
        } else {
            Some(requirements)
        };
        let mut new_buf = IoBuffer::alloc_from_current(new_cap, requirements);
        new_buf.put_slice(self.0.as_ref());
        *self.0 = new_buf;
    }
}

impl fmt::Debug for IoBufferWriter<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoBufferWriter")
            .field("len", &self.0.remaining())
            .field("capacity", &self.0.allocated_len())
            .finish()
    }
}

// SAFETY: `remaining_mut` returns a value that never exceeds `isize::MAX`
// (since `IoBuffer::remaining()` is at most `isize::MAX`). `advance_mut` and
// `chunk_mut` delegate to the inner `IoBuffer` after ensuring capacity.
unsafe impl BufMut for IoBufferWriter<'_> {
    #[inline]
    fn remaining_mut(&self) -> usize {
        // Signal nearly unlimited capacity, same as Vec<u8>'s BufMut impl.
        isize::MAX as usize - self.0.remaining()
    }

    #[inline]
    unsafe fn advance_mut(&mut self, cnt: usize) {
        // SAFETY: Caller guarantees bytes have been initialized.
        unsafe { self.0.advance_mut(cnt) }
    }

    #[inline]
    fn chunk_mut(&mut self) -> &mut UninitSlice {
        // Ensure at least 1 byte is available so callers always get a non-empty slice.
        self.reserve(1);
        self.0.chunk_mut()
    }

    fn put_slice(&mut self, src: &[u8]) {
        self.reserve(src.len());
        self.0.put_slice(src);
    }

    fn put<T: Buf>(&mut self, mut src: T)
    where
        Self: Sized,
    {
        while src.has_remaining() {
            let chunk = src.chunk();
            let len = chunk.len();
            self.reserve(len);
            self.0.put_slice(chunk);
            src.advance(len);
        }
    }

    fn put_bytes(&mut self, val: u8, cnt: usize) {
        self.reserve(cnt);
        self.0.put_bytes(val, cnt);
    }
}

impl io::Write for IoBufferWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.put_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl fmt::Write for IoBufferWriter<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.put_slice(s.as_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;
    use std::io::Write;
    use std::pin::Pin;

    use bytes::{Buf, BufMut};
    use rivio_uring::Cqe;
    #[cfg(kernel_5_19)]
    use rivio_uring::Ipv4SocketAddr;
    use rivio_uring::fd::Fd;
    use rivio_uring::memory::provided_buffer::Group;
    use rivio_uring::memory::{SplittableRawSlice, StableRawSlice, registered_slice::Registered};
    use rivio_uring::op::{
        KernelResidual, ProvidedBufferSource, ReadKind, RecvKind, ResumableReadKind,
        ResumableRecvKind, ResumableSendKind, ResumableWriteKind, SendKind, WriteKind,
    };
    #[cfg(kernel_5_19)]
    use rivio_uring::op::{RecvFlags, SendFlags, SocketDomain, SocketType};
    #[cfg(kernel_5_19)]
    use rivio_uring::probe::UringOperation;

    use super::{
        IoBuffer, IoMemory, IoRequirements, UsingIoBufferRead, UsingIoBufferWrite,
        using_io_buffer_read, using_io_buffer_write,
    };
    use crate::{executor::Executor, memory::DioBuffer, utils::PowerOfTwo};
    #[cfg(kernel_5_19)]
    use crate::{
        net::socket::{Socket, SocketMethods as _},
        utils::tests::{cqe_with_result, make_executor},
    };

    struct ReadDesc<'a>(&'a UsingIoBufferRead);
    impl fmt::Display for ReadDesc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            ReadKind::description(self.0, f)
        }
    }

    struct RecvDesc<'a>(&'a UsingIoBufferRead);
    impl fmt::Display for RecvDesc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            RecvKind::description(self.0, f)
        }
    }

    struct WriteDesc<'a>(&'a UsingIoBufferWrite);
    impl fmt::Display for WriteDesc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            WriteKind::description(self.0, f)
        }
    }

    struct SendDesc<'a>(&'a UsingIoBufferWrite);
    impl fmt::Display for SendDesc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            SendKind::description(self.0, f)
        }
    }

    #[test_log::test]
    fn test_io_requirements_merge_both_none() {
        let a = IoRequirements::default();
        let b = IoRequirements::default();
        let merged = a.merge(b);
        assert!(
            merged.alignment.is_none(),
            "merged alignment should be None when both are None"
        );
        assert!(
            merged.minimum_write_size.is_none(),
            "merged minimum_write_size should be None when both are None"
        );
    }

    #[test_log::test]
    fn test_io_requirements_merge_takes_max_alignment() {
        let small = PowerOfTwo::new(4).unwrap();
        let large = PowerOfTwo::new(16).unwrap();
        let a = IoRequirements {
            alignment: Some(small),
            minimum_write_size: None,
        };
        let b = IoRequirements {
            alignment: Some(large),
            minimum_write_size: None,
        };
        let merged = a.merge(b);
        assert_eq!(
            merged.alignment.expect("alignment should be Some").get(),
            16,
            "merged alignment should take the larger value"
        );
    }

    #[test_log::test]
    fn test_io_requirements_merge_one_side_none() {
        let align = PowerOfTwo::new(8).unwrap();
        let a = IoRequirements {
            alignment: Some(align),
            minimum_write_size: None,
        };
        let b = IoRequirements::default();
        let merged = a.merge(b);
        assert_eq!(
            merged.alignment.expect("alignment should be Some").get(),
            8,
            "merged alignment should preserve the non-None side"
        );
    }

    #[test_log::test]
    fn test_io_requirements_merge_takes_max_write_size() {
        let small = PowerOfTwo::new(512).unwrap();
        let large = PowerOfTwo::new(4096).unwrap();
        let a = IoRequirements {
            alignment: None,
            minimum_write_size: Some(small),
        };
        let b = IoRequirements {
            alignment: None,
            minimum_write_size: Some(large),
        };
        let merged = a.merge(b);
        assert_eq!(
            merged
                .minimum_write_size
                .expect("minimum_write_size should be Some")
                .get(),
            4096,
            "merged minimum_write_size should take the larger value"
        );
    }

    #[test_log::test]
    fn test_io_buffer_copy_from_slice() {
        let data = b"hello world";
        let buf = IoBuffer::copy_from_slice(data);
        assert_eq!(
            buf.as_ref(),
            data,
            "buffer content should match input slice"
        );
    }

    #[test_log::test]
    fn test_io_buffer_not_io_memory_without_executor() {
        // Outside an executor, should fall back to heap (not io_memory)
        let buf = IoBuffer::alloc_from_current(64, None);
        assert!(
            !buf.is_io_memory(),
            "fallback allocation should not be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_buffer_reset() {
        let mut buf = IoBuffer::alloc_from_current(64, None);
        buf.put_slice(b"data");
        assert_eq!(
            buf.remaining(),
            4,
            "buffer should have 4 remaining bytes after put_slice"
        );
        buf.reset();
        assert_eq!(
            buf.remaining(),
            0,
            "buffer should have 0 remaining bytes after reset"
        );
    }

    #[test_log::test]
    fn test_io_buffer_buf_trait() {
        let data = b"test";
        let mut buf = IoBuffer::copy_from_slice(data);
        assert_eq!(buf.remaining(), 4, "buffer should have 4 remaining bytes");
        let chunk = buf.chunk();
        assert_eq!(chunk, data, "chunk should equal original data");
        buf.advance(2);
        assert_eq!(
            buf.remaining(),
            2,
            "buffer should have 2 remaining bytes after advance(2)"
        );
    }

    #[test_log::test]
    fn test_io_buffer_bufmut_trait() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        assert!(
            buf.remaining_mut() >= 16,
            "fresh buffer should have at least 16 bytes writable"
        );
        buf.put_slice(b"hello");
        assert_eq!(
            buf.remaining(),
            5,
            "buffer should have 5 remaining bytes after writing 'hello'"
        );
    }

    #[test_log::test]
    fn test_io_buffer_as_mut() {
        let data = b"modify";
        let mut buf = IoBuffer::copy_from_slice(data);
        buf.as_mut()[0] = b'M';
        assert_eq!(
            buf.as_ref()[0],
            b'M',
            "first byte should be 'M' after mutation"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_is_io_memory_false_for_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        assert!(
            !mem.is_io_memory(),
            "fallback IoMemory should not be io_memory"
        );
        let chunk = mem.empty_chunk();
        assert!(
            !chunk.is_io_memory(),
            "empty chunk of fallback allocation should not be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_buffer_with_minimum_write_size_pads() {
        let requirements = IoRequirements {
            alignment: None,
            minimum_write_size: Some(PowerOfTwo::new(512).unwrap()),
        };
        // Allocate 1 byte but with 512-byte minimum write size
        let buf = IoBuffer::alloc_from_current(1, Some(requirements));
        // The buffer should be at least 512 bytes to satisfy minimum write size
        assert!(
            buf.remaining_mut() + buf.remaining() >= 512,
            "buffer should be padded to at least 512 bytes"
        );
    }

    #[test_log::test]
    fn test_io_buffer_registered_index_is_none_for_fallback() {
        let buf = IoBuffer::alloc_from_current(64, None);
        // Fallback allocation has no registered index
        assert!(
            buf.index().is_none(),
            "fallback allocation should have no registered index"
        );
    }

    #[test_log::test]
    fn test_io_requirements_merge_minimum_write_size_one_side_none() {
        let size = PowerOfTwo::new(512).unwrap();
        let a = IoRequirements {
            alignment: None,
            minimum_write_size: Some(size),
        };
        let b = IoRequirements::default();
        let merged = a.merge(b);
        assert_eq!(
            merged
                .minimum_write_size
                .expect("minimum_write_size should be Some")
                .get(),
            512,
            "merged minimum_write_size should keep the non-None side"
        );
        // Also test b.merge(a) to hit the other pattern arm
        let a2 = IoRequirements {
            alignment: None,
            minimum_write_size: Some(size),
        };
        let b2 = IoRequirements::default();
        let merged2 = b2.merge(a2);
        assert_eq!(
            merged2
                .minimum_write_size
                .expect("minimum_write_size should be Some")
                .get(),
            512,
            "merged minimum_write_size should keep the non-None side (reversed)"
        );
    }

    #[test_log::test]
    fn test_io_memory_pointer_fmt_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let formatted = format!("{mem:p}");
        assert!(
            !formatted.is_empty(),
            "pointer format should produce non-empty string"
        );
    }

    #[test_log::test]
    fn test_io_memory_stable_raw_slice_fallback() {
        let mut mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let slice = mem.get_pinned_slice();
        assert_eq!(
            slice.len(),
            64,
            "fallback IoMemory slice length should match requested size"
        );
        let slice_mut = mem.get_pinned_slice_mut();
        assert_eq!(
            slice_mut.len(),
            64,
            "fallback IoMemory mutable slice length should match requested size"
        );
    }

    #[test_log::test]
    fn test_io_memory_splittable_empty_chunk_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let chunk = mem.empty_chunk();
        assert!(
            !chunk.is_io_memory(),
            "empty chunk of fallback IoMemory should not be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_pointer_fmt_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let chunk = mem.empty_chunk();
        let formatted = format!("{chunk:p}");
        assert!(
            !formatted.is_empty(),
            "pointer format for IoMemoryChunk::Fallback should produce non-empty string"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_stable_raw_slice_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let chunk = mem.empty_chunk();
        let slice = chunk.get_pinned_slice();
        assert_eq!(
            slice.len(),
            0,
            "empty fallback IoMemoryChunk slice length should be 0"
        );
        let mem2 = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let mut chunk2 = mem2.empty_chunk();
        let slice_mut = chunk2.get_pinned_slice_mut();
        assert_eq!(
            slice_mut.len(),
            0,
            "empty fallback IoMemoryChunk mutable slice length should be 0"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_index_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let chunk = mem.empty_chunk();
        assert!(
            chunk.index().is_none(),
            "fallback IoMemoryChunk should have no registered index"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_splittable_empty_chunk_fallback() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let chunk = mem.empty_chunk();
        let sub_chunk = chunk.empty_chunk();
        assert!(
            !sub_chunk.is_io_memory(),
            "empty sub-chunk of fallback IoMemoryChunk should not be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_buffer_debug_fmt() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let formatted = format!("{buf:?}");
        assert!(
            formatted.contains("IoBuffer"),
            "debug format should contain 'IoBuffer', got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_apply_minimum_write_size_no_padding_needed() {
        // When data is already aligned, no padding should be added
        let min_write_size = PowerOfTwo::new(4).unwrap();
        let requirements = IoRequirements {
            alignment: None,
            minimum_write_size: Some(min_write_size),
        };
        let mut buf = IoBuffer::alloc_from_current(8, Some(requirements));
        // Write 4 bytes (already a multiple of 4)
        buf.put_slice(b"test");
        let before = buf.remaining();
        buf.apply_minimum_write_size();
        assert_eq!(
            buf.remaining(),
            before,
            "no padding should be added when data is already aligned to minimum_write_size"
        );
    }

    #[test_log::test]
    fn test_apply_minimum_write_size_with_padding() {
        // When data is not aligned, zeros should be padded
        let min_write_size = PowerOfTwo::new(8).unwrap();
        let requirements = IoRequirements {
            alignment: None,
            minimum_write_size: Some(min_write_size),
        };
        // Allocate 16 bytes (2x8) but write only 3
        let mut buf = IoBuffer::alloc_from_current(16, Some(requirements));
        buf.put_slice(b"abc");
        let before_remaining = buf.remaining();
        assert_eq!(
            before_remaining, 3,
            "should have 3 bytes remaining before padding"
        );
        buf.apply_minimum_write_size();
        let after_remaining = buf.remaining();
        assert_eq!(
            after_remaining, 8,
            "buffer should be padded to 8 bytes (next multiple of minimum_write_size)"
        );
    }

    #[test_log::test]
    fn test_apply_minimum_write_size_no_minimum() {
        // When no minimum_write_size, nothing should change
        let mut buf = IoBuffer::alloc_from_current(16, None);
        buf.put_slice(b"hello");
        let before = buf.remaining();
        buf.apply_minimum_write_size();
        assert_eq!(
            buf.remaining(),
            before,
            "no change expected when no minimum_write_size is set"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_read_debug() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let helper = using_io_buffer_read(buf);
        let formatted = format!("{helper:?}");
        assert!(
            formatted.contains("UsingIoBufferRead"),
            "debug format should contain 'UsingIoBufferRead', got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_write_debug() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let helper = using_io_buffer_write(buf);
        let formatted = format!("{helper:?}");
        assert!(
            formatted.contains("UsingIoBufferWrite"),
            "debug format should contain 'UsingIoBufferWrite', got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_io_memory_registered_path_with_io_memory_executor() {
        let executor = crate::executor::Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        assert!(
            mem.is_io_memory(),
            "IoMemory allocated with io_memory executor should use registered memory"
        );
        assert!(
            mem.index().is_some(),
            "registered IoMemory should have a buffer index"
        );
    }

    #[test_log::test]
    fn test_io_buffer_is_io_memory_with_registered_executor() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        executor
            .block_on(async {
                let buf = IoBuffer::alloc_from_current(64, None);
                assert!(
                    buf.is_io_memory(),
                    "IoBuffer allocated from io_memory executor should use registered memory"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_io_memory_stable_raw_slice_registered() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mut mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        assert!(mem.is_io_memory(), "should be registered memory");
        let slice = mem.get_pinned_slice();
        assert_eq!(
            slice.len(),
            64,
            "registered IoMemory slice length should match requested size"
        );
        let slice_mut = mem.get_pinned_slice_mut();
        assert_eq!(
            slice_mut.len(),
            64,
            "registered IoMemory mutable slice length should match requested size"
        );
    }

    #[test_log::test]
    fn test_io_memory_pointer_fmt_registered() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        assert!(mem.is_io_memory(), "should be registered memory");
        let formatted = format!("{mem:p}");
        assert!(
            !formatted.is_empty(),
            "pointer format for registered IoMemory should produce non-empty string"
        );
    }

    #[test_log::test]
    fn test_io_memory_splittable_empty_chunk_registered() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        assert!(mem.is_io_memory(), "should be registered memory");
        let chunk = mem.empty_chunk();
        assert!(
            chunk.is_io_memory(),
            "empty chunk of registered IoMemory should be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_registered_methods() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        assert!(mem.is_io_memory(), "should be registered memory");

        let chunk = mem.empty_chunk();
        assert!(chunk.is_io_memory(), "chunk should be registered io_memory");
        assert!(
            chunk.index().is_some(),
            "registered IoMemoryChunk should have a buffer index"
        );

        // Test pointer format for Registered variant
        let formatted = format!("{chunk:p}");
        assert!(
            !formatted.is_empty(),
            "pointer format for registered IoMemoryChunk should produce non-empty string"
        );

        // Test get_pinned_slice for registered chunk
        let slice = chunk.get_pinned_slice();
        assert_eq!(slice.len(), 0, "empty chunk should have length 0");

        // Test empty_chunk on a chunk
        let sub_chunk = chunk.empty_chunk();
        assert!(
            sub_chunk.is_io_memory(),
            "sub-chunk of registered IoMemoryChunk should be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_registered_get_pinned_slice_mut() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        let mut chunk = mem.empty_chunk();
        let slice_mut = chunk.get_pinned_slice_mut();
        assert_eq!(
            slice_mut.len(),
            0,
            "empty registered chunk mutable slice should have length 0"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_via_group() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        // Allocate IoMemory with enough space for a group
        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );

        // Create a Group<IoMemory> with 256-byte chunks, use empty_chunk
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let buf = mem2.chunk_into_buffer(chunk);

        // Test Provided variant: empty chunk has no data
        assert_eq!(
            buf.remaining(),
            0,
            "provided IoBuffer from empty chunk should have 0 readable bytes"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_is_io_memory() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let buf = mem2.chunk_into_buffer(chunk);
        // The IoBuffer's is_io_memory reflects the chunk's type (from the group)
        // group was backed by registered memory
        assert!(
            buf.is_io_memory(),
            "provided IoBuffer from registered memory should be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_reset_and_buf_trait() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let mut buf = mem2.chunk_into_buffer(chunk);

        // Test reset on a fresh empty chunk
        buf.reset();
        assert_eq!(
            buf.remaining(),
            0,
            "provided IoBuffer should have 0 remaining bytes after reset"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_buf_trait() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let buf = mem2.chunk_into_buffer(chunk);

        // Test chunk() and advance() on empty buffer
        assert_eq!(
            buf.remaining(),
            0,
            "empty provided IoBuffer should have 0 remaining bytes"
        );
        let data = buf.chunk();
        assert_eq!(data, b"", "chunk on empty buffer should return empty slice");
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_as_ref_as_mut() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let mut buf = mem2.chunk_into_buffer(chunk);

        // as_ref and as_mut return the filled portion (empty since no data written)
        let slice = buf.as_ref();
        assert_eq!(
            slice, b"",
            "as_ref on empty provided IoBuffer should return empty slice"
        );
        let slice_mut = buf.as_mut();
        assert_eq!(
            slice_mut.len(),
            0,
            "as_mut on empty provided IoBuffer should return empty slice"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_debug_fmt() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let buf = mem2.chunk_into_buffer(chunk);
        let formatted = format!("{buf:?}");
        assert!(
            formatted.contains("IoBuffer"),
            "debug format should contain 'IoBuffer', got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_registered_index() {
        let executor = Executor::builder()
            .io_memory(4 * 1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            1024,
            IoRequirements::default(),
        );
        let registered_index = mem.index();
        let group = Group::new_registered(mem, 256, 0, registered_index);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let buf = mem2.chunk_into_buffer(chunk);
        assert!(
            buf.index().is_some(),
            "allocated buffer should be registered"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_fallback_variant() {
        // Without io_memory executor, IoMemory uses fallback
        let mem = IoMemory::alloc_with(None, 1024, IoRequirements::default());
        assert!(!mem.is_io_memory(), "should use fallback (no io_memory)");

        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(None, 256, IoRequirements::default());
        let buf = mem2.chunk_into_buffer(chunk);
        assert!(
            !buf.is_io_memory(),
            "provided IoBuffer from fallback memory should not be io_memory"
        );
        assert_eq!(
            buf.remaining(),
            0,
            "fallback provided IoBuffer from empty chunk should have 0 readable bytes"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_fallback_get_pinned_slice_mut() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let mut chunk = mem.empty_chunk();
        let slice_mut = chunk.get_pinned_slice_mut();
        assert_eq!(
            slice_mut.len(),
            0,
            "empty fallback IoMemoryChunk mutable slice should have length 0"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_fallback_chunk_method() {
        let mut mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        // Use get_pinned_slice_mut to get a subslice NonNull pointer for chunk()
        let ptr = mem.get_pinned_slice_mut().subslice_mut(0..0).as_non_null();
        // SAFETY: ptr points into our owned IoMemory, lives long enough for this test
        let chunk = unsafe { mem.chunk(ptr) };
        assert!(
            !chunk.is_io_memory(),
            "chunk from fallback IoMemory should not be io_memory"
        );
    }

    #[cfg(kernel_5_19)]
    #[test_log::test]
    fn test_using_io_buffer_read_as_recv_kind_via_socket() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Recv, cqe_with_result(5));
        executor
            .block_on(async {
                let socket =
                    Socket::<Ipv4SocketAddr>::create(SocketDomain::Inet, SocketType::STREAM, 0, 0)
                        .await
                        .expect("socket creation should succeed");

                let buf = IoBuffer::alloc_from_current(64, None);
                let result = socket
                    .recv(using_io_buffer_read(buf), RecvFlags::default())
                    .await
                    .expect("recv with UsingIoBufferRead should succeed");
                assert_eq!(
                    result.remaining(),
                    5,
                    "recv result should report 5 bytes received"
                );
            })
            .expect("block_on should succeed");
    }

    #[cfg(kernel_5_19)]
    #[test_log::test]
    fn test_using_io_buffer_write_as_send_kind_via_socket() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Socket, Cqe::ZEROED);
        executor.expect_op(UringOperation::Send, cqe_with_result(5));
        executor
            .block_on(async {
                let socket =
                    Socket::<Ipv4SocketAddr>::create(SocketDomain::Inet, SocketType::STREAM, 0, 0)
                        .await
                        .expect("socket creation should succeed");

                let mut buf = IoBuffer::alloc_from_current(64, None);
                buf.put_slice(b"hello");
                let (returned_buf, bytes_written) = socket
                    .send(using_io_buffer_write(buf), SendFlags::default())
                    .await
                    .expect("send with UsingIoBufferWrite should succeed");
                assert_eq!(bytes_written, 5, "send should report 5 bytes written");
                drop(returned_buf);
            })
            .expect("block_on should succeed");
    }

    #[test_log::test]
    fn test_io_memory_chunk_registered_chunk_method() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        let mut mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        assert!(mem.is_io_memory(), "should use registered memory");

        // Get a subslice pointer to use with chunk()
        let ptr = mem.get_pinned_slice_mut().subslice_mut(0..0).as_non_null();
        // SAFETY: ptr points into our owned IoMemory, lives long enough for this test
        let chunk = unsafe { mem.chunk(ptr) };
        assert!(
            chunk.is_io_memory(),
            "chunk from registered IoMemory should be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_fallback_splittable_chunk() {
        let mem = IoMemory::alloc_with(None, 64, IoRequirements::default());
        let mut chunk = mem.empty_chunk();
        let ptr = chunk
            .get_pinned_slice_mut()
            .subslice_mut(0..0)
            .as_non_null();
        // SAFETY: ptr points into our owned IoMemoryChunk, lives for the duration of this test
        let sub_chunk = unsafe { chunk.chunk(ptr) };
        assert!(
            !sub_chunk.is_io_memory(),
            "sub-chunk of fallback IoMemoryChunk should not be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_memory_chunk_registered_splittable_chunk() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");
        let mem = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            64,
            IoRequirements::default(),
        );
        let mut chunk = mem.empty_chunk();
        assert!(chunk.is_io_memory(), "chunk should be registered");
        let ptr = chunk
            .get_pinned_slice_mut()
            .subslice_mut(0..0)
            .as_non_null();
        // SAFETY: ptr points into our owned IoMemoryChunk, lives for the duration of this test
        let sub_chunk = unsafe { chunk.chunk(ptr) };
        assert!(
            sub_chunk.is_io_memory(),
            "sub-chunk of registered IoMemoryChunk should be io_memory"
        );
    }

    #[test_log::test]
    fn test_io_buffer_provided_variant_buf_mut() {
        let mem = IoMemory::alloc_with(None, 256, IoRequirements::default());
        let group = Group::new(mem, 256, 0);
        let chunk = group.empty_chunk();
        let mut mem2 = IoMemory::alloc_with(None, 256, IoRequirements::default());
        let mut buf = mem2.chunk_into_buffer(chunk);
        // Call remaining_mut() and chunk_mut() on the Provided variant (lines 399, 418)
        let _rem = buf.remaining_mut();
        let _chunk = buf.chunk_mut();
    }

    #[test_log::test]
    fn test_using_io_buffer_read_description_read_kind() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let helper = using_io_buffer_read(buf);
        let formatted = format!("{}", ReadDesc(&helper));
        assert!(
            !formatted.is_empty(),
            "ReadKind::description should produce non-empty output"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_read_description_recv_kind() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let helper = using_io_buffer_read(buf);
        let formatted = format!("{}", RecvDesc(&helper));
        assert!(
            !formatted.is_empty(),
            "RecvKind::description should produce non-empty output"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_write_description_write_kind() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let helper = using_io_buffer_write(buf);
        let formatted = format!("{}", WriteDesc(&helper));
        assert!(
            !formatted.is_empty(),
            "WriteKind::description should produce non-empty output"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_write_description_send_kind() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let helper = using_io_buffer_write(buf);
        let formatted = format!("{}", SendDesc(&helper));
        assert!(
            !formatted.is_empty(),
            "SendKind::description should produce non-empty output"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_read_debug_taken() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let mut helper = using_io_buffer_read(buf);
        let file = std::fs::File::open("/dev/null").expect("open /dev/null");
        let fd = Fd::raw(std::os::fd::AsRawFd::as_raw_fd(&file));
        let cqe = Cqe::ZEROED;
        // complete() takes the buffer out of the wrapper (sets inner Option to None)
        let _result = ReadKind::complete(Pin::new(&mut helper), &cqe, &fd);
        let formatted = format!("{helper:?}");
        assert!(
            formatted.contains("<taken>"),
            "debug format after complete should show '<taken>', got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_using_io_buffer_write_debug_taken() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let mut helper = using_io_buffer_write(buf);
        let file = std::fs::File::open("/dev/null").expect("open /dev/null");
        let fd = Fd::raw(std::os::fd::AsRawFd::as_raw_fd(&file));
        let cqe = Cqe::ZEROED;
        // complete() takes the buffer out of the wrapper (sets inner Option to None)
        let (_result_buf, _bytes) = WriteKind::complete(Pin::new(&mut helper), &cqe, &fd);
        let formatted = format!("{helper:?}");
        assert!(
            formatted.contains("<taken>"),
            "debug format after complete should show '<taken>', got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_set_capacity_limits_remaining_mut() {
        let mut buf = IoBuffer::alloc_from_current(100, None);

        assert_eq!(
            buf.allocated_len(),
            100,
            "allocated_len should match requested size"
        );
        assert_eq!(
            buf.capacity(),
            100,
            "initial capacity should equal allocation"
        );
        assert_eq!(
            buf.remaining_mut(),
            100,
            "initial remaining_mut should equal capacity"
        );

        buf.set_capacity(50);
        assert_eq!(buf.capacity(), 50, "capacity should be reduced to 50");
        assert_eq!(
            buf.remaining_mut(),
            50,
            "remaining_mut should respect the new capacity"
        );
    }

    #[test_log::test]
    fn test_set_capacity_truncates_initialized_data() {
        let mut buf = IoBuffer::alloc_from_current(100, None);

        buf.put_slice(b"hello world"); // initialized=11, pos=0

        buf.set_capacity(5);
        // initialized(11) > capacity(5) → truncate initialized to 5.
        // remaining = initialized(5) - pos(0) = 5
        assert_eq!(buf.remaining(), 5, "readable data should be truncated to 5");
        assert_eq!(
            buf.chunk(),
            b"hello",
            "only first 5 bytes should remain readable"
        );
        assert_eq!(
            buf.remaining_mut(),
            0,
            "no writable space when initialized equals capacity"
        );
    }

    #[test_log::test]
    fn test_set_capacity_grow_after_shrink() {
        let mut buf = IoBuffer::alloc_from_current(100, None);

        buf.set_capacity(20);
        assert_eq!(
            buf.remaining_mut(),
            20,
            "remaining_mut should match shrunk capacity"
        );

        buf.set_capacity(80);
        assert_eq!(
            buf.remaining_mut(),
            80,
            "remaining_mut should grow when capacity increases"
        );

        // Can still grow back to full allocation
        buf.set_capacity(100);
        assert_eq!(
            buf.remaining_mut(),
            100,
            "remaining_mut should match full allocation after restoring capacity"
        );
    }

    #[test_log::test]
    fn test_set_capacity_after_partial_write_and_read() {
        let mut buf = IoBuffer::alloc_from_current(100, None);

        buf.put_slice(b"abcdefghij"); // initialized=10, pos=0
        buf.advance(3); // pos=3, initialized=10

        assert_eq!(
            buf.remaining(),
            7,
            "should have 7 readable bytes after advance(3)"
        );
        assert_eq!(buf.chunk(), b"defghij", "chunk should start at pos=3");

        // Shrink capacity to 8: initialized(10) > capacity(8) → truncate initialized to 8.
        // remaining = initialized(8) - pos(3) = 5
        buf.set_capacity(8);
        assert_eq!(
            buf.remaining(),
            5,
            "remaining should be truncated initialized(8) - pos(3)"
        );
        assert_eq!(
            buf.chunk(),
            b"defgh",
            "chunk should be truncated to capacity boundary"
        );
        assert_eq!(
            buf.remaining_mut(),
            0,
            "no writable space when initialized equals capacity"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "exceeds allocated length")]
    fn test_set_capacity_panics_on_overflow() {
        let mut buf = IoBuffer::alloc_from_current(100, None);
        buf.set_capacity(101);
    }

    #[test_log::test]
    fn test_reset_restores_full_capacity() {
        let mut buf = IoBuffer::alloc_from_current(100, None);
        buf.set_capacity(20);
        assert_eq!(
            buf.capacity(),
            20,
            "capacity should be 20 after set_capacity"
        );

        buf.reset();
        assert_eq!(
            buf.capacity(),
            100,
            "reset should restore capacity to full allocation"
        );
        assert_eq!(
            buf.remaining_mut(),
            100,
            "remaining_mut should equal full capacity after reset"
        );
    }

    #[test_log::test]
    fn test_resumable_read_kind_some_when_capacity_remains() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let resumed = <UsingIoBufferRead as ResumableReadKind>::resume(buf)
            .expect("Some when buffer has capacity");
        assert_eq!(ReadKind::remaining_mut(&resumed), 64);
    }

    #[test_log::test]
    fn test_resumable_read_kind_none_when_full() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        buf.put(&b"abcd"[..]);
        assert_eq!(buf.remaining_mut(), 0);
        let resumed = <UsingIoBufferRead as ResumableReadKind>::resume(buf);
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_resumable_recv_kind_some_when_capacity_remains() {
        let buf = IoBuffer::alloc_from_current(64, None);
        let resumed = <UsingIoBufferRead as ResumableRecvKind>::resume(buf)
            .expect("Some when buffer has capacity");
        assert_eq!(RecvKind::remaining_mut(&resumed), 64);
    }

    #[test_log::test]
    fn test_resumable_write_kind_some_when_data_remains() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let resumed = <UsingIoBufferWrite as ResumableWriteKind>::resume((buf, 0))
            .expect("Some when buffer has data");
        assert_eq!(WriteKind::remaining(&resumed), 5);
    }

    #[test_log::test]
    fn test_resumable_write_kind_none_when_drained() {
        let mut buf = IoBuffer::copy_from_slice(b"hi");
        buf.advance(2);
        assert_eq!(buf.remaining(), 0);
        let resumed = <UsingIoBufferWrite as ResumableWriteKind>::resume((buf, 2));
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_resumable_send_kind_some_when_data_remains() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let resumed = <UsingIoBufferWrite as ResumableSendKind>::resume((buf, 0))
            .expect("Some when buffer has data");
        assert_eq!(SendKind::remaining(&resumed), 5);
    }

    #[test_log::test]
    fn test_read_kind_take_kernel_residual() {
        let buf = IoBuffer::alloc_from_current(32, None);
        let mut kind = using_io_buffer_read(buf);
        let residual: KernelResidual =
            <UsingIoBufferRead as ReadKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "should extract buffer as residual");
        let residual: KernelResidual =
            <UsingIoBufferRead as ReadKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_none(), "buffer already taken");
    }

    #[test_log::test]
    fn test_recv_kind_take_kernel_residual() {
        let buf = IoBuffer::alloc_from_current(32, None);
        let mut kind = using_io_buffer_read(buf);
        let residual: KernelResidual =
            <UsingIoBufferRead as RecvKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "should extract buffer as residual");
        let residual: KernelResidual =
            <UsingIoBufferRead as RecvKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_none(), "buffer already taken");
    }

    #[test_log::test]
    fn test_write_kind_take_kernel_residual() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let mut kind = using_io_buffer_write(buf);
        let residual: KernelResidual =
            <UsingIoBufferWrite as WriteKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "should extract buffer as residual");
        let residual: KernelResidual =
            <UsingIoBufferWrite as WriteKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_none(), "buffer already taken");
    }

    #[test_log::test]
    fn test_send_kind_take_kernel_residual() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let mut kind = using_io_buffer_write(buf);
        let residual: KernelResidual =
            <UsingIoBufferWrite as SendKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "should extract buffer as residual");
        let residual: KernelResidual =
            <UsingIoBufferWrite as SendKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_none(), "buffer already taken");
    }

    #[test_log::test]
    fn test_writer_from_buffer() {
        let mut buf = IoBuffer::alloc_from_current(64, None);
        let writer = buf.buf_writer();
        assert_eq!(writer.remaining_mut(), isize::MAX as usize);
    }

    #[test_log::test]
    fn test_writer_appends_to_existing() {
        let mut buf = IoBuffer::copy_from_slice(b"pre");
        buf.buf_writer().put_slice(b"fix");
        assert_eq!(buf.chunk(), b"prefix");
    }

    #[test_log::test]
    fn test_writer_put_slice_no_growth() {
        let mut buf = IoBuffer::alloc_from_current(32, None);
        buf.buf_writer().put_slice(b"hello");
        assert_eq!(buf.chunk(), b"hello");
    }

    #[test_log::test]
    fn test_writer_put_slice_triggers_growth() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        buf.buf_writer().put_slice(b"hello, world!");
        assert_eq!(buf.chunk(), b"hello, world!");
        assert!(buf.allocated_len() >= 13);
    }

    #[test_log::test]
    fn test_writer_growth_preserves_existing_data() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        buf.buf_writer().put_slice(b"ab");
        buf.buf_writer().put_slice(b"cdefgh"); // exceeds initial cap of 4
        assert_eq!(buf.chunk(), b"abcdefgh");
    }

    #[test_log::test]
    fn test_writer_growth_at_least_doubles() {
        let mut buf = IoBuffer::alloc_from_current(8, None);
        buf.buf_writer().put_slice(b"12345678"); // fills exactly
        let old_alloc = buf.allocated_len();
        buf.buf_writer().put_slice(b"9"); // triggers growth
        assert!(buf.allocated_len() >= old_alloc * 2);
    }

    #[test_log::test]
    fn test_writer_growth_fits_large_write() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        let large = vec![0xAA_u8; 1024];
        buf.buf_writer().put_slice(&large);
        assert_eq!(buf.remaining(), 1024);
        assert_eq!(buf.chunk(), large.as_slice());
    }

    #[test_log::test]
    fn test_writer_remaining_mut() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        let writer = buf.buf_writer();
        // Should report near-unlimited capacity
        assert!(writer.remaining_mut() > isize::MAX as usize / 2);
    }

    #[test_log::test]
    fn test_writer_put_bytes() {
        let mut buf = IoBuffer::alloc_from_current(2, None);
        buf.buf_writer().put_bytes(0xFF, 10);
        assert_eq!(buf.chunk(), &[0xFF; 10]);
    }

    #[test_log::test]
    fn test_writer_put_buf() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        let src = bytes::Bytes::from_static(b"hello from Buf");
        buf.buf_writer().put(src);
        assert_eq!(buf.chunk(), b"hello from Buf");
    }

    #[test_log::test]
    fn test_writer_chunk_mut_returns_nonempty() {
        let mut buf = IoBuffer::alloc_from_current(0, None);
        // Even with zero initial capacity, chunk_mut must return at least 1 byte
        let mut writer = buf.buf_writer();
        let chunk = writer.chunk_mut();
        assert!(chunk.len() > 0);
    }

    #[test_log::test]
    fn test_writer_reserve_no_op_when_sufficient() {
        let mut buf = IoBuffer::alloc_from_current(64, None);
        buf.buf_writer().put_slice(b"x");
        let ptr_before = buf.chunk().as_ptr();
        buf.buf_writer().reserve(10); // should not reallocate
        let ptr_after = buf.chunk().as_ptr();
        assert_eq!(ptr_before, ptr_after);
    }

    #[test_log::test]
    fn test_writer_debug() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        buf.buf_writer().put_slice(b"abc");
        let dbg = format!("{:?}", buf.buf_writer());
        assert!(dbg.contains("IoBufferWriter"));
        assert!(dbg.contains("len: 3"));
    }

    #[test_log::test]
    fn test_writer_multiple_growth_cycles() {
        let mut buf = IoBuffer::alloc_from_current(2, None);
        for i in 0..100_u8 {
            buf.buf_writer().put_slice(&[i]);
        }
        assert_eq!(buf.remaining(), 100);
        for (i, &byte) in buf.chunk().iter().enumerate() {
            assert_eq!(byte, u8::try_from(i).unwrap());
        }
    }

    #[test_log::test]
    fn test_writer_io_write_basic() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        let n = buf.buf_writer().write(b"hello").unwrap();
        assert_eq!(n, 5);
        assert_eq!(buf.chunk(), b"hello");
    }

    #[test_log::test]
    fn test_writer_io_write_triggers_growth() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        buf.buf_writer()
            .write_all(b"this exceeds initial capacity")
            .unwrap();
        assert_eq!(buf.chunk(), b"this exceeds initial capacity");
    }

    #[test_log::test]
    fn test_writer_io_write_flush_is_noop() {
        let mut buf = IoBuffer::alloc_from_current(8, None);
        buf.buf_writer().write_all(b"data").unwrap();
        assert!(buf.buf_writer().flush().is_ok());
        assert_eq!(buf.chunk(), b"data");
    }

    #[test_log::test]
    fn test_writer_io_write_multiple_calls() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        {
            let mut writer = buf.buf_writer();
            Write::write_fmt(&mut writer, format_args!("count: {}", 42)).unwrap();
        }
        assert_eq!(buf.chunk(), b"count: 42");
    }

    #[test_log::test]
    fn test_writer_fmt_write_basic() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        fmt::Write::write_str(&mut buf.buf_writer(), "hello").unwrap();
        assert_eq!(buf.chunk(), b"hello");
    }

    #[test_log::test]
    fn test_writer_fmt_write_triggers_growth() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        fmt::Write::write_str(&mut buf.buf_writer(), "this exceeds initial capacity").unwrap();
        assert_eq!(buf.chunk(), b"this exceeds initial capacity");
    }

    #[test_log::test]
    fn test_writer_fmt_write_multiple_calls() {
        let mut buf = IoBuffer::alloc_from_current(4, None);
        {
            let mut writer = buf.buf_writer();
            fmt::Write::write_fmt(&mut writer, format_args!("count: {}", 42)).unwrap();
        }
        assert_eq!(buf.chunk(), b"count: 42");
    }

    #[test_log::test]
    fn test_set_relative_capacity_at_pos_zero() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        buf.put(&b"hello world"[..]);
        assert_eq!(buf.remaining(), 11);
        buf.set_relative_capacity(5);
        assert_eq!(buf.remaining(), 5);
        assert_eq!(buf.as_ref(), b"hello");
    }

    #[test_log::test]
    fn test_set_relative_capacity_after_advance() {
        let mut buf = IoBuffer::alloc_from_current(32, None);
        buf.put(&b"header:payload-data"[..]);
        // Advance past "header:" to simulate provided buffer with pos > 0
        buf.advance(7);
        assert_eq!(buf.as_ref(), b"payload-data");
        assert_eq!(buf.remaining(), 12);

        buf.set_relative_capacity(7);
        assert_eq!(buf.remaining(), 7);
        assert_eq!(buf.as_ref(), b"payload");
    }

    #[test_log::test]
    fn test_set_relative_capacity_to_full_remaining_is_noop() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        buf.put(&b"abcdef"[..]);
        buf.advance(2);
        let remaining_before = buf.remaining();
        buf.set_relative_capacity(remaining_before);
        assert_eq!(buf.remaining(), remaining_before);
        assert_eq!(buf.as_ref(), b"cdef");
    }

    #[test_log::test]
    fn test_set_relative_capacity_to_zero() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        buf.put(&b"data"[..]);
        buf.advance(2);
        buf.set_relative_capacity(0);
        assert_eq!(buf.remaining(), 0);
    }

    #[test_log::test]
    #[should_panic(expected = "exceeds allocated length")]
    fn test_set_relative_capacity_overflow_panics() {
        let mut buf = IoBuffer::alloc_from_current(16, None);
        buf.put(&b"data"[..]);
        buf.advance(4);
        // pos=4, requesting capacity=20 → absolute=24 > allocated_len=16
        buf.set_relative_capacity(20);
    }

    #[test_log::test]
    fn test_io_buffer_writer_reserve_slow_preserves_requirements() {
        let alignment = PowerOfTwo::new(512).unwrap();
        let min_write = PowerOfTwo::new(512).unwrap();
        let requirements = IoRequirements {
            alignment: Some(alignment),
            minimum_write_size: Some(min_write),
        };
        // Allocate a small aligned buffer and grow it via IoBufferWriter
        let mut buf = IoBuffer::alloc_from_current(4, Some(requirements));
        buf.buf_writer()
            .put_slice(b"hello, world! this exceeds initial capacity");
        // After reallocation, requirements must be preserved
        let reqs = buf.requirements();
        assert_eq!(
            reqs.alignment,
            Some(alignment),
            "alignment requirement must survive IoBufferWriter reallocation"
        );
        assert_eq!(
            reqs.minimum_write_size,
            Some(min_write),
            "minimum_write_size requirement must survive IoBufferWriter reallocation"
        );
        // Data must be preserved
        assert_eq!(&buf.as_ref()[..5], b"hello");
    }

    #[test_log::test]
    fn test_io_buffer_writer_reserve_slow_no_requirements() {
        // When no requirements are set, reallocation should also have no requirements
        let mut buf = IoBuffer::alloc_from_current(4, None);
        buf.buf_writer()
            .put_slice(b"hello, world! this exceeds initial capacity");
        let reqs = buf.requirements();
        assert_eq!(
            reqs.alignment, None,
            "no alignment requirement expected after reallocation without requirements"
        );
        assert_eq!(
            reqs.minimum_write_size, None,
            "no minimum_write_size expected after reallocation without requirements"
        );
    }

    #[test_log::test]
    fn test_copy_from_slice_with_requirements() {
        let alignment = PowerOfTwo::new(512).unwrap();
        let min_write = PowerOfTwo::new(512).unwrap();
        let requirements = IoRequirements {
            alignment: Some(alignment),
            minimum_write_size: Some(min_write),
        };
        let data = b"direct I/O payload";
        let buf = IoBuffer::copy_from_slice_with_requirements(data, requirements);
        // Data must be correct
        assert_eq!(buf.as_ref(), data);
        // Requirements must be stored
        let reqs = buf.requirements();
        assert_eq!(
            reqs.alignment,
            Some(alignment),
            "alignment requirement must be preserved"
        );
        assert_eq!(
            reqs.minimum_write_size,
            Some(min_write),
            "minimum_write_size requirement must be preserved"
        );
        // Pointer must be aligned
        let ptr = buf.as_ref().as_ptr() as usize;
        assert_eq!(
            ptr % 512,
            0,
            "buffer pointer should be aligned to 512 bytes"
        );
    }

    #[test_log::test]
    fn test_copy_from_slice_with_requirements_default() {
        let data = b"no special requirements";
        let buf = IoBuffer::copy_from_slice_with_requirements(data, IoRequirements::default());
        assert_eq!(buf.as_ref(), data, "data must be preserved");
        let reqs = buf.requirements();
        assert_eq!(
            reqs.alignment, None,
            "default requirements should have no alignment"
        );
        assert_eq!(
            reqs.minimum_write_size, None,
            "default requirements should have no minimum_write_size"
        );
    }

    #[test_log::test]
    fn test_debug_assert_aligned_passes_for_aligned_buffer() {
        let alignment = PowerOfTwo::new(512).unwrap();
        let requirements = IoRequirements {
            alignment: Some(alignment),
            minimum_write_size: None,
        };
        let buf = IoBuffer::alloc_from_current(1024, Some(requirements));
        // Should not panic
        buf.debug_assert_aligned();
    }

    #[test_log::test]
    fn test_debug_assert_aligned_noop_without_requirements() {
        let buf = IoBuffer::alloc_from_current(64, None);
        // Should not panic — no alignment requirement set
        buf.debug_assert_aligned();
    }

    #[test_log::test]
    fn test_dio_chunk_aligned_buffer() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        let mut buf = IoBuffer::alloc_from_current(512, Some(reqs));
        buf.put_bytes(0xAA, 512);

        let chunk = buf.dio_chunk();
        assert_eq!(chunk.initialized, 512);
        assert_eq!(chunk.slice.len(), 512);
        // Aligned buffer: initialized == slice.len()
        assert_eq!(chunk.initialized, chunk.slice.len());
    }

    #[test_log::test]
    fn test_dio_chunk_unaligned_buffer() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        // Allocate 512 bytes (rounded up from 300 by alloc_from_current)
        let mut buf = IoBuffer::alloc_from_current(512, Some(reqs));
        buf.put_bytes(0xBB, 300);

        let chunk = buf.dio_chunk();
        assert_eq!(chunk.initialized, 300);
        assert_eq!(chunk.slice.len(), 512); // padded to next multiple of 512
        assert!(chunk.initialized < chunk.slice.len());
    }

    #[test_log::test]
    fn test_dio_chunk_data_matches_chunk() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        let mut buf = IoBuffer::alloc_from_current(512, Some(reqs));
        buf.put_bytes(0xCC, 200);

        let dio = buf.dio_chunk();
        let regular = buf.chunk();

        assert_eq!(dio.initialized, regular.len());
        // Compare the initialized portion byte-by-byte
        for (i, byte) in regular.iter().enumerate() {
            // SAFETY: first `initialized` bytes are guaranteed initialized by DioBuffer contract
            assert_eq!(unsafe { dio.slice[i].assume_init() }, *byte);
        }
    }

    #[test_log::test]
    fn test_dio_chunk_without_requirements() {
        let mut buf = IoBuffer::alloc_from_current(100, None);
        buf.put_bytes(0xDD, 73);

        let chunk = buf.dio_chunk();
        // Without minimum_write_size, mws defaults to 1 → no padding
        assert_eq!(chunk.initialized, 73);
        assert_eq!(chunk.slice.len(), 73);
    }

    #[test_log::test]
    fn test_from_static_basic() {
        let buf = IoBuffer::from_static(b"hello static");
        assert_eq!(buf.remaining(), 12);
        assert_eq!(buf.chunk(), b"hello static");
        assert_eq!(buf.allocated_len(), 0);
        assert!(!buf.is_io_memory());
        // Drop should be a no-op — no deallocation.
    }

    #[test_log::test]
    fn test_from_static_empty() {
        let buf = IoBuffer::from_static(b"");
        assert_eq!(buf.remaining(), 0);
    }

    #[test_log::test]
    fn test_from_static_freeze() {
        let buf = IoBuffer::from_static(b"frozen static");
        let view = buf.freeze();
        assert_eq!(&*view, b"frozen static");
        assert_eq!(view.len(), 13);
    }

    #[test_log::test]
    fn test_from_static_remaining_mut_is_zero() {
        let buf = IoBuffer::from_static(b"read-only data");
        assert_eq!(
            buf.remaining_mut(),
            0,
            "static buffer should have zero writable capacity"
        );
    }

    #[test_log::test]
    fn test_from_static_as_mut_returns_empty() {
        let mut buf = IoBuffer::from_static(b"read-only");
        let slice = buf.as_mut();
        assert!(
            slice.is_empty(),
            "as_mut on static buffer must return empty slice"
        );
    }

    #[test_log::test]
    fn test_from_static_clone_creates_heap_copy() {
        let buf = IoBuffer::from_static(b"hello static");
        let cloned = buf.clone();
        assert_eq!(cloned.chunk(), b"hello static");
        // Clone allocates fresh heap memory — not static anymore.
        assert!(
            cloned.allocated_len() > 0,
            "cloned buffer should have a real allocation"
        );
    }

    #[test_log::test]
    fn test_from_vec_basic() {
        let data = b"hello world".to_vec();
        let buf = IoBuffer::from(data);

        assert_eq!(buf.remaining(), 11);
        assert_eq!(buf.chunk(), b"hello world");
    }

    #[test_log::test]
    fn test_from_vec_empty() {
        let buf = IoBuffer::from(Vec::new());

        assert_eq!(buf.remaining(), 0);
        assert_eq!(buf.remaining_mut(), 0);
        assert_eq!(buf.allocated_len(), 0);
    }

    #[test_log::test]
    fn test_from_vec_preserves_spare_capacity() {
        let mut v = Vec::with_capacity(64);
        v.extend_from_slice(b"short");
        let spare = v.capacity() - v.len();
        let buf = IoBuffer::from(v);

        assert_eq!(buf.remaining(), 5);
        assert_eq!(buf.remaining_mut(), spare);
        assert_eq!(buf.allocated_len(), 64);
    }

    #[test_log::test]
    fn test_from_vec_writable() {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(b"hello");
        let mut buf = IoBuffer::from(v);

        buf.put_slice(b" world");
        assert_eq!(buf.remaining(), 11);
        assert_eq!(buf.chunk(), b"hello world");
    }

    #[test_log::test]
    fn test_from_vec_freeze_zero_copy() {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(b"hello");
        let ptr_before = v.as_ptr();
        let buf = IoBuffer::from(v);
        let view = buf.freeze();

        // Spare capacity (32 - 5 = 27) >= 4, so freeze is zero-copy.
        assert_eq!(view.as_ref(), b"hello");
        assert_eq!(
            &raw const view[0], ptr_before,
            "freeze must reuse the Vec allocation (zero-copy)"
        );
    }

    #[test_log::test]
    fn test_from_vec_freeze_realloc_when_full() {
        let v = b"exactly full".to_vec();
        assert_eq!(v.len(), v.capacity());
        let buf = IoBuffer::from(v);
        let view = buf.freeze();

        // Content preserved even though reallocation occurred.
        assert_eq!(view.as_ref(), b"exactly full");
    }

    #[test_log::test]
    fn test_from_string() {
        let s = String::from("hello from string");
        let buf = IoBuffer::from(s);

        assert_eq!(buf.remaining(), 17);
        assert_eq!(buf.chunk(), b"hello from string");
    }

    #[test_log::test]
    fn test_from_string_empty() {
        let buf = IoBuffer::from(String::new());

        assert_eq!(buf.remaining(), 0);
        assert_eq!(buf.allocated_len(), 0);
    }

    #[test_log::test]
    fn test_from_static_slice_trait() {
        let buf: IoBuffer = b"static bytes".as_slice().into();

        assert_eq!(buf.remaining(), 12);
        assert_eq!(buf.chunk(), b"static bytes");
        assert_eq!(buf.allocated_len(), 0);
        assert_eq!(buf.remaining_mut(), 0);
    }

    #[test_log::test]
    fn test_from_static_str_method() {
        let buf = IoBuffer::from_static_str("hello static str");

        assert_eq!(buf.remaining(), 16);
        assert_eq!(buf.chunk(), b"hello static str");
        assert_eq!(buf.allocated_len(), 0);
    }

    #[test_log::test]
    fn test_from_static_str_trait() {
        let buf: IoBuffer = "static str trait".into();

        assert_eq!(buf.remaining(), 16);
        assert_eq!(buf.chunk(), b"static str trait");
        assert_eq!(buf.allocated_len(), 0);
    }

    #[test_log::test]
    fn test_deref_returns_readable_bytes() {
        let mut buf = IoBuffer::copy_from_slice(b"hello");

        assert_eq!(&*buf, b"hello");
        buf.advance(2);
        assert_eq!(&*buf, b"llo");
    }

    #[test_log::test]
    fn test_deref_mut_allows_modification() {
        let mut buf = IoBuffer::copy_from_slice(b"hello");

        buf[0] = b'H';
        assert_eq!(&*buf, b"Hello");
    }

    #[test_log::test]
    fn test_deref_static_is_readable() {
        let buf = IoBuffer::from_static(b"static");

        assert_eq!(&*buf, b"static");
    }

    #[test_log::test]
    fn test_deref_mut_static_returns_empty() {
        let mut buf = IoBuffer::from_static(b"static");

        let slice: &mut [u8] = &mut buf;
        assert_eq!(slice, []);
    }

    #[test_log::test]
    fn test_spare_capacity_mut_basic() {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(b"hello");
        let mut buf = IoBuffer::from(v);

        let spare = buf.spare_capacity_mut();
        assert_eq!(spare.len(), 27);

        // Write into spare capacity.
        spare[0].write(b'!');
        // SAFETY: We initialized 1 byte of spare capacity.
        unsafe { buf.advance_mut(1) };
        assert_eq!(&*buf, b"hello!");
    }

    #[test_log::test]
    fn test_spare_capacity_mut_empty_when_full() {
        let v = b"full".to_vec();
        assert_eq!(v.len(), v.capacity());
        let mut buf = IoBuffer::from(v);

        assert!(buf.spare_capacity_mut().is_empty());
    }

    #[test_log::test]
    fn test_spare_capacity_mut_static_returns_empty() {
        let mut buf = IoBuffer::from_static(b"static");

        assert!(buf.spare_capacity_mut().is_empty());
    }

    #[test_log::test]
    fn test_into_vec_zero_copy() {
        let mut v = Vec::with_capacity(64);
        v.extend_from_slice(b"hello");
        let ptr_before = v.as_ptr();
        let buf = IoBuffer::from(v);

        let result = buf.into_vec();
        assert_eq!(result.as_slice(), b"hello");
        assert_eq!(result.as_ptr(), ptr_before);
        assert_eq!(result.capacity(), 64);
    }

    #[test_log::test]
    fn test_into_vec_zero_copy_with_pos() {
        let mut v = Vec::with_capacity(64);
        v.extend_from_slice(b"hello world");
        let ptr_before = v.as_ptr();
        let mut buf = IoBuffer::from(v);
        buf.advance(6); // skip "hello "

        let result = buf.into_vec();
        assert_eq!(result.as_slice(), b"world");
        // Same allocation pointer (data was shifted in-place).
        assert_eq!(result.as_ptr(), ptr_before);
        assert_eq!(result.capacity(), 64);
    }

    #[test_log::test]
    fn test_into_vec_empty() {
        let buf = IoBuffer::from(Vec::new());

        let result = buf.into_vec();
        assert_eq!(result, [] as [u8; 0]);
    }

    #[test_log::test]
    fn test_into_vec_static_copies() {
        let buf = IoBuffer::from_static(b"static data");

        let result = buf.into_vec();
        assert_eq!(result.as_slice(), b"static data");
    }

    #[test_log::test]
    fn test_into_vec_pool_copies() {
        // Pool-backed buffers (from alloc_from_current) must copy.
        let buf = IoBuffer::copy_from_slice(b"pool data");

        let result = buf.into_vec();
        assert_eq!(result.as_slice(), b"pool data");
    }

    #[test]
    fn test_default_returns_empty_buffer() {
        let buf = IoBuffer::default();
        assert_eq!(buf.remaining(), 0);
        assert_eq!(buf.capacity(), 0);
    }
}
