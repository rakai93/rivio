//! General-purpose allocator for carving sub-buffers from a single memory region.
//!
//! [`Allocator`] wraps any [`SplittableRawSlice`] (e.g. a page-aligned buffer
//! registered with the kernel) and sub-divides it into smaller [`AllocatedChunk`]s
//! on demand. Allocation uses `talc` as the underlying strategy.
//!
//! The primary use case is the executor's pre-registered I/O memory pool: instead
//! of allocating individual heap buffers for every I/O operation, callers request
//! a chunk from a single large registered region, which avoids per-operation
//! memory registration overhead.
//!
//! [`Allocator`] is cheaply cloneable — all clones share the same underlying
//! memory pool via reference counting.

use std::{alloc::Layout, fmt, pin::Pin, ptr::NonNull, rc::Rc};

use derive_more::Debug;
use rivio_uring::{
    memory::{
        PinnedRawSlice, SplittableRawSlice, StableRawSlice,
        registered_slice::{Registered, RegisteredSlice},
    },
    utils::MutCell,
};

use crate::{
    memory::{aligned::Aligned, io::IoRequirements},
    utils::PowerOfTwo,
};

/// Space-efficient [`Layout`] for I/O buffers (8 bytes vs 16).
///
/// Stores size as `u32` (max ~4 GiB) and alignment as a [`PowerOfTwo`] (1 byte).
/// This exploits two properties of I/O buffer layouts: sizes are bounded by
/// practical memory limits, and alignment is always a power of two.
#[derive(Debug, Clone, Copy)]
pub(super) struct CompactLayout {
    size: u32,
    align: PowerOfTwo,
}

impl CompactLayout {
    /// Creates a compact layout from a standard [`Layout`].
    ///
    /// # Panics
    ///
    /// Panics if the layout size exceeds `u32::MAX`.
    #[inline]
    // TODO: Use u32::try_from(layout.size()) once it is available in const, remove allows below
    #[allow(clippy::cast_possible_truncation, clippy::manual_assert)]
    pub(super) const fn new(layout: Layout) -> Self {
        let size = layout.size() as u32;
        if size as usize != layout.size() {
            panic!("layout size exceeds u32::MAX");
        }
        // SAFETY: Layout alignment is always a power of two.
        let align = unsafe { PowerOfTwo::new_unchecked(layout.align()) };
        Self { size, align }
    }

    /// Returns the size in bytes.
    #[inline]
    pub(super) fn size(self) -> usize {
        self.size as usize
    }

    /// Returns the alignment.
    #[inline]
    pub(super) fn align(self) -> PowerOfTwo {
        self.align
    }

    /// Reconstructs the standard [`Layout`].
    #[inline]
    pub(super) fn into_layout(self) -> Layout {
        // SAFETY: The size and alignment were valid when stored, and alignment
        // is guaranteed to be a power of two by PowerOfTwo.
        unsafe { Layout::from_size_align_unchecked(self.size as usize, self.align.get()) }
    }
}

/// Shared allocator over an owned memory region.
///
/// Wraps a [`SplittableRawSlice`] and uses `talc` to hand out
/// non-overlapping sub-slices as [`AllocatedChunk`] values. When an
/// [`AllocatedChunk`] is dropped, the memory it occupied is returned to the pool
/// and may be reused by a subsequent call to [`Allocator::alloc`].
///
/// The allocator state is held behind an [`Rc`] so that all clones share the same
/// pool. This means that the pool must only be used from a single thread
/// (enforced by [`Rc`]).
#[derive(Debug)]
pub struct Allocator<S> {
    inner: Rc<Inner<S>>,
}

impl<S> Clone for Allocator<S> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

/// Inner state shared by all clones of an [`Allocator`].
#[derive(Debug)]
pub(crate) struct Inner<S> {
    pub(crate) slice: MutCell<S>,
    #[debug(skip)]
    pub(crate) allocator: talc::TalcCell<talc::source::Manual>,
    /// I/O requirements of the backing memory (alignment + minimum write size).
    /// Set once at creation and never changed.
    pub(crate) io_requirements: IoRequirements,
}

/// Error returned when [`Allocator::new`] fails to initialize.
#[derive(Debug, thiserror::Error)]
#[error("memory region too small to initialize allocator ({size} bytes)")]
pub struct AllocatorInitError {
    size: usize,
}

impl<S: SplittableRawSlice> Allocator<S> {
    /// Creates a new allocator using the given slice.
    ///
    /// # Errors
    ///
    /// Returns an error if the memory region is too small for the allocator's
    /// internal bookkeeping structures.
    pub fn new(slice: S, io_requirements: IoRequirements) -> Result<Self, AllocatorInitError> {
        let inner = Rc::new(Inner {
            slice: MutCell::new(slice),
            allocator: talc::TalcCell::new(talc::source::Manual),
            io_requirements,
        });

        {
            let mut slice_ref = inner.slice.borrow_mut();
            let slice_ptr = slice_ref
                .get_pinned_slice_mut()
                .as_non_null()
                .as_ptr()
                .cast::<u8>();
            let slice_len = slice_ref.get_pinned_slice().len();
            // SAFETY: Neither the allocator nor the slice will move after this.
            // The memory region is valid for the lifetime of the allocator.
            if unsafe { inner.allocator.claim(slice_ptr, slice_len) }.is_none() {
                return Err(AllocatorInitError { size: slice_len });
            }
        }

        Ok(Self { inner })
    }

    /// Tries to allocate a chunk satisfying `layout` from the pool.
    ///
    /// Returns `None` if the pool does not have enough contiguous free space to
    /// satisfy the requested size and alignment. The returned [`AllocatedChunk`]
    /// keeps a strong reference to the pool so that its memory cannot be freed
    /// before the chunk is dropped.
    pub fn alloc(&self, layout: Layout) -> Option<AllocatedChunk<S>> {
        // SAFETY: Layout is valid per the caller's contract
        let ptr =
            NonNull::new(unsafe { std::alloc::GlobalAlloc::alloc(&self.inner.allocator, layout) })?;

        // SAFETY: We create a fat pointer from a thin one that is non-null before
        let slice = PinnedRawSlice::wrap_ptr(unsafe {
            NonNull::new_unchecked(std::ptr::slice_from_raw_parts_mut(
                ptr.as_ptr().cast(),
                layout.size(),
            ))
        });

        // SAFETY:
        // * Bookkeeping is done by the allocator, so we trust it to not give out the same memory twice
        // * `AllocatedChunk` holds a strong reference to the slice, so it will outlive the chunk
        let chunk = unsafe { self.inner.slice.borrow_mut().chunk(slice) };
        Some(AllocatedChunk {
            chunk,
            layout: CompactLayout::new(layout),
            allocator: self.clone(),
        })
    }

    /// Returns the I/O requirements of the backing memory pool.
    #[inline]
    pub fn io_requirements(&self) -> IoRequirements {
        self.inner.io_requirements
    }

    /// Returns a raw pointer suitable for use as an `IoBuffer` `owner` field.
    ///
    /// The returned pointer is the result of `Rc::into_raw` on a clone of the inner
    /// allocation. The caller takes ownership of one strong reference and must
    /// eventually call `Rc::from_raw` to release it.
    #[inline]
    pub(crate) fn raw_owner(&self) -> *const () {
        let raw = Rc::into_raw(self.inner.clone());
        raw.cast()
    }
}

impl Allocator<RegisteredSlice<Aligned>> {
    /// Returns the kernel-registered buffer index for this allocator's memory pool.
    #[inline]
    pub fn registered_index(&self) -> Option<i32> {
        self.inner.slice.borrow_mut().index()
    }
}

/// A chunk of memory allocated from an [`Allocator`].
///
/// This chunk implements [`StableRawSlice`] as well as other traits based
/// on the original slice and its chunk type.
#[derive(Debug)]
pub struct AllocatedChunk<S: SplittableRawSlice> {
    chunk: S::Chunk,
    layout: CompactLayout,
    pub(crate) allocator: Allocator<S>,
}

impl<S: SplittableRawSlice> fmt::Pointer for AllocatedChunk<S>
where
    S::Chunk: fmt::Pointer,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.chunk, f)
    }
}

// SAFETY: A `SplittableRawSlice`'s chunk is always a `StableRawSlice` and we only forward calls to it
unsafe impl<S: SplittableRawSlice> StableRawSlice for AllocatedChunk<S> {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        self.chunk.get_pinned_slice()
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        self.chunk.get_pinned_slice_mut()
    }
}

impl<S: SplittableRawSlice<Chunk: SplittableRawSlice>> SplittableRawSlice for AllocatedChunk<S> {
    type Chunk = <S::Chunk as SplittableRawSlice>::Chunk;

    #[inline]
    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        // SAFETY: Safety requirements are propagated to the caller
        unsafe { self.chunk.chunk(slice) }
    }

    #[inline]
    fn empty_chunk(&self) -> Self::Chunk {
        self.chunk.empty_chunk()
    }
}

impl<S: SplittableRawSlice> Registered for AllocatedChunk<S>
where
    S::Chunk: Registered,
{
    #[inline]
    fn index(&self) -> Option<i32> {
        self.chunk.index()
    }
}

impl<S: SplittableRawSlice> Drop for AllocatedChunk<S> {
    fn drop(&mut self) {
        let ptr = self
            .chunk
            .get_pinned_slice_mut()
            .as_non_null()
            .as_ptr()
            .cast();
        // SAFETY: The pointer was allocated using the same allocator in `Allocator::alloc`
        // with the stored layout.
        unsafe {
            std::alloc::GlobalAlloc::dealloc(
                &self.allocator.inner.allocator,
                ptr,
                self.layout.into_layout(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::Layout;

    use rivio_uring::memory::{SplittableRawSlice, StableRawSlice, boxed_slice::BoxedRawSlice};

    use super::{Allocator, CompactLayout};
    use crate::memory::io::IoRequirements;

    fn make_allocator(size: usize) -> Allocator<BoxedRawSlice> {
        Allocator::new(BoxedRawSlice::new(size), IoRequirements::default())
            .expect("allocator init should succeed")
    }

    #[rstest::rstest]
    #[case::zero_size_align_1(0, 1)]
    #[case::one_byte_align_1(1, 1)]
    #[case::page_align_8(4096, 8)]
    #[case::large_align_4096(4096, 4096)]
    #[case::max_u32_align_1(u32::MAX as usize, 1)]
    #[test_log::test]
    fn test_compact_layout_round_trip(#[case] size: usize, #[case] align: usize) {
        let layout = Layout::from_size_align(size, align).unwrap();
        let compact = CompactLayout::new(layout);
        let restored = compact.into_layout();
        assert_eq!(restored.size(), size, "size should survive round-trip");
        assert_eq!(
            restored.align(),
            align,
            "alignment should survive round-trip"
        );
    }

    #[test_log::test]
    fn test_compact_layout_size_accessor() {
        let layout = Layout::from_size_align(256, 16).unwrap();
        let compact = CompactLayout::new(layout);
        assert_eq!(
            compact.size(),
            256,
            "size accessor should return stored size"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "layout size exceeds u32::MAX")]
    fn test_compact_layout_panics_on_oversized() {
        let layout = Layout::from_size_align(u32::MAX as usize + 1, 8).unwrap();
        CompactLayout::new(layout);
    }

    #[test_log::test]
    fn test_alloc_returns_non_null_chunk() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(64, 8).unwrap();
        let chunk = alloc.alloc(layout);
        assert!(
            chunk.is_some(),
            "alloc should succeed when enough space is available"
        );
        let chunk = chunk.expect("alloc returned None unexpectedly");
        assert!(
            !chunk.get_pinned_slice().is_empty(),
            "allocated chunk should not be empty"
        );
    }

    #[test_log::test]
    fn test_alloc_beyond_capacity_returns_none() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(8192, 8).unwrap();
        let chunk = alloc.alloc(layout);
        assert!(chunk.is_none(), "alloc should fail when not enough space");
    }

    #[test_log::test]
    fn test_new_with_too_small_region_returns_error() {
        let result = Allocator::new(BoxedRawSlice::new(64), IoRequirements::default());
        assert!(
            result.is_err(),
            "new should fail when region is too small for bookkeeping"
        );
    }

    #[test_log::test]
    fn test_alloc_chunk_has_correct_size() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(128, 8).unwrap();
        let chunk = alloc.alloc(layout).expect("alloc should succeed");
        assert_eq!(
            chunk.get_pinned_slice().len(),
            128,
            "allocated chunk should have requested size"
        );
    }

    #[test_log::test]
    fn test_drop_chunk_frees_memory() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(512, 8).unwrap();

        {
            let _chunk = alloc.alloc(layout).expect("first alloc should succeed");
            // chunk is dropped here
        }

        // After dropping, we should be able to allocate again
        let chunk2 = alloc.alloc(layout);
        assert!(
            chunk2.is_some(),
            "should be able to allocate after previous chunk is dropped"
        );
    }

    #[test_log::test]
    fn test_cloned_allocator_shares_pool() {
        let alloc = make_allocator(4096);
        let alloc2 = alloc.clone();

        let layout = Layout::from_size_align(512, 8).unwrap();
        let chunk1 = alloc.alloc(layout).expect("first alloc should succeed");
        // Pool is now mostly used; try to alloc from clone — may or may not succeed
        // but the key thing is both share the same underlying memory
        let ptr1 = chunk1.get_pinned_slice().as_ptr().addr();

        // Allocating from the clone should fail or give different address
        let chunk2 = alloc2.alloc(layout);
        if let Some(chunk2) = chunk2 {
            let ptr2 = chunk2.get_pinned_slice().as_ptr().addr();
            assert_ne!(ptr1, ptr2, "two allocations should not overlap");
        }
    }

    #[test_log::test]
    fn test_multiple_allocations_non_overlapping() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(64, 8).unwrap();

        let c1 = alloc.alloc(layout).expect("first alloc should succeed");
        let c2 = alloc.alloc(layout).expect("second alloc should succeed");

        let start1 = c1.get_pinned_slice().as_ptr().addr();
        let end1 = start1 + 64;
        let start2 = c2.get_pinned_slice().as_ptr().addr();

        // No overlap
        assert!(
            start2 >= end1 || start2 + 64 <= start1,
            "allocations should not overlap"
        );
    }

    #[test_log::test]
    fn test_allocated_chunk_get_pinned_slice_mut() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(64, 8).unwrap();
        let mut chunk = alloc.alloc(layout).expect("alloc should succeed");
        let pin_slice = chunk.get_pinned_slice_mut();
        assert_eq!(
            pin_slice.len(),
            64,
            "mutable pinned slice length should be 64"
        );
    }

    #[test_log::test]
    fn test_allocated_chunk_empty_chunk() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(64, 8).unwrap();
        let chunk = alloc.alloc(layout).expect("alloc should succeed");
        let empty = chunk.empty_chunk();
        assert_eq!(
            empty.get_pinned_slice().len(),
            0,
            "empty chunk should have length 0"
        );
    }

    #[test_log::test]
    fn test_allocated_chunk_fmt_pointer() {
        let alloc = make_allocator(4096);
        let layout = Layout::from_size_align(64, 8).unwrap();
        let chunk = alloc.alloc(layout).expect("alloc should succeed");
        let s = format!("{chunk:p}");
        assert!(!s.is_empty(), "pointer format output should not be empty");
    }

    #[test_log::test]
    fn test_alloc_with_large_alignment() {
        let alloc = make_allocator(4096);
        // Allocate with 512-byte alignment
        let layout = Layout::from_size_align(128, 512).unwrap();
        let chunk = alloc
            .alloc(layout)
            .expect("alloc should return an aligned chunk");
        assert_eq!(
            chunk.get_pinned_slice().as_ptr().addr() % 512,
            0,
            "chunk pointer should be 512-byte aligned"
        );
    }
}
