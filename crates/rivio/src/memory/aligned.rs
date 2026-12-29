//! Page-aligned memory allocation for direct I/O and kernel-registered buffers.
//!
//! [`Aligned`] wraps a manual heap allocation made with an arbitrary [`Layout`].
//! The primary use case is page-aligned buffers required by:
//!
//! - Direct I/O (`O_DIRECT`), which requires buffers aligned to the block device's
//!   logical sector size (typically the system page size).
//! - `io_uring` buffer registration, which pins memory pages for the duration of
//!   the registration and works best with page-aligned regions.
//!
//! The allocation never moves after construction (`StableRawSlice`), making it
//! safe to pass the raw pointer to the kernel and keep it there.

use std::{
    alloc::{Layout, LayoutError, alloc, dealloc, handle_alloc_error},
    fmt,
    mem::MaybeUninit,
    pin::Pin,
    ptr::NonNull,
};

use rivio_uring::memory::{
    PinnedRawSlice, SplittableRawSlice, StableRawSlice, boxed_slice::BorrowedRawSlice,
};

use crate::utils::PowerOfTwo;

use super::allocator::CompactLayout;

/// A heap allocation with a caller-specified alignment and size.
///
/// The memory is allocated via the global allocator using an explicit [`Layout`]
/// and freed on drop. The slice pointer is stable for the lifetime of the value
/// (`StableRawSlice`), which means it can be passed to the kernel (e.g. via
/// `io_uring` buffer registration) without risk of being moved by the allocator.
///
/// Use [`Aligned::new_page_aligned`] to create a buffer aligned to the system's
/// page size, which is the common requirement for direct I/O and `io_uring`
/// registered buffers.
#[derive(Debug)]
pub struct Aligned {
    ptr: NonNull<MaybeUninit<u8>>,
    layout: CompactLayout,
}

impl fmt::Pointer for Aligned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.ptr, f)
    }
}

impl Aligned {
    /// Creates an empty (zero-size) buffer without allocating.
    ///
    /// The resulting `Aligned` has a length of zero and a dangling (but aligned)
    /// pointer. It can be used anywhere a zero-length I/O buffer is needed.
    pub const fn empty(align: PowerOfTwo) -> Self {
        // SAFETY: ZST with a power-of-two alignment is valid
        let layout = unsafe { Layout::from_size_align_unchecked(0, align.get()) };
        Self {
            ptr: layout.dangling_ptr().cast(),
            layout: CompactLayout::new(layout),
        }
    }

    /// Allocates a new buffer using the given layout.
    ///
    /// This allows users to specify size and alignment of the resulting buffer.
    ///
    /// # Panics
    ///
    /// This function panics if the layout size is zero.
    pub fn new(layout: Layout) -> Self {
        assert!(layout.size() > 0);
        // SAFETY: layout size is larger than zero
        let Some(ptr) = NonNull::new(unsafe { alloc(layout).cast() }) else {
            handle_alloc_error(layout);
        };
        Self {
            ptr,
            layout: CompactLayout::new(layout),
        }
    }

    /// Allocates a new buffer using the given size and the system's page size as alignment.
    ///
    /// # Errors
    ///
    /// This function returns an error if the layout could not be computed.
    pub fn new_page_aligned(size: usize) -> Result<Self, LayoutError> {
        // No need to cache the value, `page_size` already does
        let align = page_size::get();
        let layout = Layout::from_size_align(size, align)?;
        Ok(Self::new(layout))
    }
}

// SAFETY: The slice is allocated on the heap and will never move
unsafe impl StableRawSlice for Aligned {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        // SAFETY: The slice is guaranteed to be valid
        unsafe {
            let slice = NonNull::new_unchecked(std::ptr::slice_from_raw_parts_mut(
                self.ptr.as_ptr(),
                self.layout.size(),
            ));
            PinnedRawSlice::wrap_ptr(slice).as_ref()
        }
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        // SAFETY: The slice is guaranteed to be valid and will not move
        unsafe {
            let slice = NonNull::new_unchecked(std::ptr::slice_from_raw_parts_mut(
                self.ptr.as_ptr(),
                self.layout.size(),
            ));
            Pin::new_unchecked(PinnedRawSlice::wrap_ptr(slice).as_mut())
        }
    }
}

impl SplittableRawSlice for Aligned {
    // Reuse chunk type from `BoxedRawSlice`
    type Chunk = BorrowedRawSlice;

    #[inline]
    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        let full = self.get_pinned_slice_mut();
        let start = full.as_ptr().addr();
        let end = start + full.len();
        let slice_start = slice.addr().get();
        // TODO: replace with std::ptr::metadata once stable
        let slice_end =
            slice_start + ptr_meta::metadata(PinnedRawSlice::unwrap_ptr(slice).as_ptr());
        debug_assert!(
            slice_start >= start && slice_end <= end,
            "slice passed to `BoxedRawSlice::chunk` is not part of the owned slice"
        );
        // SAFETY: The caller must ensure that this slice is valid
        unsafe { BorrowedRawSlice::new(slice) }
    }

    #[inline]
    fn empty_chunk(&self) -> Self::Chunk {
        BorrowedRawSlice::empty_with_align(self.layout.align().get())
    }
}

impl Drop for Aligned {
    fn drop(&mut self) {
        if self.layout.size() > 0 {
            // SAFETY: `ptr` was allocated using `alloc` with a non-zero-size layout.
            unsafe {
                dealloc(self.ptr.as_ptr().cast(), self.layout.into_layout());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::Layout;
    use std::ptr::NonNull;

    use bytes::BufMut;
    use rivio_uring::memory::cursor::Cursor;
    use rivio_uring::memory::{PinnedRawSlice, SplittableRawSlice, StableRawSlice};

    use crate::memory::aligned::Aligned;
    use crate::utils::PowerOfTwo;

    #[test_log::test]
    fn test_alignment_and_size() {
        let size: usize = 13;
        let alignment: usize = 8;

        let aligned = Aligned::new(Layout::from_size_align(size, alignment).unwrap());
        assert_eq!(
            aligned.get_pinned_slice().as_ptr().addr() % alignment,
            0,
            "slice pointer should be aligned to {alignment}"
        );

        let mut cursor = Cursor::new(aligned);
        let chunk = cursor.chunk_mut();
        assert_eq!(
            chunk.as_mut_ptr().addr() % alignment,
            0,
            "cursor chunk pointer should be aligned to {alignment}"
        );
        assert_eq!(chunk.len(), size, "cursor chunk length should equal size");
    }

    #[test_log::test]
    fn test_page_aligned_is_page_aligned() {
        let size: usize = 4096;
        let page_size = page_size::get();
        let aligned = Aligned::new_page_aligned(size).unwrap();
        let ptr = aligned.get_pinned_slice().as_ptr().addr();
        assert_eq!(ptr % page_size, 0, "pointer should be page-aligned");
        assert_eq!(
            aligned.get_pinned_slice().len(),
            size,
            "slice length should equal size"
        );
    }

    #[test_log::test]
    fn test_pointer_is_stable() {
        let aligned = Aligned::new(Layout::from_size_align(64, 8).unwrap());
        let ptr1 = aligned.get_pinned_slice().as_ptr().addr();
        // Access it a second time - pointer must not change
        let ptr2 = aligned.get_pinned_slice().as_ptr().addr();
        assert_eq!(ptr1, ptr2, "pointer should be stable across accesses");
    }

    #[test_log::test]
    fn test_empty_chunk() {
        let aligned = Aligned::new(Layout::from_size_align(64, 8).unwrap());
        let chunk = aligned.empty_chunk();
        assert_eq!(
            chunk.get_pinned_slice().len(),
            0,
            "empty chunk should have length 0"
        );
    }

    #[test_log::test]
    fn test_get_pinned_slice_mut() {
        let mut aligned = Aligned::new(Layout::from_size_align(64, 8).unwrap());
        let pin_slice = aligned.get_pinned_slice_mut();
        assert_eq!(
            pin_slice.len(),
            64,
            "mutable pinned slice length should be 64"
        );
    }

    #[test_log::test]
    fn test_pointer_fmt() {
        let aligned = Aligned::new(Layout::from_size_align(16, 8).unwrap());
        let s = format!("{aligned:p}");
        assert!(!s.is_empty(), "pointer format output should not be empty");
    }

    #[test_log::test]
    fn test_chunk_from_full_slice() {
        let mut aligned = Aligned::new(Layout::from_size_align(64, 8).unwrap());
        // Get a NonNull<PinnedRawSlice> pointing at the full allocation
        let slice_ptr: NonNull<PinnedRawSlice> = {
            let pinned_ref = aligned.get_pinned_slice();
            let raw = std::ptr::from_ref::<PinnedRawSlice>(pinned_ref).cast_mut();
            NonNull::new(raw).unwrap()
        };
        // SAFETY: slice_ptr is a valid sub-slice of aligned
        let chunk = unsafe { aligned.chunk(slice_ptr) };
        assert_eq!(
            chunk.get_pinned_slice().len(),
            64,
            "chunk from full slice should have length 64"
        );
    }

    #[test_log::test]
    fn test_empty_has_zero_length() {
        let aligned = Aligned::empty(PowerOfTwo::new(1).unwrap());
        assert_eq!(
            aligned.get_pinned_slice().len(),
            0,
            "empty Aligned should have zero length"
        );
    }

    #[test_log::test]
    fn test_empty_has_correct_alignment() {
        let aligned = Aligned::empty(PowerOfTwo::new(16).unwrap());
        assert!(
            aligned
                .get_pinned_slice()
                .as_ptr()
                .addr()
                .is_multiple_of(16),
            "empty Aligned should still have proper alignment"
        );
    }

    #[test_log::test]
    fn test_empty_get_pinned_slice_mut() {
        let mut aligned = Aligned::empty(PowerOfTwo::new(1).unwrap());
        let slice = aligned.get_pinned_slice_mut();
        assert_eq!(
            slice.len(),
            0,
            "empty Aligned mutable slice should be zero length"
        );
    }

    #[test_log::test]
    fn test_empty_empty_chunk() {
        let aligned = Aligned::empty(PowerOfTwo::new(16).unwrap());
        let chunk = aligned.empty_chunk();
        assert_eq!(
            chunk.get_pinned_slice().len(),
            0,
            "empty_chunk of empty Aligned should have zero length"
        );
        assert!(
            chunk.get_pinned_slice().as_ptr().addr().is_multiple_of(16),
            "empty_chunk of empty Aligned should have proper alignment"
        );
    }
}
