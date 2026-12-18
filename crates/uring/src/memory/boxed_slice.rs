//! Heap-allocated raw slice types that implement [`StableRawSlice`].
//!
//! This module provides two complementary types:
//!
//! - [`BoxedRawSlice`]: the *owning* allocation — a `Pin<Box<PinnedRawSlice>>` wrapper that
//!   guarantees the heap memory will never move.
//! - [`BorrowedRawSlice`]: a *non-owning* view into a subrange of some parent slice, obtained
//!   by splitting a [`BoxedRawSlice`] (or another [`BorrowedRawSlice`]) via
//!   [`SplittableRawSlice::chunk`].
//!
//! Both types implement [`StableRawSlice`] so they can be used interchangeably wherever stable
//! memory is required, e.g. as backing storage for a [`super::cursor::Cursor`] or as a
//! source for a [`super::provided_buffer::Group`].
//!
//! [`IntoStableRawSlice`] is implemented for the common heap types (`Vec<u8>`,
//! `Vec<MaybeUninit<u8>>`, `Box<[u8]>`, `Box<[MaybeUninit<u8>]>`) so that they can all be
//! converted into a [`BoxedRawSlice`] cheaply.

use std::{alloc::Layout, fmt, mem::MaybeUninit, pin::Pin, ptr::NonNull};

use crate::{
    memory::{
        IntoStableRawSlice, PinnedRawSlice, SplittableRawSlice, StableRawSlice,
        provided_buffer::ProvidedChunk,
    },
    op::ProvidedBufferSource,
    prelude::Cursor,
};

/// Owning heap-allocated raw slice that is pinned to prevent the memory from moving.
///
/// This type is a thin `#[repr(transparent)]` wrapper around `Pin<Box<PinnedRawSlice>>`.
/// Pinning ensures that the underlying heap allocation cannot be moved, which satisfies the
/// contract of [`StableRawSlice`]: pointers into the slice remain valid for the entire
/// lifetime of the box.
///
/// [`BoxedRawSlice`] is the canonical way to allocate owned raw memory in `rivio-uring`.
/// It can be split into non-overlapping [`BorrowedRawSlice`] sub-views via
/// [`SplittableRawSlice::chunk`].
///
/// The common heap types (`Vec<u8>`, `Vec<MaybeUninit<u8>>`, `Box<[u8]>`,
/// `Box<[MaybeUninit<u8>]>`) implement [`IntoStableRawSlice`] and convert into this type.
#[derive(Debug, derive_more::Deref)]
#[repr(transparent)]
pub struct BoxedRawSlice(Pin<Box<PinnedRawSlice>>);

impl fmt::Pointer for BoxedRawSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&*self.0, f)
    }
}

impl BoxedRawSlice {
    /// Allocates a new raw slice of `len` uninitialized bytes on the heap.
    #[inline]
    pub fn new(len: usize) -> Self {
        Self(PinnedRawSlice::wrap_box(Box::new_uninit_slice(len)))
    }

    /// Pins an already boxed slice, taking ownership of the allocation.
    ///
    /// The box is consumed and wrapped in a [`PinnedRawSlice`], preventing the memory
    /// from ever moving again.
    #[inline]
    pub fn pin(inner: Box<[MaybeUninit<u8>]>) -> Self {
        Self(PinnedRawSlice::wrap_box(inner))
    }

    /// Consumes this slice and returns a `Vec<u8>` containing the first `len` bytes.
    ///
    /// This is a zero-copy operation: the underlying heap allocation is reused directly.
    ///
    /// # Safety
    ///
    /// The caller must ensure that all bytes in `0..len` have been initialized
    /// (e.g. by a completed `io_uring` read operation).
    pub unsafe fn into_vec(self, len: usize) -> Vec<u8> {
        // SAFETY: We own the Pin and will not use the pinned reference again.
        let boxed: Box<PinnedRawSlice> = unsafe { Pin::into_inner_unchecked(self.0) };
        // SAFETY: PinnedRawSlice is #[repr(transparent)] over [MaybeUninit<u8>],
        // so Box<PinnedRawSlice> has the same layout as Box<[MaybeUninit<u8>]>.
        // Box::from_raw reclaims the allocation that Box::into_raw released.
        let boxed_uninit: Box<[MaybeUninit<u8>]> =
            unsafe { Box::from_raw(Box::into_raw(boxed) as *mut [MaybeUninit<u8>]) };
        // SAFETY: The caller guarantees bytes [0..len] are initialized.
        // We truncate to `len` below so only [0..len] needs to be valid.
        let boxed_init: Box<[u8]> =
            unsafe { Box::from_raw(Box::into_raw(boxed_uninit) as *mut [u8]) };
        let mut vec = boxed_init.into_vec();
        vec.truncate(len);
        vec
    }
}

// SAFETY: Box contents never move
unsafe impl StableRawSlice for BoxedRawSlice {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        &self.0
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        self.0.as_mut()
    }
}

impl IntoStableRawSlice for Box<[MaybeUninit<u8>]> {
    type StableRawSlice = BoxedRawSlice;

    #[inline]
    fn into_stable_raw_slice(self) -> Self::StableRawSlice {
        BoxedRawSlice::pin(self)
    }
}

impl IntoStableRawSlice for Box<[u8]> {
    type StableRawSlice = BoxedRawSlice;

    #[inline]
    fn into_stable_raw_slice(self) -> Self::StableRawSlice {
        // SAFETY: Casting from `u8` to `MaybeUninit<u8>` is safe because all bytes
        // are actually initialized. Also casting from one boxed slice to another is fine
        // as long as the elements have equal layouts.
        unsafe { Box::from_raw(Box::into_raw(self) as *mut [MaybeUninit<u8>]) }
            .into_stable_raw_slice()
    }
}

impl IntoStableRawSlice for Vec<MaybeUninit<u8>> {
    type StableRawSlice = BoxedRawSlice;

    #[inline]
    fn into_stable_raw_slice(self) -> Self::StableRawSlice {
        self.into_boxed_slice().into_stable_raw_slice()
    }
}

impl IntoStableRawSlice for Vec<u8> {
    type StableRawSlice = BoxedRawSlice;

    #[inline]
    fn into_stable_raw_slice(self) -> Self::StableRawSlice {
        self.into_boxed_slice().into_stable_raw_slice()
    }
}

/// # Safety
///
/// Same safety requirements as [`SplittableRawSlice::chunk`].
#[allow(clippy::needless_pass_by_value)]
unsafe fn chunk_impl(
    full: Pin<&mut PinnedRawSlice>,
    slice: NonNull<PinnedRawSlice>,
) -> BorrowedRawSlice {
    let start = full.as_ptr().addr();
    let end = start + full.len();
    let slice_start = slice.addr().get();
    // TODO: replace with std::ptr::metadata once stable
    let slice_end = slice_start + ptr_meta::metadata(PinnedRawSlice::unwrap_ptr(slice).as_ptr());
    debug_assert!(
        slice_start >= start && slice_end <= end,
        "slice passed to `BoxedRawSlice::chunk` is not part of the owned slice"
    );
    // SAFETY: The caller must ensure that this slice is valid
    unsafe { BorrowedRawSlice::new(slice) }
}

/// Splits the owned allocation into non-owning [`BorrowedRawSlice`] sub-views.
///
/// Callers are responsible for ensuring that no two chunks overlap at the same time.
/// See [`SplittableRawSlice::chunk`] for the full safety contract.
impl SplittableRawSlice for BoxedRawSlice {
    type Chunk = BorrowedRawSlice;

    #[inline]
    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        // SAFETY: Safety requirements are propagated to the caller
        unsafe { chunk_impl(self.get_pinned_slice_mut(), slice) }
    }

    #[inline]
    fn empty_chunk(&self) -> Self::Chunk {
        BorrowedRawSlice::EMPTY
    }
}

impl ProvidedBufferSource for BoxedRawSlice {
    type Buffer = Cursor<ProvidedChunk<Self>>;
    type Metadata = ();

    #[inline]
    fn chunk_into_buffer(&mut self, chunk: ProvidedChunk<Self>) -> Self::Buffer {
        Cursor::new(chunk)
    }
}

/// Non-owning view into a subrange of a parent raw slice.
///
/// A [`BorrowedRawSlice`] is created by splitting a [`BoxedRawSlice`] (or another
/// [`BorrowedRawSlice`]) via [`SplittableRawSlice::chunk`]. Despite holding no lifetime
/// parameter, it only *borrows* the backing memory — the caller must ensure the parent
/// allocation outlives this value.
///
/// The constant [`BorrowedRawSlice::EMPTY`] provides a zero-length sentinel that is safe
/// to construct in a `const` context without referencing any real allocation.
#[derive(Debug)]
pub struct BorrowedRawSlice {
    slice: NonNull<PinnedRawSlice>,
}

impl fmt::Pointer for BorrowedRawSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Cast to `*mut u8` to get rid of metadata and print only the address
        fmt::Pointer::fmt(&self.slice.as_ptr().cast::<u8>(), f)
    }
}

impl BorrowedRawSlice {
    /// An empty raw slice.
    pub const EMPTY: Self = const {
        Self {
            // SAFETY: A pointer created from a reference is never null.
            // We cannot use `Into::into` here because it is unstable in const context.
            slice: PinnedRawSlice::wrap_ptr(unsafe {
                NonNull::new_unchecked(std::ptr::from_mut(&mut []))
            }),
        }
    };

    /// Create an empty raw slice with a properly aligned danling pointer.
    ///
    /// # Panics
    ///
    /// This method panics if alignment is not a power of two.
    // TODO: Use expect() once available in const context and remove allow below
    #[allow(clippy::manual_let_else)]
    pub const fn empty_with_align(align: usize) -> Self {
        let layout = match Layout::from_size_align(0, align) {
            Ok(layout) => layout,
            Err(_) => panic!("align is no power of two"),
        };
        // SAFETY: `layout.dangling_ptr()` is already non-null, so the slice pointer is as well
        let slice = unsafe {
            NonNull::new_unchecked(std::ptr::slice_from_raw_parts_mut(
                layout.dangling_ptr().as_ptr(),
                0,
            ) as *mut [std::mem::MaybeUninit<u8>])
        };
        Self {
            slice: PinnedRawSlice::wrap_ptr(slice),
        }
    }

    /// Creates a new borrowed raw slice using the given slice.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the slice is valid as long as the returned object exists.
    pub unsafe fn new(slice: NonNull<PinnedRawSlice>) -> Self {
        Self { slice }
    }
}

// SAFETY: The underlying slice is never moved nor replaced
unsafe impl StableRawSlice for BorrowedRawSlice {
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        // SAFETY: `BoxedRawSlice` guarantees that the slice stays valid
        unsafe { self.slice.as_ref() }
    }

    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        // SAFETY: `BoxedRawSlice` guarantees that the slice stays valid and does not move
        unsafe { Pin::new_unchecked(self.slice.as_mut()) }
    }
}

/// Allows splitting a borrowed view further into smaller non-owning sub-views.
///
/// Splitting a [`BorrowedRawSlice`] produces another [`BorrowedRawSlice`] with the same
/// semantics — both still borrow from the same original parent allocation.
impl SplittableRawSlice for BorrowedRawSlice {
    type Chunk = Self;

    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        // SAFETY: Safety requirements are propagated to the caller
        // This slice is already borrowed, so splitting it further only creates
        // smaller borrows with the same semantics.
        unsafe { chunk_impl(self.get_pinned_slice_mut(), slice) }
    }

    fn empty_chunk(&self) -> Self::Chunk {
        BorrowedRawSlice::EMPTY
    }
}

impl ProvidedBufferSource for BorrowedRawSlice {
    type Buffer = Cursor<ProvidedChunk<Self>>;
    type Metadata = ();

    #[inline]
    fn chunk_into_buffer(&mut self, chunk: ProvidedChunk<Self>) -> Self::Buffer {
        Cursor::new(chunk)
    }
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;

    use crate::memory::provided_buffer::Group;

    use super::*;

    #[test_log::test]
    fn test_new() {
        let mut boxed = BoxedRawSlice::new(42);
        assert_eq!(boxed.get_pinned_slice().len(), 42);
        assert_eq!(boxed.get_pinned_slice_mut().len(), 42);
        assert_eq!(
            boxed.get_pinned_slice().as_ptr(),
            boxed.get_pinned_slice_mut().as_ptr()
        );
    }

    #[test_log::test]
    fn test_pin() {
        let vec = vec![MaybeUninit::uninit(); 32];
        let addr = vec.as_ptr();
        let mut boxed = BoxedRawSlice::pin(vec.into_boxed_slice());
        assert_eq!(addr, boxed.as_ptr());
        assert_eq!(boxed.get_pinned_slice().len(), 32);
        assert_eq!(boxed.get_pinned_slice_mut().len(), 32);
        assert_eq!(
            boxed.get_pinned_slice().as_ptr(),
            boxed.get_pinned_slice_mut().as_ptr()
        );
    }

    #[test_log::test]
    fn test_fmt_pointer() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let boxed = vec.into_stable_raw_slice();
        assert_eq!(format!("{addr:p}"), format!("{boxed:p}"));
    }

    #[rstest::rstest]
    #[case::box_maybe_uninit_u8(vec![MaybeUninit::uninit(); 16].into_boxed_slice())]
    #[case::box_u8(vec![0u8; 16].into_boxed_slice())]
    #[case::vec_maybe_uninit_u8(vec![MaybeUninit::uninit(); 16])]
    #[case::vec_u8(vec![0u8; 16])]
    #[test_log::test]
    fn test_read_write(#[case] source: impl IntoStableRawSlice) {
        let mut boxed = source.into_stable_raw_slice();
        let mut pinned_slice = boxed.get_pinned_slice_mut();
        // SAFETY:
        // * We still don't move out of the slice
        // * We only write to the slice, so "unwrapping" `MaybeUninit` is okay
        unsafe {
            let slice = pinned_slice.as_mut().as_raw_slice_mut();
            let write = &mut *(std::ptr::from_mut(slice) as *mut [u8]);
            write[..6].copy_from_slice(b"foobar");
        }

        // SAFETY: We just wrote that many bytes
        let slice = unsafe { pinned_slice.slice(..6) };
        assert_eq!(slice, b"foobar");
    }

    #[rstest::rstest]
    #[case::box_maybe_uninit_u8(vec![MaybeUninit::uninit(); 16].into_boxed_slice())]
    #[case::box_u8(vec![0u8; 16].into_boxed_slice())]
    #[case::vec_maybe_uninit_u8(vec![MaybeUninit::uninit(); 16])]
    #[case::vec_u8(vec![0u8; 16])]
    #[test_log::test]
    fn test_into_provided_buffer_read_write(
        #[case] source: impl IntoStableRawSlice<StableRawSlice = BoxedRawSlice>,
    ) {
        let group = Group::new(source, 16, 0);
        group.mark_all_as_provided();
        let chunk = group.pop(0);
        let mut buffer = group.chunk_into_buffer(chunk);
        buffer.put(&b"foobar"[..]);
        assert_eq!(buffer.as_ref(), b"foobar");
    }

    #[test_log::test]
    fn test_splittable() {
        let mut boxed = vec![0u8; 16].into_stable_raw_slice();

        let slice0 = boxed
            .get_pinned_slice_mut()
            .subslice_mut(0..8)
            .as_non_null();
        // SAFETY: The box is kept alive and we only create this chunk once
        let chunk0 = unsafe { boxed.chunk(slice0) };
        assert!(std::ptr::addr_eq(
            boxed.get_pinned_slice().as_ptr(),
            chunk0.get_pinned_slice().as_ptr()
        ));

        let slice1 = boxed
            .get_pinned_slice_mut()
            .subslice_mut(8..16)
            .as_non_null();
        // SAFETY: The box is kept alive and we only create this chunk once
        let chunk1 = unsafe { boxed.chunk(slice1) };
        assert!(std::ptr::addr_eq(
            // SAFETY: Within range
            unsafe { boxed.get_pinned_slice().as_ptr().byte_add(8) },
            chunk1.get_pinned_slice().as_ptr()
        ));
    }

    #[test_log::test]
    #[should_panic(
        expected = "slice passed to `BoxedRawSlice::chunk` is not part of the owned slice"
    )]
    fn test_chunk_out_of_bounds() {
        let mut boxed = vec![0u8; 16].into_stable_raw_slice();
        let full = boxed.get_pinned_slice_mut().as_non_null();
        // SAFETY: This is intentionally wrong
        let invalid = unsafe { full.byte_add(1) };
        // SAFETY: The box is kept alive and we only create this chunk once
        let _ = unsafe { boxed.chunk(invalid) };
    }

    #[test_log::test]
    fn test_empty_chunk() {
        let boxed = vec![0u8; 16].into_stable_raw_slice();
        let chunk = boxed.empty_chunk();
        assert!(chunk.get_pinned_slice().is_empty());
    }

    #[test_log::test]
    fn test_borrowed_fmt_pointer() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let mut boxed = vec.into_stable_raw_slice();
        // SAFETY: The box is kept alive and we only create this chunk once
        let chunk = unsafe { boxed.full_chunk() };
        assert_eq!(format!("{addr:p}"), format!("{chunk:p}"));
    }

    #[test_log::test]
    fn test_borrowed_split_again() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let mut boxed = vec.into_stable_raw_slice();
        // SAFETY: The box is kept alive and we only create this chunk once
        let mut chunk = unsafe { boxed.full_chunk() };
        // SAFETY: The parent chunk is kept alive and we only create this chunk once
        let subchunk = unsafe { chunk.full_chunk() };
        assert_eq!(addr, subchunk.get_pinned_slice().as_ptr().cast());
        assert_eq!(subchunk.get_pinned_slice().len(), 32);
    }

    #[test_log::test]
    fn test_borrowed_empty_chunk() {
        let mut boxed = vec![0u8; 16].into_stable_raw_slice();
        // SAFETY: The box is kept alive and we only create this chunk once
        let chunk = unsafe { boxed.full_chunk() };
        let subchunk = chunk.empty_chunk();
        assert!(subchunk.get_pinned_slice().is_empty());
    }

    #[test_log::test]
    fn test_borrowed_empty_with_align() {
        let chunk = BorrowedRawSlice::empty_with_align(16);
        assert!(
            chunk.get_pinned_slice().as_ptr().addr().is_multiple_of(16),
            "empty chunk slice is not aligned"
        );
    }

    #[rstest::rstest]
    #[case::box_maybe_uninit_u8(vec![MaybeUninit::uninit(); 16].into_boxed_slice())]
    #[case::box_u8(vec![0u8; 16].into_boxed_slice())]
    #[case::vec_maybe_uninit_u8(vec![MaybeUninit::uninit(); 16])]
    #[case::vec_u8(vec![0u8; 16])]
    #[test_log::test]
    fn test_borrowed_into_provided_buffer_read_write(
        #[case] source: impl IntoStableRawSlice<StableRawSlice = BoxedRawSlice>,
    ) {
        let mut source = source.into_stable_raw_slice();
        // SAFETY: The box is kept alive and we only create this chunk once
        let chunk = unsafe { source.full_chunk() };
        let group = Group::new(chunk, 16, 0);
        group.mark_all_as_provided();
        let chunk = group.pop(0);
        let mut buffer = group.chunk_into_buffer(chunk);
        buffer.put(&b"foobar"[..]);
        assert_eq!(buffer.as_ref(), b"foobar");
    }

    #[test_log::test]
    fn test_into_vec_returns_initialized_bytes() {
        let data = b"hello world";
        let boxed = data.to_vec().into_stable_raw_slice();

        // SAFETY: The Vec was fully initialized before conversion.
        let vec = unsafe { boxed.into_vec(data.len()) };
        assert_eq!(vec, data, "into_vec should return the initialized bytes");
    }

    #[test_log::test]
    fn test_into_vec_truncates_to_len() {
        let data = vec![0xABu8; 64];
        let boxed = data.into_stable_raw_slice();

        // SAFETY: All 64 bytes are initialized; we request only 10.
        let vec = unsafe { boxed.into_vec(10) };
        assert_eq!(vec.len(), 10, "vec should be truncated to requested len");
        assert_eq!(vec, vec![0xAB; 10]);
    }
}
