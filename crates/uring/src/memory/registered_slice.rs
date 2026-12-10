//! Kernel-registered raw slice types for fixed-buffer I/O.
//!
//! `io_uring` supports *registered buffers*: a set of memory regions that are pre-pinned with the
//! kernel. When an operation uses a registered buffer instead of a regular one, the kernel can
//! skip the per-operation page table walk and use the pre-mapped physical pages directly. This
//! can meaningfully reduce latency for I/O-intensive workloads.
//!
//! This module provides:
//!
//! - [`Registered`]: a trait for types that carry an optional kernel buffer index.
//! - [`RegisteredSlice<S>`]: wraps any [`StableRawSlice`] `S` with a kernel buffer registration
//!   index, making the full slice available as a fixed buffer.
//! - [`RegisteredChunk<C>`]: preserves the registration index when a [`RegisteredSlice`] is split
//!   into smaller chunks via [`SplittableRawSlice`].

use std::{fmt, pin::Pin, ptr::NonNull};

use crate::{
    memory::{
        IntoStableRawSlice, PinnedRawSlice, SplittableRawSlice, StableRawSlice,
        provided_buffer::ProvidedChunk,
    },
    op::ProvidedBufferSource,
    prelude::Cursor,
};

/// Trait implemented by (potentially) registered slices of raw memory.
///
/// A type implementing this trait may or may not have been registered with the kernel as a
/// fixed buffer. When an index is present, `io_uring` operations can use the
/// `IORING_OP_READ_FIXED` / `IORING_OP_WRITE_FIXED` opcodes to skip per-operation
/// memory pinning, reducing overhead.
///
/// Implementations are free to decide at runtime if an index is present or not.
pub trait Registered {
    /// Returns the kernel-assigned fixed buffer index, or `None` if this memory region has
    /// not been registered.
    ///
    /// The index corresponds to the position in the buffer table passed to
    /// `io_uring_register(IORING_REGISTER_BUFFERS)`.
    fn index(&self) -> Option<i32>;
}

impl<T: Registered + ?Sized> Registered for &T {
    #[inline]
    fn index(&self) -> Option<i32> {
        (**self).index()
    }
}

impl<T: Registered + ?Sized> Registered for &mut T {
    #[inline]
    fn index(&self) -> Option<i32> {
        (**self).index()
    }
}

/// Wrapper around a raw memory slice that has been registered with the kernel as a fixed buffer.
///
/// `RegisteredSlice<S>` pairs any [`StableRawSlice`] `S` with the index assigned by the kernel
/// when the buffer was registered via `io_uring_register`. The index is propagated through all
/// split operations so that every [`RegisteredChunk`] derived from this slice also carries the
/// same index.
///
/// This type is typically not constructed directly; instead, it is created by the executor when
/// registering I/O memory, and then handed to callers that need fixed-buffer I/O.
#[derive(Debug)]
pub struct RegisteredSlice<S> {
    slice: S,
    index: i32,
}

impl<S> fmt::Pointer for RegisteredSlice<S>
where
    S: fmt::Pointer,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.slice, f)
    }
}

impl<S> RegisteredSlice<S> {
    /// Creates a new registered slice from an already-stable buffer and a kernel buffer index.
    ///
    /// The `index` must be the position of this buffer in the fixed buffer table that was
    /// registered with `io_uring_register(IORING_REGISTER_BUFFERS)`.
    #[inline]
    pub fn new(slice: S, index: i32) -> Self {
        Self { slice, index }
    }
}

impl<S: StableRawSlice> RegisteredSlice<S> {
    /// Creates a new registered slice from a raw memory slice and a kernel buffer index.
    ///
    /// The slice is first converted to its stable representation via [`IntoStableRawSlice`],
    /// then paired with the given `index`.
    #[inline]
    pub fn new_raw(slice: impl IntoStableRawSlice<StableRawSlice = S>, index: i32) -> Self {
        Self {
            slice: slice.into_stable_raw_slice(),
            index,
        }
    }
}

impl<S> Registered for RegisteredSlice<S> {
    #[inline]
    fn index(&self) -> Option<i32> {
        Some(self.index)
    }
}

// SAFETY: We rely on `B: StableRawSlice` as we only forward calls
unsafe impl<S: StableRawSlice> StableRawSlice for RegisteredSlice<S> {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        self.slice.get_pinned_slice()
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        self.slice.get_pinned_slice_mut()
    }
}

impl<S: SplittableRawSlice> SplittableRawSlice for RegisteredSlice<S> {
    type Chunk = RegisteredChunk<S::Chunk>;

    #[inline]
    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        RegisteredChunk {
            // SAFETY: Safety requirements are propagated to the caller
            chunk: unsafe { self.slice.chunk(slice) },
            index: self.index,
        }
    }

    #[inline]
    fn empty_chunk(&self) -> Self::Chunk {
        RegisteredChunk {
            chunk: self.slice.empty_chunk(),
            index: self.index,
        }
    }
}

impl<S: SplittableRawSlice> ProvidedBufferSource for RegisteredSlice<S> {
    type Buffer = Cursor<ProvidedChunk<Self>>;
    type Metadata = ();

    #[inline]
    fn chunk_into_buffer(&mut self, chunk: ProvidedChunk<Self>) -> Self::Buffer {
        Cursor::new(chunk)
    }
}

/// A chunk derived from a [`RegisteredSlice`] that preserves the kernel buffer index.
///
/// When a [`RegisteredSlice`] is split via [`SplittableRawSlice::chunk`], each sub-slice is
/// wrapped in a `RegisteredChunk` so that the fixed-buffer index is not lost. This allows
/// `io_uring` operations on the sub-slice to still use the fixed-buffer path.
///
/// `RegisteredChunk` itself implements [`SplittableRawSlice`], so it can be split further,
/// and each resulting sub-chunk will carry the same index.
#[derive(Debug)]
pub struct RegisteredChunk<C> {
    chunk: C,
    index: i32,
}

impl<C> fmt::Pointer for RegisteredChunk<C>
where
    C: fmt::Pointer,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.chunk, f)
    }
}

impl<C> Registered for RegisteredChunk<C> {
    #[inline]
    fn index(&self) -> Option<i32> {
        Some(self.index)
    }
}

// SAFETY: We rely on `C: StableRawSlice` as we only forward calls
unsafe impl<C: StableRawSlice> StableRawSlice for RegisteredChunk<C> {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        self.chunk.get_pinned_slice()
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        self.chunk.get_pinned_slice_mut()
    }
}

impl<C: SplittableRawSlice> SplittableRawSlice for RegisteredChunk<C> {
    type Chunk = RegisteredChunk<C::Chunk>;

    #[inline]
    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk {
        // SAFETY: Safety requirements are propagated to the caller
        let chunk = unsafe { self.chunk.chunk(slice) };
        RegisteredChunk {
            chunk,
            index: self.index,
        }
    }

    #[inline]
    fn empty_chunk(&self) -> Self::Chunk {
        let chunk = self.chunk.empty_chunk();
        RegisteredChunk {
            chunk,
            index: self.index,
        }
    }
}

impl<C: SplittableRawSlice> ProvidedBufferSource for RegisteredChunk<C> {
    type Buffer = Cursor<ProvidedChunk<Self>>;
    type Metadata = ();

    #[inline]
    fn chunk_into_buffer(&mut self, chunk: ProvidedChunk<Self>) -> Self::Buffer {
        Cursor::new(chunk)
    }
}

#[cfg(test)]
mod tests {
    use bytes::{Buf, BufMut};

    use crate::memory::provided_buffer::Group;

    use super::*;

    #[test_log::test]
    fn test_new_returns_index() {
        let slice = RegisteredSlice::new(b"foo", 1);
        assert_eq!(
            slice.index(),
            Some(1),
            "index should match the value passed to new"
        );
    }

    #[test_log::test]
    fn test_new_raw_stores_index_and_size() {
        let mut slice = RegisteredSlice::new_raw(vec![0u8; 8], 3);
        assert_eq!(
            slice.index(),
            Some(3),
            "index should match the value passed to new_raw"
        );
        assert_eq!(
            slice.get_pinned_slice().len(),
            8,
            "slice length should match the underlying allocation"
        );
        assert_eq!(
            slice.get_pinned_slice_mut().len(),
            8,
            "mutable pinned slice should report the same length"
        );
        assert_eq!(
            slice.get_pinned_slice().as_ptr(),
            slice.get_pinned_slice_mut().as_ptr(),
            "immutable and mutable pinned slices should point to the same memory"
        );
    }

    #[test_log::test]
    fn test_index_propagates_through_references() {
        let slice = RegisteredSlice::new(b"foo", 5);
        assert_eq!(
            (&&slice).index(),
            Some(5),
            "index should propagate through shared references"
        );
        let mut slice = RegisteredSlice::new(b"bar", 7);
        assert_eq!(
            (&&mut slice).index(),
            Some(7),
            "index should propagate through mutable references"
        );
    }

    #[test_log::test]
    fn test_pointer_format_shows_slice_start() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let registered = RegisteredSlice::new_raw(vec, 3);
        assert_eq!(
            format!("{addr:p}"),
            format!("{registered:p}"),
            "pointer format should show the start of the underlying allocation"
        );
    }

    #[test_log::test]
    fn test_read_write_raw_memory() {
        let mut registered = RegisteredSlice::new_raw(vec![0u8; 16], 5);
        let mut pinned_slice = registered.get_pinned_slice_mut();
        // SAFETY: We only write to the slice and immediately read it back
        unsafe {
            let slice = pinned_slice.as_mut().as_raw_slice_mut();
            let write = &mut *(std::ptr::from_mut(slice) as *mut [u8]);
            write[..6].copy_from_slice(b"foobar");
        }
        // SAFETY: We just wrote that many bytes
        let slice = unsafe { pinned_slice.slice(..6) };
        assert_eq!(
            slice, b"foobar",
            "data written into the raw slice should be readable back"
        );
    }

    #[test_log::test]
    fn test_into_provided_buffer_write_and_read() {
        let registered = RegisteredSlice::new_raw(vec![0u8; 16], 5);
        let group = Group::new(registered, 16, 0);
        group.mark_all_as_provided();
        let chunk = group.pop(0);
        let mut buffer = group.chunk_into_buffer(chunk);
        buffer.put(&b"foobar"[..]);
        assert_eq!(
            buffer.as_ref(),
            b"foobar",
            "data written into a provided buffer should be readable back"
        );
    }

    #[test_log::test]
    fn test_split_into_chunks_preserves_index() {
        let mut registered = RegisteredSlice::new_raw(vec![0u8; 16], 5);
        let addr = registered.get_pinned_slice().as_ptr();

        let slice0 = registered
            .get_pinned_slice_mut()
            .subslice_mut(0..8)
            .as_non_null();
        // SAFETY: The source is kept alive and we only create this chunk once
        let chunk0 = unsafe { registered.chunk(slice0) };
        assert!(
            std::ptr::addr_eq(addr, chunk0.get_pinned_slice().as_ptr()),
            "first chunk should start at the beginning of the slice"
        );
        assert_eq!(
            chunk0.index(),
            Some(5),
            "first chunk should carry the registered index"
        );

        let slice1 = registered
            .get_pinned_slice_mut()
            .subslice_mut(8..16)
            .as_non_null();
        // SAFETY: The source is kept alive and we only create this chunk once
        let chunk1 = unsafe { registered.chunk(slice1) };
        // SAFETY: addr points to the start of a 16-byte allocation; adding 8 is within bounds
        let addr8 = unsafe { addr.byte_add(8) };
        assert!(
            std::ptr::addr_eq(addr8, chunk1.get_pinned_slice().as_ptr()),
            "second chunk should start 8 bytes into the slice"
        );
        assert_eq!(
            chunk1.index(),
            Some(5),
            "second chunk should carry the same registered index"
        );
    }

    #[test_log::test]
    fn test_chunk_index_propagates() {
        let mut slice = RegisteredSlice::new_raw(vec![0u8; 8], 2);
        // SAFETY: The slice is kept alive and we only create this chunk once
        let chunk = unsafe { slice.full_chunk() };
        assert_eq!(
            chunk.index(),
            Some(2),
            "chunk should carry the registered buffer index from its parent"
        );
    }

    #[test_log::test]
    fn test_empty_chunk_carries_index() {
        let slice = RegisteredSlice::new_raw(vec![0u8; 8], 4);
        let chunk = slice.empty_chunk();
        assert!(
            chunk.get_pinned_slice().is_empty(),
            "empty chunk should have zero length"
        );
        assert_eq!(
            chunk.index(),
            Some(4),
            "even the empty chunk should carry the registered buffer index"
        );
    }

    #[test_log::test]
    fn test_chunk_pointer_format_shows_slice_start() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let mut slice = RegisteredSlice::new_raw(vec, 2);
        // SAFETY: The slice is kept alive and we only create this chunk once
        let chunk = unsafe { slice.full_chunk() };
        assert_eq!(
            format!("{addr:p}"),
            format!("{chunk:p}"),
            "chunk pointer format should match the start of the underlying allocation"
        );
    }

    #[test_log::test]
    fn test_chunk_can_be_split_further() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let mut slice = RegisteredSlice::new_raw(vec, 2);
        // SAFETY: The slice is kept alive and we only create this chunk once
        let mut chunk = unsafe { slice.full_chunk() };
        // SAFETY: The parent chunk is kept alive and we only create this sub-chunk once
        let subchunk = unsafe { chunk.full_chunk() };
        assert_eq!(
            addr,
            subchunk.get_pinned_slice().as_ptr().cast(),
            "sub-chunk should start at the same address as the parent"
        );
        assert_eq!(
            subchunk.get_pinned_slice().len(),
            32,
            "sub-chunk should span the full slice"
        );
        assert_eq!(
            subchunk.index(),
            Some(2),
            "sub-chunk should carry the registered index"
        );
    }

    #[test_log::test]
    fn test_chunk_empty_chunk_carries_index() {
        let mut slice = RegisteredSlice::new_raw(vec![0u8; 16], 2);
        // SAFETY: The slice is kept alive and we only create this chunk once
        let chunk = unsafe { slice.full_chunk() };
        let empty = chunk.empty_chunk();
        assert!(
            empty.get_pinned_slice().is_empty(),
            "empty sub-chunk should have zero length"
        );
        assert_eq!(
            empty.index(),
            Some(2),
            "empty sub-chunk should carry the registered buffer index"
        );
    }

    #[test_log::test]
    fn test_chunk_into_provided_buffer_write_and_read() {
        let mut slice = RegisteredSlice::new_raw(vec![0u8; 16], 2);
        // SAFETY: The slice is kept alive and we only create this chunk once
        let chunk = unsafe { slice.full_chunk() };
        let group = Group::new(chunk, 16, 0);
        group.mark_all_as_provided();
        let chunk = group.pop(0);
        let mut buffer = group.chunk_into_buffer(chunk);
        buffer.put(&b"foobar"[..]);
        assert_eq!(
            buffer.chunk(),
            b"foobar",
            "data written into a chunk-backed provided buffer should be readable back"
        );
        assert_eq!(
            buffer.remaining(),
            6,
            "remaining bytes should equal the number of bytes written"
        );
    }
}
