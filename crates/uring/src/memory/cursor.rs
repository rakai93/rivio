//! Module implementing a cursor type around a slice of raw, potentially uninitialized memory.
//!
//! This module provides the [`Cursor`] struct which wraps a raw slice of memory
//! and keeps track of the initialized and consumed part of it. See its documentation
//! for more details.
//!
//! The [`Cursor`] struct acts as a general purpose *glue* between raw memory as
//! provided by [`StableRawSlice`] and a proper [`Buf`] and [`BufMut`] implementation
//! working with this raw memory.

use std::{
    fmt,
    ops::{Deref, DerefMut},
};

use bytes::{Buf, BufMut, buf::UninitSlice};

use crate::memory::{IntoStableRawSlice, StableRawSlice, registered_slice::Registered};

/// A cursor into a buffer holding maybe uninitialized memory.
///
/// In contrast to [`std::io::Cursor`] which only works with initialized memory
/// and only allows reading from it, this cursor allows buffers to provide uninitialized
/// memory that can be written to and read from.
///
/// In other words, this struct behaves like a simplified [`bytes::BytesMut`] but allows
/// the user to provide a custom buffer object.
///
/// # Layout
///
/// +----------------+---------------------+-----------------------+
/// |                      allocated memory                        |
/// +----------------+---------------------+-----------------------+
/// |<-   ``pos``  ->|<-  ``remaining``  ->|<- ``remaining_mut`` ->|
///
/// When data is written into the buffer, it will be written at the beginning
/// of the ``remaining_mut`` slice. Once written, the ``remaining`` marker is advanced
/// to include the newly written data. This is done via the [`BufMut`] interface.
///
/// When consuming the buffer, data is taken from the beginning of the ``remaining``
/// slice and the ``pos`` marker is advanced to exclude the consumed data.
/// This is done via the [`Buf`] interface.
///
/// # Pointer stability
///
/// This cursor requires the underlying buffer to implement [`StableRawSlice`], which in turn
/// requires the memory allocation to stay in place for the entire lifetime of the buffer and
/// thus the cursor. This means that chunks of memory returned by the cursor's [`Buf::chunk`]
/// or [`BufMut::chunk_mut`] implementations can be safely passed via FFI or via uring operations
/// as long as the respective [`Buf::advance`] or [`BufMut::advance_mut`] functions are not called.
///
/// # Examples
///
/// ```
/// use bytes::{Buf, BufMut};
/// use rivio_uring::memory::cursor::Cursor;
///
/// let vec = vec![0u8; 1024];
/// let mut cursor = Cursor::new(vec);
/// assert_eq!(cursor.remaining_mut(), 1024);
///
/// cursor.put(&b"abc"[..]);
/// assert_eq!(cursor.remaining(), 3);
/// assert_eq!(cursor.remaining_mut(), 1021);
///
/// assert_eq!(cursor.chunk(), b"abc");
/// ```
///
/// A cursor can be constructed efficiently using an uninitialized slice of memory:
///
/// ```
/// use std::mem::MaybeUninit;
/// use bytes::{Buf, BufMut};
/// use rivio_uring::memory::cursor::Cursor;
///
/// let vec = vec![MaybeUninit::<u8>::uninit(); 1024];
/// let mut cursor = Cursor::new(vec);
/// assert_eq!(cursor.remaining_mut(), 1024);
///
/// cursor.put(&b"abc"[..]);
/// assert_eq!(cursor.chunk(), b"abc");
/// ```
pub struct Cursor<B> {
    buffer: B,
    /// Read position — number of bytes already consumed from the front.
    pos: usize,
    /// Total number of initialized bytes from the start of the buffer.
    /// Invariant: `pos <= initialized <= allocated_len`.
    initialized: usize,
}

impl<B: fmt::Pointer> fmt::Debug for Cursor<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[derive(derive_more::Debug)]
        #[debug(bound(T: fmt::Pointer))]
        #[debug("{:p}", &self.0)]
        struct DebugAsPointer<T: ?Sized>(T);

        f.debug_struct("Cursor")
            .field("buffer", &DebugAsPointer(&self.buffer))
            .field("pos", &self.pos)
            .field("initialized", &self.initialized)
            .finish()
    }
}

impl<B: fmt::Pointer> fmt::Pointer for Cursor<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.buffer.fmt(f)
    }
}

impl<B: StableRawSlice> Cursor<B> {
    /// Creates a new cursor by wrapping the given buffer.
    ///
    /// The initial state has `pos = 0` and `initialized = 0`, meaning the full
    /// capacity is available for writing and no bytes are available for reading.
    pub fn new(buffer: impl IntoStableRawSlice<StableRawSlice = B>) -> Self {
        Self {
            buffer: buffer.into_stable_raw_slice(),
            pos: 0,
            initialized: 0,
        }
    }

    /// Creates a cursor treating the first `initialized` bytes as readable.
    ///
    /// Use this when wrapping a buffer that already contains data (e.g. converting
    /// from a `Vec<u8>` whose bytes are initialized up to its length).
    ///
    /// # Panics
    ///
    /// Panics if `initialized` exceeds the buffer's capacity.
    pub fn new_initialized(
        buffer: impl IntoStableRawSlice<StableRawSlice = B>,
        initialized: usize,
    ) -> Self {
        let buffer = buffer.into_stable_raw_slice();
        assert!(
            initialized <= buffer.get_pinned_slice().len(),
            "`Cursor::new_initialized` called with initialized ({initialized}) > capacity ({})",
            buffer.get_pinned_slice().len(),
        );
        Self {
            buffer,
            pos: 0,
            initialized,
        }
    }

    /// Returns a reference to the inner buffer.
    ///
    /// Useful when callers need to inspect properties of the underlying allocation (such as
    /// its registered buffer index via [`Registered::index`]) without consuming the cursor.
    #[inline]
    pub fn get_ref(&self) -> &B {
        &self.buffer
    }

    /// Consumes the cursor and returns the inner buffer.
    ///
    /// The buffer retains whatever data was written into it. Use [`initialized`](Self::initialized)
    /// before calling this method to know how many bytes from the start of the buffer are valid.
    #[inline]
    pub fn into_inner(self) -> B {
        self.buffer
    }

    /// Resets all pointers inside the cursor, effectively forgetting the already written and read parts.
    ///
    /// After this reset, the full capacity can be written again.
    #[inline]
    pub fn reset(&mut self) {
        self.pos = 0;
        self.initialized = 0;
    }

    /// Returns the total length of the underlying allocation.
    ///
    /// This is the maximum number of bytes the cursor can address, regardless of
    /// the current read/write position.
    #[inline]
    pub fn allocated_len(&self) -> usize {
        self.buffer.get_pinned_slice().len()
    }

    /// Returns the current read position (number of bytes consumed via [`Buf::advance`]).
    #[inline]
    pub fn pos(&self) -> usize {
        self.pos
    }

    /// Returns the total number of initialized bytes from the start of the buffer.
    ///
    /// This is always `>= pos()`. The number of unread bytes (`Buf::remaining`) is
    /// `initialized() - pos()`.
    #[inline]
    pub fn initialized(&self) -> usize {
        self.initialized
    }

    /// Sets the read position directly.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `pos <= self.initialized`.
    /// Setting pos beyond initialized would expose uninitialized memory via `chunk()`.
    #[inline]
    pub unsafe fn set_pos(&mut self, pos: usize) {
        self.pos = pos;
    }

    /// Sets the total number of initialized bytes from the start of the buffer.
    ///
    /// # Safety
    ///
    /// The caller must ensure that:
    /// - `initialized <= self.allocated_len()`
    /// - `initialized >= self.pos` (otherwise remaining would underflow)
    /// - All bytes in `[0..initialized]` are actually initialized in the backing memory
    #[inline]
    pub unsafe fn set_initialized(&mut self, initialized: usize) {
        self.initialized = initialized;
    }
}

/// Shortcut to acquire a reference to the currently filled part of this cursor.
///
/// Note that this returns the same data as the [`Buf::chunk`] implementation.
/// Thus, calls to [`Buf::advance`] will also affect the data returned by this [`AsRef::as_ref`].
impl<B: StableRawSlice> AsRef<[u8]> for Cursor<B> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.chunk()
    }
}

/// Shortcut to acquire a mutable reference to the currently filled part of this cursor.
///
/// Note that this returns the same data as the [`Buf::chunk`] implementation, but allows
/// mutating the buffer's contents. Thus, calls to [`Buf::advance`] will also affect the data
/// returned by this [`AsMut::as_mut`].
impl<B: StableRawSlice> AsMut<[u8]> for Cursor<B> {
    #[inline]
    fn as_mut(&mut self) -> &mut [u8] {
        let pinned_slice = self.buffer.get_pinned_slice_mut();
        // SAFETY: Bytes in [pos..initialized] have been written and are initialized.
        unsafe { pinned_slice.slice_mut(self.pos..self.initialized) }
    }
}

/// Shortcut to acquire a reference to the currently filled part of this cursor.
///
/// Note that this returns the same data as the [`Buf::chunk`] implementation.
/// Thus, calls to [`Buf::advance`] will also affect the data returned by this [`AsRef::as_ref`].
impl<B: StableRawSlice> Deref for Cursor<B> {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.chunk()
    }
}

/// Shortcut to acquire a mutable reference to the currently filled part of this cursor.
///
/// Note that this returns the same data as the [`Buf::chunk`] implementation, but allows
/// mutating the buffer's contents. Thus, calls to [`Buf::advance`] will also affect the data
/// returned by this [`AsMut::as_mut`].
impl<B: StableRawSlice> DerefMut for Cursor<B> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        let pinned_slice = self.buffer.get_pinned_slice_mut();
        // SAFETY: Bytes in [pos..initialized] have been written and are initialized.
        unsafe { pinned_slice.slice_mut(self.pos..self.initialized) }
    }
}

impl<B: StableRawSlice> Buf for Cursor<B> {
    #[inline]
    fn remaining(&self) -> usize {
        self.initialized - self.pos
    }

    #[inline]
    fn chunk(&self) -> &[u8] {
        let pinned_slice = self.buffer.get_pinned_slice();
        // SAFETY: Bytes in [pos..initialized] have been written and are initialized.
        unsafe { pinned_slice.slice(self.pos..self.initialized) }
    }

    #[inline]
    fn advance(&mut self, cnt: usize) {
        let new_pos = self.pos + cnt;
        assert!(
            new_pos <= self.initialized,
            "`Cursor::advance` advanced beyond initialized bounds"
        );
        self.pos = new_pos;
    }
}

// SAFETY: All methods take care to not cause any undefined side effects
unsafe impl<B: StableRawSlice> BufMut for Cursor<B> {
    fn remaining_mut(&self) -> usize {
        self.buffer.get_pinned_slice().len() - self.initialized
    }

    unsafe fn advance_mut(&mut self, cnt: usize) {
        let new_initialized = self.initialized + cnt;
        assert!(
            new_initialized <= self.buffer.get_pinned_slice().len(),
            "`Cursor::advance_mut` advanced beyond bounds"
        );
        self.initialized = new_initialized;
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        // SAFETY: The slice is wrapped into an `UninitSlice` which has its own safety requirements
        // to prevent problematic access.
        let slice = unsafe { self.buffer.get_pinned_slice_mut().as_raw_slice_mut() };
        let subslice = &mut slice[self.initialized..];
        UninitSlice::uninit(subslice)
    }
}

/// Delegates registration metadata to the inner buffer.
///
/// If the underlying buffer has been registered with the kernel (i.e., it is a
/// [`RegisteredSlice`](crate::memory::registered_slice::RegisteredSlice) or similar),
/// the cursor transparently exposes that registration index so that `io_uring` operations
/// can use the fixed buffer path.
impl<B: Registered> Registered for Cursor<B> {
    #[inline]
    fn index(&self) -> Option<i32> {
        self.buffer.index()
    }
}

// SAFETY: Cursor's Buf::chunk() returns a pointer into the underlying StableRawSlice, whose
// memory never moves. advance() only changes the `pos` offset — the backing allocation is
// unchanged and all previously-accessible memory remains at its original address.
unsafe impl<B: StableRawSlice + Unpin> super::StableBuf for Cursor<B> {}

// SAFETY: Cursor's BufMut::chunk_mut() returns a pointer into the underlying StableRawSlice.
// advance_mut() only changes the `initialized` watermark — no reallocation ever occurs. The
// total allocation is fixed at construction time and can never grow or shrink.
unsafe impl<B: StableRawSlice + Unpin> super::StableBufMut for Cursor<B> {}

impl From<Vec<u8>> for Cursor<super::boxed_slice::BoxedRawSlice> {
    /// Converts a `Vec<u8>` into a cursor with its existing data marked as initialized.
    ///
    /// The Vec's heap allocation is transferred into a [`BoxedRawSlice`](super::boxed_slice::BoxedRawSlice)
    /// (via [`IntoStableRawSlice`]>) and the cursor's read window covers
    /// all `vec.len()` bytes.
    fn from(vec: Vec<u8>) -> Self {
        let len = vec.len();
        Cursor::new_initialized(vec, len)
    }
}

impl From<String> for Cursor<super::boxed_slice::BoxedRawSlice> {
    /// Converts a `String` into a cursor with its existing data marked as initialized.
    fn from(s: String) -> Self {
        s.into_bytes().into()
    }
}

impl<B: StableRawSlice> PartialEq for Cursor<B> {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl<B: StableRawSlice> Eq for Cursor<B> {}

impl<B: StableRawSlice> PartialEq<&[u8]> for Cursor<B> {
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_ref() == *other
    }
}

impl<B: StableRawSlice> PartialEq<&str> for Cursor<B> {
    fn eq(&self, other: &&str) -> bool {
        self.as_ref() == other.as_bytes()
    }
}

impl<const N: usize, B: StableRawSlice> PartialEq<&[u8; N]> for Cursor<B> {
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_ref() == *other
    }
}

#[cfg(test)]
mod tests {
    use std::mem::MaybeUninit;

    use crate::memory::registered_slice::RegisteredSlice;

    use super::*;

    #[test_log::test]
    fn test_write_then_read_via_buf_interface() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        assert!(
            !cursor.has_remaining(),
            "new cursor should have no readable data"
        );
        assert_eq!(cursor.chunk(), b"");

        cursor.put(&b"foobar"[..]);
        cursor.put(&b"baz"[..]);
        assert_eq!(
            cursor.chunk(),
            b"foobarbaz",
            "written bytes should be readable immediately"
        );
        assert_eq!(cursor.remaining(), 9);

        cursor.advance(9);
        assert!(!cursor.has_remaining(), "all bytes consumed");
        assert_eq!(cursor.chunk(), b"");
    }

    #[test_log::test]
    fn test_remaining_mut_decreases_as_data_is_written() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        let initial_capacity = cursor.remaining_mut();
        assert_eq!(initial_capacity, 16, "full capacity available initially");

        cursor.put(&b"hello"[..]);
        assert_eq!(
            cursor.remaining_mut(),
            11,
            "capacity should decrease by bytes written"
        );
    }

    #[test_log::test]
    fn test_as_ref_exposes_readable_portion() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        cursor.put(&b"foobar"[..]);
        assert_eq!(
            cursor.as_ref(),
            b"foobar",
            "as_ref should return all written bytes"
        );

        cursor.advance(2);
        assert_eq!(
            cursor.as_ref(),
            b"obar",
            "as_ref should reflect consumed bytes"
        );
    }

    #[test_log::test]
    fn test_as_mut_allows_in_place_modification() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        cursor.put(&b"foobar"[..]);
        cursor.as_mut()[2] = b't';

        cursor.advance(2);
        assert_eq!(
            cursor.as_ref(),
            b"tbar",
            "mutation through as_mut should persist"
        );
    }

    #[test_log::test]
    fn test_reset_restores_full_capacity_for_reuse() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        let full_capacity = cursor.remaining_mut();

        cursor.put(&b"foobar"[..]);
        cursor.advance(6);
        assert!(
            cursor.remaining_mut() < full_capacity,
            "capacity should decrease after writing and consuming"
        );

        cursor.reset();
        assert_eq!(
            cursor.remaining_mut(),
            full_capacity,
            "reset should restore full capacity"
        );
        assert!(!cursor.has_remaining(), "reset should clear readable data");
    }

    #[test_log::test]
    fn test_get_ref_returns_inner_buffer() {
        let vec = vec![MaybeUninit::uninit(); 16];
        let cursor: Cursor<_> = Cursor::new(vec);
        let _inner = cursor.get_ref();
        // Verify it's accessible without panic — the type check is sufficient here
    }

    #[test_log::test]
    fn test_pointer_format_shows_buffer_address() {
        let cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        // Pointer format should be non-empty and look like a pointer
        let formatted = format!("{cursor:p}");
        assert!(
            formatted.starts_with("0x"),
            "pointer format should show buffer address: {formatted}"
        );
    }

    #[test_log::test]
    fn test_debug_format_includes_pos_and_initialized() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 16]);
        cursor.put(&b"hello"[..]);
        let debug = format!("{cursor:?}");
        assert!(
            debug.contains("pos"),
            "Debug output should include pos field"
        );
        assert!(
            debug.contains("initialized"),
            "Debug output should include initialized field"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "`Cursor::advance` advanced beyond initialized bounds")]
    fn test_advance_beyond_written_data_panics() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 4]);
        cursor.advance(1);
    }

    #[test_log::test]
    #[should_panic(expected = "`Cursor::advance_mut` advanced beyond bounds")]
    fn test_advance_mut_beyond_capacity_panics() {
        let mut cursor = Cursor::new(vec![MaybeUninit::uninit(); 4]);
        // SAFETY: intentionally out of bounds for panic test
        unsafe {
            cursor.advance_mut(5);
        }
    }

    #[test_log::test]
    fn test_registered_index_propagates_through_cursor() {
        let registered = RegisteredSlice::new_raw(vec![0u8; 16], 5);
        let cursor = Cursor::new(registered);
        assert_eq!(
            cursor.index(),
            Some(5),
            "registered buffer index should be accessible through cursor"
        );
    }

    #[test_log::test]
    fn test_allocated_len() {
        let cursor = Cursor::new(vec![MaybeUninit::<u8>::uninit(); 64]);
        assert_eq!(
            cursor.allocated_len(),
            64,
            "allocated_len should match the buffer size"
        );
    }

    #[test_log::test]
    fn test_pos_and_initialized() {
        let mut cursor = Cursor::new(vec![MaybeUninit::<u8>::uninit(); 32]);
        assert_eq!(cursor.pos(), 0, "initial pos should be 0");
        assert_eq!(cursor.initialized(), 0, "initial initialized should be 0");

        cursor.put_slice(b"hello"); // initialized=5, pos=0
        assert_eq!(cursor.pos(), 0, "pos should remain 0 after writing");
        assert_eq!(
            cursor.initialized(),
            5,
            "initialized should advance to 5 after writing 5 bytes"
        );

        cursor.advance(2); // pos=2, initialized=5
        assert_eq!(cursor.pos(), 2, "pos should be 2 after advance(2)");
        assert_eq!(
            cursor.initialized(),
            5,
            "initialized should remain 5 after advance"
        );
        assert_eq!(
            cursor.remaining(),
            3,
            "remaining should be initialized - pos = 3"
        );
    }

    #[test_log::test]
    fn test_set_pos_and_set_initialized() {
        let mut cursor = Cursor::new(vec![MaybeUninit::<u8>::uninit(); 32]);
        cursor.put_slice(b"abcdefghij"); // initialized=10, pos=0

        // Move read cursor forward — remaining shrinks automatically.
        // SAFETY: pos(5) <= initialized(10)
        unsafe { cursor.set_pos(5) };
        assert_eq!(cursor.pos(), 5, "pos should be 5 after set_pos(5)");
        assert_eq!(
            cursor.initialized(),
            10,
            "initialized should remain 10 after set_pos"
        );
        assert_eq!(
            cursor.remaining(),
            5,
            "remaining should be initialized(10) - pos(5) = 5"
        );
        assert_eq!(cursor.chunk(), b"fghij", "chunk should reflect new pos");
        assert_eq!(
            cursor.remaining_mut(),
            22,
            "remaining_mut should be allocated_len(32) - initialized(10) = 22"
        );

        // Truncate initialized region.
        // SAFETY: initialized(7) <= allocated_len(32) && initialized(7) >= pos(5)
        unsafe { cursor.set_initialized(7) };
        assert_eq!(
            cursor.initialized(),
            7,
            "initialized should be 7 after set_initialized(7)"
        );
        assert_eq!(
            cursor.remaining(),
            2,
            "remaining should be initialized(7) - pos(5) = 2"
        );
        assert_eq!(
            cursor.chunk(),
            b"fg",
            "chunk should reflect truncated initialized region"
        );
        assert_eq!(
            cursor.remaining_mut(),
            25,
            "remaining_mut should be allocated_len(32) - initialized(7) = 25"
        );
    }

    #[test_log::test]
    fn test_set_initialized_to_zero() {
        let mut cursor = Cursor::new(vec![MaybeUninit::<u8>::uninit(); 16]);
        cursor.put_slice(b"data"); // initialized=4, pos=0

        // SAFETY: initialized(0) >= pos(0) && initialized(0) <= 16
        unsafe { cursor.set_initialized(0) };
        // pos must also be 0 or this would be unsound (pos > initialized).
        // Since pos is still 0, remaining = 0 - 0 = 0.
        assert_eq!(
            cursor.remaining(),
            0,
            "remaining should be 0 after clearing initialized"
        );
        assert_eq!(
            cursor.remaining_mut(),
            16,
            "remaining_mut should be full capacity after clearing initialized"
        );
    }

    #[test_log::test]
    fn test_into_inner_returns_buffer() {
        let mut cursor = Cursor::new(vec![MaybeUninit::<u8>::uninit(); 16]);
        cursor.put_slice(b"test");

        let inner = cursor.into_inner();
        assert_eq!(
            inner.len(),
            16,
            "inner buffer should retain original length"
        );
    }
}
