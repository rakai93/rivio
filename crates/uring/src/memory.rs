//! Memory management for `rivio-uring`
//!
//! `rivio-uring` is designed to be very explicit about when memory is allocated
//! and how data is written to or read from it. Thus, there are different structs
//! in this module that deal with raw memory and writing and reading, respectively.
//!
//! # Raw memory
//!
//! Containers that provide access to a raw piece of memory usually implement the
//! [`StableRawSlice`] trait, which guarantees that the provided memory is never moved.
//! Those containers usually deal with potentially uninitialized slices ([`MaybeUninit<u8>`])
//! and a thin wrapper around those, [`PinnedRawSlice`].
//!
//! Different implementations of such containers exist that serve different purposes or extend
//! an inner container with additional functionality, e.g. [`registered_slice::RegisteredSlice`]
//! that attaches the information that a raw memory slice has been registered at the kernel.
//! Similarly, [`provided_buffer::Group`] wraps a raw memory slice, splits it up into smaller
//! buffers and provides those to the kernel. None of this functionality deals with reading
//! or writing data, it is all about raw memory and its properties.
//!
//! # Buffers
//!
//! In the terminology of `rivio-uring`, a buffer is an object that wraps some raw memory container
//! and provides a safe way to write data into or read data from it without causing undefined behavior
//! or buffer overflows. This means buffers usually deal with internal cursors and initialized slices
//! via [`AsRef<[u8]>`], [`bytes::Buf`] and [`bytes::BufMut`].
//!
//! The simplest buffer type is [`cursor::Cursor`] which holds a raw memory slice and tracks which
//! part of the memory is initialized and which is already consumed.
//!
//! # Example
//!
//! ```
//! use std::mem::MaybeUninit;
//! use rivio_uring::memory::{IntoStableRawSlice, StableRawSlice};
//!
//! fn use_as_stable_raw_slice(value: impl IntoStableRawSlice) {
//!     let mut stable_raw_slice = value.into_stable_raw_slice();
//!     let mut slice = stable_raw_slice.get_pinned_slice_mut();
//!     let len = slice.len();
//!     // SAFETY: We only write into the full memory slice, we never
//!     // read potentially uninitialized bytes
//!     let mut bytes = unsafe { slice.slice_mut(0..len) };
//!     bytes.fill(0);
//! }
//!
//! // The easiest way to get a stable raw slice is using `vec!` to allocate
//! // some bytes.
//! use_as_stable_raw_slice(vec![0u8; 64]);
//!
//! // The above variant initializes the memory with zeroes, which might be
//! // unnecessary. Using `MaybeUninit` avoids this step which can be
//! // significantly faster for larger allocations.
//! use_as_stable_raw_slice(vec![MaybeUninit::<u8>::uninit(); 64]);
//!
//! // Under the hood, `Vec`s are anyways converted into boxed slices
//! // because they are not grown anymore and do not reallocate anyways,
//! // so `Box::new_uninit_slice` can be used directly to achieve the same.
//! use_as_stable_raw_slice(Box::new_uninit_slice(64));
//! ```
//!
//! ```
//! use std::mem::MaybeUninit;
//! use bytes::{Buf, BufMut};
//! use rivio_uring::memory::{IntoStableRawSlice, cursor::Cursor};
//!
//! // `Cursor::new` takes any `impl IntoStableRawSlice`
//! let mut cursor = Cursor::new(Box::new_uninit_slice(64));
//!
//! cursor.put(&b"foobar"[..]);
//! assert_eq!(cursor, b"foobar");
//! assert_eq!(cursor.as_ref(), b"foobar");
//! assert_eq!(cursor.chunk(), b"foobar");
//! ```

use std::{
    fmt,
    marker::PhantomPinned,
    mem::MaybeUninit,
    ops::{Index, IndexMut},
    pin::Pin,
    ptr::NonNull,
    slice::SliceIndex,
};

use bytes::{Buf, BufMut};

pub mod boxed_slice;
pub mod cursor;
pub mod provided_buffer;
pub mod registered_slice;

/// Trait implemented by containers that provide access to some piece of memory that might be uninitialized,
/// but which stays in place and never moves, grows or shrinks.
///
/// # Safety
///
/// Implementations must ensure that the slice stays in place, even if the owning
/// container is moved. This enables users of this trait to create pointers into
/// the slice and be sure that they can be dereferenced safely.
// TODO: Consider splitting this trait into an immutable and a mutable part.
// This would allow us to implement the immutable trait for things like `&'static [u8]`.
pub unsafe trait StableRawSlice {
    /// Returns a pinned reference to the underlying slice.
    fn get_pinned_slice(&self) -> &PinnedRawSlice;

    /// Returns a pinned mutable reference to the underlying slice.
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice>;

    /// Checks if two slices point to the same memory.
    ///
    /// This comparison does *not* include checking the length.
    #[inline]
    fn ptr_eq(&self, other: &dyn StableRawSlice) -> bool {
        let self_ptr = self.get_pinned_slice().as_ptr();
        let other_ptr = other.get_pinned_slice().as_ptr();
        std::ptr::addr_eq(self_ptr, other_ptr)
    }
}

/// Transparent wrapper around a slice of potentially uninitialized bytes that is `!Unpin`.
///
/// This struct serves multiple purposes:
///
/// 1. It helps to enforce the invariant that the memory owned by a [`StableRawSlice`]
///    should not move nor be replaced by another slice.
/// 2. It provides mutable and immutable access to a subslice of *initialized* bytes
///    in an unsafe way if the caller promises those bytes are actually initialized.
/// 3. It allows chunking the slice into smaller pieces based on a chunk size.
#[repr(transparent)]
#[derive(Debug, derive_more::Deref)]
pub struct PinnedRawSlice {
    pinned: PhantomPinned,
    #[deref]
    slice: [MaybeUninit<u8>],
}

impl fmt::Pointer for PinnedRawSlice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.slice.as_ptr(), f)
    }
}

impl PinnedRawSlice {
    /// Wraps a raw slice pointer into a `PinnedRawSlice` pointer.
    ///
    /// This is a zero-cost cast between compatible pointer types. Because
    /// [`PinnedRawSlice`] is `#[repr(transparent)]` over `[MaybeUninit<u8>]`, the two pointer
    /// types share the same representation and the cast is always valid.
    #[inline]
    pub const fn wrap_ptr(slice: NonNull<[MaybeUninit<u8>]>) -> NonNull<Self> {
        // `PinnedSlice` is a transparent wrapper, the only non-phantom field is `[MaybeUninit<u8>]`.
        // SAFETY: The pointer was non-null before, so it still is after the cast
        unsafe { NonNull::new_unchecked(slice.as_ptr() as *mut PinnedRawSlice) }
    }

    /// Converts a `PinnedRawSlice` pointer back to the raw slice pointer.
    ///
    /// This is the inverse of [`PinnedRawSlice::wrap_ptr`] and is likewise a zero-cost cast.
    #[inline]
    pub const fn unwrap_ptr(this: NonNull<Self>) -> NonNull<[MaybeUninit<u8>]> {
        // `PinnedSlice` is a transparent wrapper, the only non-phantom field is `[MaybeUninit<u8>]`.
        // SAFETY: The pointer was non-null before, so it still is after the cast
        unsafe { NonNull::new_unchecked(this.as_ptr() as *mut [MaybeUninit<u8>]) }
    }

    /// Wraps a boxed raw slice, pinning it to prevent moves.
    ///
    /// Converts `Box<[MaybeUninit<u8>]>` into `Pin<Box<PinnedRawSlice>>`. The resulting pinned
    /// box upholds the stability guarantee required by [`StableRawSlice`]: the heap allocation
    /// will never move for the lifetime of the pin.
    #[inline]
    pub fn wrap_box(boxed: Box<[MaybeUninit<u8>]>) -> Pin<Box<Self>> {
        // SAFETY: Wrapping the slice into `PinnedRawSlice` and creating a box out of it
        // is fine because they share the same layout, which works with `Box`.
        let boxed = unsafe {
            // TODO: Use `Box::into_non_null` once stable
            let ptr = NonNull::new_unchecked(Box::into_raw(boxed));
            Box::from_raw(PinnedRawSlice::wrap_ptr(ptr).as_ptr())
        };
        Box::into_pin(boxed)
    }

    /// Returns a `NonNull` pointer to this pinned slice, consuming the pin guarantee.
    ///
    /// The returned pointer remains valid as long as the original allocation is alive. The pin
    /// guarantee is only released in the sense that the `Pin` wrapper is consumed; callers are
    /// responsible for not moving the pointed-to data through the returned raw pointer.
    #[inline]
    pub fn as_non_null(self: Pin<&mut Self>) -> NonNull<PinnedRawSlice> {
        // SAFETY: The slice is not moved, just converted into a pointer
        unsafe { Pin::into_inner_unchecked(self).into() }
    }

    /// Returns the length of the slice.
    #[inline]
    pub fn len(&self) -> usize {
        self.slice.len()
    }

    /// Checks if the slice is empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }

    /// Returns a subslice of the inner slice, also wrapped into a [`PinnedRawSlice`] wrapper.
    #[inline]
    pub fn subslice_mut(
        self: Pin<&mut Self>,
        range: impl SliceIndex<[MaybeUninit<u8>], Output = [MaybeUninit<u8>]>,
    ) -> Pin<&mut Self> {
        // SAFETY: We pin project into this slice
        unsafe {
            self.map_unchecked_mut(|pinned| {
                let uninit_slice = pinned.slice.index_mut(range);
                &mut *(std::ptr::from_mut(uninit_slice) as *mut Self)
            })
        }
    }

    /// Returns a mutable reference to the inner slice.
    ///
    /// # Safety
    ///
    /// The caller must ensure that the slice reference is not replaced with another
    /// slice at a different memory location.
    #[inline]
    pub unsafe fn as_raw_slice_mut(self: Pin<&mut Self>) -> &mut [MaybeUninit<u8>] {
        // SAFETY: The caller promises to not move the contents
        unsafe { &mut self.get_unchecked_mut().slice }
    }

    /// Returns a reference to an inner subslice, assuming the described range is fully initialized.
    ///
    /// # Safety
    ///
    /// The caller must ensure that all bytes described by the given range are initialized.
    #[inline]
    pub unsafe fn slice(
        &self,
        range: impl SliceIndex<[MaybeUninit<u8>], Output = [MaybeUninit<u8>]>,
    ) -> &[u8] {
        // SAFETY: All safety requirements are propagated to the caller
        unsafe {
            let uninit_slice = self.slice.index(range);
            &*(std::ptr::from_ref(uninit_slice) as *const [u8])
        }
    }

    /// Returns a mutable reference to an inner subslice, assuming the described range is fully initialized.
    ///
    /// # Safety
    ///
    /// The caller must ensure that
    /// * the slice reference is not replaced with another slice at a different memory location.
    /// * all bytes described by the given range are initialized.
    #[inline]
    pub unsafe fn slice_mut(
        self: Pin<&mut Self>,
        range: impl SliceIndex<[MaybeUninit<u8>], Output = [MaybeUninit<u8>]>,
    ) -> &mut [u8] {
        // SAFETY: All safety requirements are propagated to the caller
        unsafe {
            let uninit_slice = self.get_unchecked_mut().slice.index_mut(range);
            &mut *(std::ptr::from_mut(uninit_slice) as *mut [u8])
        }
    }
}

/// Helper trait that allows more types to be converted into [`StableRawSlice`]s, e.g. by converting
/// into a type that disallows moving heap allocated memory.
pub trait IntoStableRawSlice {
    /// The type this is converted into.
    type StableRawSlice: StableRawSlice;

    /// Convert this type into one that implements [`StableRawSlice`].
    ///
    /// It is assumed that this operation is *cheap*.
    fn into_stable_raw_slice(self) -> Self::StableRawSlice;
}

impl<T: StableRawSlice> IntoStableRawSlice for T {
    type StableRawSlice = T;

    #[inline]
    fn into_stable_raw_slice(self) -> Self::StableRawSlice {
        self
    }
}

/// Trait implemented by containers that allow splitting their underlying slice
/// into smaller chunks.
pub trait SplittableRawSlice: StableRawSlice {
    /// The chunk type.
    ///
    /// Implementations may provide a special chunk type that keeps special properties
    /// or trait implementations.
    type Chunk: StableRawSlice;

    /// Returns a chunk that wraps a given subslice.
    ///
    /// # Panics
    ///
    /// Implementations are allowed to panic if the passed slice is not a subslice of
    /// their owned slice.
    ///
    /// # Safety
    ///
    /// * The caller is responsible for bookkeeping, e.g. two objects holding overlapping
    ///   chunks must never exist at the same time.
    /// * The caller must ensure that this slice outlives the returned chunk as the chunk
    ///   might borrow data from this slice or point into it.
    unsafe fn chunk(&mut self, slice: NonNull<PinnedRawSlice>) -> Self::Chunk;

    /// Returns a chunk covering the full slice.
    ///
    /// # Safety
    ///
    /// The same safety requirements apply as [`SplittableRawSlice::chunk`].
    unsafe fn full_chunk(&mut self) -> Self::Chunk {
        let full_slice = self.get_pinned_slice_mut().as_non_null();
        // SAFETY: Safety requirements are propagated to the caller
        unsafe { self.chunk(full_slice) }
    }

    /// Returns an empty chunk object that holds no data.
    ///
    /// Some APIs require a result object of this type even if no data was provided by the kernel,
    /// in this case this empty chunk can be used.
    ///
    /// This should be a *cheap* operation.
    fn empty_chunk(&self) -> Self::Chunk;
}

/// A buffer whose readable memory has a stable address.
///
/// This trait is a marker that combines [`Buf`] semantics with a guarantee that the
/// backing memory never moves — regardless of whether the buffer handle itself is moved
/// or the cursor is advanced.
///
/// # Safety
///
/// Implementations must guarantee:
///
/// 1. [`Buf::chunk()`] returns a pointer into memory that does not move — even if `self`
///    (the buffer handle) is moved.
/// 2. Memory that was previously accessible via `chunk()` remains allocated and at the
///    same address after [`Buf::advance()`] calls — even though the `Buf` no longer
///    exposes it. This is critical because the kernel may still be reading from earlier
///    parts of the buffer while the cursor has advanced.
///
/// These invariants are naturally satisfied by buffers backed by a [`StableRawSlice`].
pub unsafe trait StableBuf: Buf + Unpin {}

/// A buffer whose writable memory has a stable address.
///
/// This trait is a marker that combines [`BufMut`] semantics with a guarantee that the
/// backing memory never moves and never reallocates.
///
/// # Safety
///
/// Implementations must guarantee:
///
/// 1. [`BufMut::chunk_mut()`] returns a pointer into memory that does not move — even if
///    `self` (the buffer handle) is moved.
/// 2. [`BufMut::advance_mut()`] must never reallocate. Memory previously returned by
///    `chunk_mut()` must remain at the same address indefinitely, because the kernel may
///    still be writing to it.
/// 3. The total backing allocation is fixed at construction time and never grows or shrinks.
///
/// These invariants are naturally satisfied by buffers backed by a [`StableRawSlice`].
pub unsafe trait StableBufMut: BufMut + Unpin {}

// SAFETY: Static byte slices have a fixed address for the program's lifetime.
// advance() merely moves a cursor forward; the underlying memory never moves or
// is deallocated.
unsafe impl StableBuf for &'static [u8] {}

// SAFETY: Chain<A, B> stores both buffers inline. If both are stable (their
// backing memory doesn't move), the composite is also stable.
unsafe impl<A: StableBuf, B: StableBuf> StableBuf for bytes::buf::Chain<A, B> {}
