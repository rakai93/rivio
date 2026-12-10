//! A compact tagged pointer that stores metadata in the low bits of an aligned pointer.
//!
//! # Overview
//!
//! [`TaggedPtr`] packs a nullable pointer and a small integer tag into a single `usize`.
//! The tag is stored in the low bits that are guaranteed to be zero due to the pointee's
//! alignment. This is a zero-cost abstraction — composition and decomposition compile
//! to single bitwise operations.
//!
//! # Tag capacity
//!
//! The number of available tag bits equals `align_of::<T>().trailing_zeros()`. For
//! 8-byte-aligned types this gives 3 bits (tag values 0–7); for 4-byte-aligned types,
//! 2 bits (0–3).
//!
//! # Example
//!
//! ```text
//! use crate::utils::tagged_ptr::TaggedPtr;
//!
//! // 8-byte aligned type → 3 tag bits available
//! struct Aligned8(u64);
//!
//! let value = Box::new(Aligned8(42));
//! let raw = Box::into_raw(value) as *const ();
//!
//! let tagged = unsafe { TaggedPtr::<Aligned8>::new(raw, 0b101) };
//! assert_eq!(tagged.tag(), 0b101);
//! assert_eq!(tagged.ptr(), raw);
//! ```

use std::fmt;

/// A nullable pointer with tag bits stored in the low bits guaranteed zero by alignment.
///
/// `TaggedPtr<T>` exploits the invariant that any valid `*const T` has its low
/// `align_of::<T>().trailing_zeros()` bits equal to zero. These bits are repurposed
/// to store a small integer tag without additional space overhead.
///
/// # Layout
///
/// `TaggedPtr<T>` is `#[repr(transparent)]` over `usize` — it is exactly pointer-sized
/// and can be freely transmuted to/from `usize`.
///
/// # Null encoding
///
/// A `TaggedPtr` with value `0` represents a null pointer with tag `0`. Null pointers
/// can also carry non-zero tags (e.g., `TaggedPtr::null_with_tag(3)`).
///
/// # Safety invariants
///
/// When non-null and untagged, the stored value must be a valid `*const T` (or have been
/// one at the time of construction). The caller is responsible for ensuring the pointed-to
/// memory remains valid for whatever operations are performed through the pointer.
#[repr(transparent)]
pub(crate) struct TaggedPtr<T> {
    bits: usize,
    _marker: std::marker::PhantomData<*const T>,
}

// Manual impls because PhantomData<*const T> inhibits auto-derive
impl<T> Clone for TaggedPtr<T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for TaggedPtr<T> {}

impl<T> fmt::Debug for TaggedPtr<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaggedPtr")
            .field("ptr", &format_args!("{:#x}", self.ptr_bits()))
            .field("tag", &self.tag())
            .finish()
    }
}

impl<T> TaggedPtr<T> {
    /// Number of usable tag bits, derived from the alignment of `T`.
    pub(crate) const TAG_BITS: u32 = std::mem::align_of::<T>().trailing_zeros();

    /// Bitmask covering all tag bits.
    pub(crate) const TAG_MASK: usize = (1usize << Self::TAG_BITS) - 1;

    /// Bitmask for extracting the pointer (inverse of `TAG_MASK`).
    const PTR_MASK: usize = !Self::TAG_MASK;

    /// A null tagged pointer with tag 0.
    pub(crate) const NULL: Self = Self {
        bits: 0,
        _marker: std::marker::PhantomData,
    };

    /// Creates a tagged pointer from a raw pointer and a tag value.
    ///
    /// # Safety
    ///
    /// - `ptr` must be either null or a valid, properly aligned `*const T`
    ///   (i.e., `ptr as usize & TAG_MASK == 0`).
    /// - `tag` must fit within [`TAG_BITS`](Self::TAG_BITS) (i.e., `tag <= TAG_MASK`).
    ///
    /// # Panics (debug only)
    ///
    /// Debug-asserts that the pointer's low bits are zero and the tag fits.
    #[inline]
    pub(crate) unsafe fn new(ptr: *const (), tag: usize) -> Self {
        debug_assert!(
            ptr as usize & Self::TAG_MASK == 0,
            "pointer {ptr:?} is not aligned to {} bytes (low bits: {:#b})",
            std::mem::align_of::<T>(),
            ptr as usize & Self::TAG_MASK,
        );
        debug_assert!(
            tag <= Self::TAG_MASK,
            "tag {tag:#b} exceeds available tag bits (max {:#b})",
            Self::TAG_MASK,
        );
        Self {
            bits: ptr as usize | tag,
            _marker: std::marker::PhantomData,
        }
    }

    /// Constructs a `TaggedPtr` from a raw `usize` without any validation.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `bits` represents a valid tagged pointer
    /// or a sentinel value that will be handled correctly by the consumer.
    #[inline]
    pub(crate) const unsafe fn from_raw(bits: usize) -> Self {
        Self {
            bits,
            _marker: std::marker::PhantomData,
        }
    }

    /// Returns the raw pointer with tag bits stripped.
    #[inline]
    pub(crate) fn ptr(self) -> *const () {
        (self.bits & Self::PTR_MASK) as *const ()
    }

    /// Returns the tag value (low bits).
    #[inline]
    pub(crate) fn tag(self) -> usize {
        self.bits & Self::TAG_MASK
    }

    /// Returns the full encoded value (pointer | tag) as a `usize`.
    #[inline]
    pub(crate) fn as_usize(self) -> usize {
        self.bits
    }

    /// Returns the pointer bits only (without tag), as a `usize`.
    #[inline]
    fn ptr_bits(self) -> usize {
        self.bits & Self::PTR_MASK
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 8-byte aligned test type → 3 tag bits.
    #[repr(align(8))]
    struct Align8;

    /// 4-byte aligned test type → 2 tag bits.
    #[repr(align(4))]
    struct Align4;

    /// 16-byte aligned test type → 4 tag bits.
    #[repr(align(16))]
    struct Align16;

    #[test_log::test]
    fn test_tag_bits_from_alignment() {
        assert_eq!(TaggedPtr::<Align8>::TAG_BITS, 3);
        assert_eq!(TaggedPtr::<Align4>::TAG_BITS, 2);
        assert_eq!(TaggedPtr::<Align16>::TAG_BITS, 4);
    }

    #[test_log::test]
    fn test_tag_mask() {
        assert_eq!(TaggedPtr::<Align8>::TAG_MASK, 0b111);
        assert_eq!(TaggedPtr::<Align4>::TAG_MASK, 0b11);
        assert_eq!(TaggedPtr::<Align16>::TAG_MASK, 0b1111);
    }

    #[test_log::test]
    fn test_null_default() {
        let p = TaggedPtr::<Align8>::NULL;
        assert_eq!(p.tag(), 0);
        assert_eq!(p.ptr(), std::ptr::null());
    }

    #[test_log::test]
    fn test_compose_decompose_roundtrip() {
        let raw = 0x7F00_0000_0040usize as *const (); // 8-aligned
        // SAFETY: Synthetic aligned pointer; tag 0b101 fits in 3 bits.
        let tagged = unsafe { TaggedPtr::<Align8>::new(raw, 0b101) };

        assert_eq!(tagged.ptr(), raw);
        assert_eq!(tagged.tag(), 0b101);
    }

    #[test_log::test]
    fn test_tag_does_not_affect_pointer() {
        let raw = 0x7F00_0000_0100usize as *const (); // 16-aligned

        for tag in 0..=TaggedPtr::<Align16>::TAG_MASK {
            // SAFETY: Synthetic 16-aligned pointer; tag <= TAG_MASK.
            let tagged = unsafe { TaggedPtr::<Align16>::new(raw, tag) };
            assert_eq!(tagged.ptr(), raw, "tag {tag} must not change pointer");
            assert_eq!(tagged.tag(), tag);
        }
    }

    #[test_log::test]
    fn test_size_is_usize() {
        assert_eq!(
            std::mem::size_of::<TaggedPtr<Align8>>(),
            std::mem::size_of::<usize>()
        );
    }

    #[test_log::test]
    fn test_copy_semantics() {
        let raw = 0x7F00_0000_0080usize as *const (); // 8-aligned
        // SAFETY: Synthetic aligned pointer; tag 3 fits in 3 bits.
        let tagged = unsafe { TaggedPtr::<Align8>::new(raw, 3) };
        let copy = tagged;
        assert_eq!(copy.ptr(), tagged.ptr());
        assert_eq!(copy.tag(), tagged.tag());
    }

    #[test_log::test]
    fn test_as_usize() {
        let raw = 0x1000_0000_0000_0048usize as *const ();
        // SAFETY: Synthetic 8-aligned pointer; tag 0b011 fits in 3 bits.
        let tagged = unsafe { TaggedPtr::<Align8>::new(raw, 0b011) };
        assert_eq!(tagged.as_usize(), 0x1000_0000_0000_004B);
    }

    #[test_log::test]
    fn test_debug_format() {
        let p = TaggedPtr::<Align8>::NULL;
        let s = format!("{p:?}");
        assert!(s.contains("TaggedPtr"));
        assert!(s.contains("tag: 0"));
    }
}
