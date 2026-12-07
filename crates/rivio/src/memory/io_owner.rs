//! `IoBuffer` ownership pointer built on [`TaggedPtr`](crate::utils::tagged_ptr::TaggedPtr).
//!
//! Encodes the memory source (heap, pool, provided-buffer group, or static slice) and
//! kernel-registration status of an [`IoBuffer`](super::io::IoBuffer) into a single
//! pointer-sized value.
//!
//! # Encoding
//!
//! The raw `usize` representation has three domains, distinguished by parity and
//! special sentinel values:
//!
//! ```text
//! ┌────────────────────────────────────────────────────────────────────────┐
//! │ Sentinel domain (no owner pointer, no Rc):                             │
//! │                                                                        │
//! │   0x0000_0000_0000_0000      → Heap, default alignment (most common)   │
//! │   (min_wr << 6 | align << 1) | 1                                       │
//! │                              → Heap, DIO alignment/min-write-size       │
//! │                                (always odd, values 1..=1981)            │
//! │   0xFFFF_FFFF_FFFF_FFFF      → Static (&'static [u8], no dealloc)      │
//! │                                                                        │
//! │   All sentinels are either 0 or odd — impossible for aligned pointers. │
//! ├────────────────────────────────────────────────────────────────────────┤
//! │ Pointer domain (real Rc pointer, always 8-byte aligned → 3 tag bits):  │
//! │                                                                        │
//! │   ptr | 0b000               → Pool (Allocator), always registered      │
//! │   ptr | 0b010               → Provided (Group), NOT registered         │
//! │   ptr | 0b110               → Provided (Group), registered backing     │
//! └────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Discrimination order (in [`OwnerPtr::source`])
//!
//! ```text
//! bits == usize::MAX?  → Static
//! bits == 0 || odd?    → Heap
//! tag bit 1 set?       → Provided
//! otherwise            → Pool
//! ```
//!
//! # Properties by source
//!
//! | Source   | Registered | Refcount location      | Drop action             |
//! |----------|------------|------------------------|-------------------------|
//! | Heap     | never      | in-band (last 4 bytes) | `dealloc`               |
//! | Pool     | always     | in-band (last 4 bytes) | `dealloc` + drop Rc     |
//! | Provided | maybe      | group metadata array   | return chunk + drop Rc  |
//! | Static   | never      | none (no refcount)     | no-op                   |
//!
//! # Why odd sentinels are safe
//!
//! Valid pointers to 8-byte-aligned types always have bits 0–2 = 0. An odd value
//! (bit 0 = 1) can therefore never be confused with a real pointer. We exploit
//! this to encode Heap alignment without consuming a pointer slot.

use std::cell::Cell;
use std::fmt;
use std::ptr::NonNull;
use std::rc::Rc;

use rivio_uring::memory::{provided_buffer::Group, registered_slice::RegisteredSlice};
use static_assertions::const_assert;

use crate::{
    memory::{aligned::Aligned, allocator, io::IoMemory},
    utils::tagged_ptr::TaggedPtr,
};

/// Alignment target used by [`TaggedPtr`] to guarantee 3 usable tag bits.
/// Both real owner types have alignment ≥ 8.
#[repr(align(8))]
struct Align8;

// Compile-time proof: the Allocator inner type has sufficient alignment.
const_assert!(std::mem::align_of::<allocator::Inner<RegisteredSlice<Aligned>>>() >= 8);

/// Tag bit 1: buffer comes from a provided-buffer group.
const TAG_PROVIDED: usize = 0b010;
/// Tag bit 2: the backing memory is kernel-registered.
const TAG_REGISTERED: usize = 0b100;

/// Where the buffer's memory was allocated from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemorySource {
    /// Allocated from the system heap (or a heap-aligned DIO allocation).
    Heap,
    /// Sub-allocated from the executor's pre-registered I/O memory pool.
    /// Always kernel-registered.
    Pool,
    /// Returned by the kernel from a provided-buffer group.
    /// May or may not be kernel-registered depending on the group's backing.
    Provided,
    /// Wraps a `&'static [u8]` — no allocation, no refcount, no deallocation.
    Static,
}

/// `IoBuffer` ownership pointer — encodes memory source + registration in one `usize`.
///
/// Wraps a [`TaggedPtr<Align8>`] for the owned (Pool/Provided) cases and uses a raw
/// odd-sentinel encoding for Heap. See module-level docs for the full scheme.
///
/// # Drop semantics
///
/// `OwnerPtr` itself does **not** run any destructor and is `Copy`. The owning
/// `IoBuffer` **must** call the appropriate reconstruction method **exactly once**
/// to pair with the `Rc::into_raw` or `Group::raw_owner` call that created this
/// `OwnerPtr`:
///
/// - **Heap**: No reconstruction needed (odd sentinel, no Rc involved).
/// - **Pool**: Call [`into_allocator_rc()`](Self::into_allocator_rc) once in `Drop`.
/// - **Provided**: Call [`into_group()`](Self::into_group) once in `Drop`.
///
/// Calling a reconstruction method twice is UB (double-free of an Rc).
/// Calling on the wrong variant is UB (type confusion).
///
/// # Sentinel safety
///
/// Heap variants encode alignment metadata as odd integers (bit 0 = 1). These must
/// **never** be dereferenced as pointers — they are pure bit patterns.
#[derive(Clone, Copy)]
pub(crate) struct OwnerPtr {
    inner: TaggedPtr<Align8>,
}

impl fmt::Debug for OwnerPtr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.source() {
            MemorySource::Heap => {
                write!(
                    f,
                    "OwnerPtr::Heap(align={})",
                    1usize << self.heap_align_log2()
                )
            }
            MemorySource::Pool => {
                write!(f, "OwnerPtr::Pool({:#x})", self.inner.ptr() as usize)
            }
            MemorySource::Provided => {
                let reg = if self.is_registered() {
                    ", registered"
                } else {
                    ""
                };
                write!(
                    f,
                    "OwnerPtr::Provided({:#x}{reg})",
                    self.inner.ptr() as usize
                )
            }
            MemorySource::Static => write!(f, "OwnerPtr::Static"),
        }
    }
}

impl OwnerPtr {
    /// Heap with default alignment (1 byte). Most common case.
    pub(crate) const HEAP_DEFAULT: Self = Self {
        inner: TaggedPtr::NULL,
    };

    /// Static slice — no allocation, no refcount, no deallocation.
    ///
    /// Uses `usize::MAX` as an odd sentinel that cannot collide with valid
    /// heap alignment encodings (max valid sentinel = 1981).
    pub(crate) const STATIC: Self = Self {
        // SAFETY: Raw sentinel value (odd), not a real pointer.
        inner: unsafe { TaggedPtr::from_raw(usize::MAX) },
    };

    /// Creates an owner for a heap-allocated buffer.
    ///
    /// `align_log2` is the base-2 logarithm of the allocation alignment
    /// (0 = 1 byte, 9 = 512, 12 = 4096). Must be ≤ 30.
    #[inline]
    pub(crate) fn heap(align_log2: u8, min_write_log2: u8) -> Self {
        debug_assert!(align_log2 <= 30, "align_log2 {align_log2} exceeds maximum");
        debug_assert!(
            min_write_log2 <= 30,
            "min_write_log2 {min_write_log2} exceeds maximum"
        );
        if align_log2 == 0 && min_write_log2 == 0 {
            Self::HEAP_DEFAULT
        } else {
            // Odd sentinel: bit 0 = 1, bits 1..6 = align_log2, bits 6..11 = min_write_log2.
            let bits = (min_write_log2 as usize) << 6 | (align_log2 as usize) << 1 | 1;
            Self {
                // SAFETY: Raw sentinel value (odd), not a real pointer.
                inner: unsafe { TaggedPtr::from_raw(bits) },
            }
        }
    }

    /// Creates an owner for a pool-allocated (always registered) buffer.
    ///
    /// # Safety
    ///
    /// - `raw` must be the result of `Rc::into_raw` on an
    ///   `Rc<allocator::Inner<RegisteredSlice<Aligned>>>`.
    /// - One strong reference is transferred to this `OwnerPtr`.
    /// - The pointer must be non-null and 8-byte aligned.
    #[inline]
    pub(crate) unsafe fn pool(raw: *const ()) -> Self {
        debug_assert!(!raw.is_null(), "pool owner must not be null");
        // Tag = 0b000: no PROVIDED bit, no explicit REGISTERED bit needed (Pool is always registered).
        Self {
            // SAFETY: Caller guarantees pointer is aligned and non-null. Tag = 0.
            inner: unsafe { TaggedPtr::new(raw, 0) },
        }
    }

    /// Creates an owner for a provided-buffer-group chunk.
    ///
    /// `is_registered` indicates whether the group's backing memory is
    /// kernel-registered (enables fixed-buffer I/O on this buffer).
    ///
    /// # Safety
    ///
    /// - `raw` must be the result of `Group::raw_owner()`.
    /// - One strong reference is transferred to this `OwnerPtr`.
    /// - The pointer must be non-null and 8-byte aligned.
    #[inline]
    pub(crate) unsafe fn provided(raw: *const (), is_registered: bool) -> Self {
        debug_assert!(!raw.is_null(), "provided owner must not be null");
        let tag = TAG_PROVIDED | if is_registered { TAG_REGISTERED } else { 0 };
        Self {
            // SAFETY: Caller guarantees pointer is aligned and non-null. Tag fits in 3 bits.
            inner: unsafe { TaggedPtr::new(raw, tag) },
        }
    }

    /// Returns where this buffer's memory was allocated from.
    #[inline]
    pub(crate) fn source(self) -> MemorySource {
        let bits = self.inner.as_usize();
        if bits == usize::MAX {
            MemorySource::Static
        } else if bits == 0 || bits & 1 != 0 {
            MemorySource::Heap
        } else if self.inner.tag() & TAG_PROVIDED != 0 {
            MemorySource::Provided
        } else {
            MemorySource::Pool
        }
    }

    /// Returns whether this buffer's memory is kernel-registered for fixed-buffer I/O.
    ///
    /// - Heap: always `false`.
    /// - Pool: always `true`.
    /// - Provided: depends on whether the group's backing memory is registered.
    #[inline]
    pub(crate) fn is_registered(self) -> bool {
        match self.source() {
            MemorySource::Heap | MemorySource::Static => false,
            MemorySource::Pool => true,
            MemorySource::Provided => self.inner.tag() & TAG_REGISTERED != 0,
        }
    }

    /// Returns the alignment log2 for Heap buffers.
    ///
    /// Returns 0 for default-aligned heap. For DIO heap buffers, returns the
    /// stored alignment exponent (e.g. 9 for 512-byte alignment).
    ///
    /// Only meaningful when `source() == Heap`. For Pool/Provided sources,
    /// alignment is stored on the owner (Allocator/Group) and should be
    /// queried there instead.
    #[inline]
    pub(crate) fn heap_align_log2(self) -> u32 {
        let bits = self.inner.as_usize();
        // Bits 1..6 encode align_log2 (mask off bit 0 and higher bits).
        #[allow(clippy::cast_possible_truncation)]
        {
            ((bits >> 1) & 0x1F) as u32
        }
    }

    /// Returns the `minimum_write_size` log2 for heap-allocated buffers (0 = none).
    pub(crate) fn heap_min_write_log2(self) -> u32 {
        let bits = self.inner.as_usize();
        // Bits 6..11 encode min_write_log2.
        #[allow(clippy::cast_possible_truncation)]
        {
            ((bits >> 6) & 0x1F) as u32
        }
    }

    /// Reconstructs the `Rc<allocator::Inner<...>>`, consuming the strong reference.
    ///
    /// # Safety
    ///
    /// - Source must be `Pool` (debug-asserted).
    /// - Must be called **exactly once** per `OwnerPtr` — pairs with the
    ///   `Rc::into_raw` in `IoBuffer::from_io_memory`. Calling twice is
    ///   UB (double-free). Not calling leaks the Rc.
    #[inline]
    pub(crate) unsafe fn into_allocator_rc(self) -> Rc<allocator::Inner<RegisteredSlice<Aligned>>> {
        debug_assert_eq!(self.source(), MemorySource::Pool);
        // SAFETY: Invariant 3 (Pool): one strong ref was transferred via Rc::into_raw
        // during from_io_memory. This reconstructs it exactly once.
        unsafe { Rc::from_raw(self.inner.ptr().cast()) }
    }

    /// Returns a shared reference to the allocator inner without consuming the Rc.
    ///
    /// # Safety
    ///
    /// - Source must be `Pool`.
    /// - The Rc must still be live (strong count > 0).
    #[inline]
    pub(crate) unsafe fn as_allocator_inner(&self) -> &allocator::Inner<RegisteredSlice<Aligned>> {
        debug_assert_eq!(self.source(), MemorySource::Pool);
        // SAFETY: Caller guarantees source is Pool and Rc is live; ptr is valid.
        unsafe { &*self.inner.ptr().cast() }
    }

    /// Reconstructs the `Group<IoMemory>`, consuming the strong reference.
    ///
    /// # Safety
    ///
    /// - Source must be `Provided` (debug-asserted).
    /// - Must be called **exactly once** per `OwnerPtr` — pairs with the
    ///   `Group::raw_owner` in `chunk_into_buffer`. Calling twice is
    ///   UB (double-free). Not calling leaks the Rc.
    #[inline]
    pub(crate) unsafe fn into_group(self) -> Group<IoMemory> {
        debug_assert_eq!(self.source(), MemorySource::Provided);
        // SAFETY: Caller guarantees source is Provided; ptr was produced by Group::raw_owner.
        unsafe { Group::from_raw_owner(self.inner.ptr()) }
    }

    /// Borrows the Group temporarily without consuming the Rc reference.
    ///
    /// Increments the strong count, then reconstructs. The caller must drop
    /// the returned Group to restore the original refcount.
    ///
    /// # Safety
    ///
    /// - Source must be `Provided`.
    /// - The Rc must still be live.
    #[inline]
    pub(crate) unsafe fn borrow_group(&self) -> Group<IoMemory> {
        debug_assert_eq!(self.source(), MemorySource::Provided);
        let raw = self.inner.ptr();
        // SAFETY: Caller guarantees Rc is live. We increment before from_raw_owner
        // to avoid consuming our reference.
        unsafe {
            Rc::increment_strong_count(raw.cast::<u8>());
            Group::from_raw_owner(raw)
        }
    }

    /// Returns the refcount cell for a provided buffer chunk.
    ///
    /// Uses [`Group::metadata_element_from_raw`] to look up the refcount by
    /// computing the chunk index from pointer arithmetic.
    ///
    /// # Safety
    ///
    /// - Source must be `Provided`.
    /// - The Rc must still be alive.
    /// - `buf_ptr` must point to the start of a chunk within the group.
    #[inline]
    pub(crate) unsafe fn provided_refcount_cell(&self, buf_ptr: NonNull<u8>) -> &Cell<u32> {
        debug_assert_eq!(self.source(), MemorySource::Provided);
        // SAFETY: Caller guarantees Rc is live and buf_ptr is a valid chunk start.
        unsafe { Group::<IoMemory>::metadata_element_from_raw(self.inner.ptr(), buf_ptr) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_heap_default() {
        let p = OwnerPtr::HEAP_DEFAULT;
        assert_eq!(p.source(), MemorySource::Heap);
        assert_eq!(p.heap_align_log2(), 0);
        assert!(!p.is_registered());
    }

    #[test_log::test]
    fn test_heap_aligned_roundtrip() {
        for log2 in 1..=15u8 {
            let p = OwnerPtr::heap(log2, 0);
            assert_eq!(p.source(), MemorySource::Heap, "log2={log2}");
            assert_eq!(p.heap_align_log2(), u32::from(log2), "log2={log2}");
            assert!(!p.is_registered(), "log2={log2}");
            assert!(
                p.inner.as_usize() & 1 != 0,
                "sentinel must be odd for log2={log2}"
            );
        }
    }

    #[test_log::test]
    fn test_pool() {
        let fake = 0x7F00_0000_0040usize as *const ();
        // SAFETY: Synthetic 8-aligned pointer for testing variant discrimination.
        let p = unsafe { OwnerPtr::pool(fake) };
        assert_eq!(p.source(), MemorySource::Pool);
        assert!(p.is_registered());
        assert_eq!(p.inner.ptr(), fake);
    }

    #[test_log::test]
    fn test_provided_not_registered() {
        let fake = 0x7F00_0000_0080usize as *const ();
        // SAFETY: Synthetic 8-aligned pointer for testing variant discrimination.
        let p = unsafe { OwnerPtr::provided(fake, false) };
        assert_eq!(p.source(), MemorySource::Provided);
        assert!(!p.is_registered());
        assert_eq!(p.inner.ptr(), fake);
    }

    #[test_log::test]
    fn test_provided_registered() {
        let fake = 0x7F00_0000_0100usize as *const ();
        // SAFETY: Synthetic 8-aligned pointer for testing variant discrimination.
        let p = unsafe { OwnerPtr::provided(fake, true) };
        assert_eq!(p.source(), MemorySource::Provided);
        assert!(p.is_registered());
        assert_eq!(p.inner.ptr(), fake);
    }

    #[test_log::test]
    fn test_size_is_usize() {
        assert_eq!(
            std::mem::size_of::<OwnerPtr>(),
            std::mem::size_of::<usize>()
        );
    }

    #[test_log::test]
    fn test_no_variant_collision() {
        // Heap sentinels are odd → cannot collide with aligned pointers
        // Pool tag is 0b000 → no bits set
        // Provided tag is 0b010 or 0b110 → bit 1 always set
        // Static is usize::MAX → unique odd sentinel
        let ptr = 0x7FFF_FFFF_FFF8usize as *const ();
        // SAFETY: Synthetic 8-aligned pointer; only testing source() discrimination.
        assert_eq!(unsafe { OwnerPtr::pool(ptr) }.source(), MemorySource::Pool);
        // SAFETY: Synthetic 8-aligned pointer; only testing source() discrimination.
        let prov = unsafe { OwnerPtr::provided(ptr, false) };
        assert_eq!(prov.source(), MemorySource::Provided);
        // SAFETY: Synthetic 8-aligned pointer; only testing source() discrimination.
        let prov_reg = unsafe { OwnerPtr::provided(ptr, true) };
        assert_eq!(prov_reg.source(), MemorySource::Provided);
        assert_eq!(OwnerPtr::heap(12, 0).source(), MemorySource::Heap);
        assert_eq!(OwnerPtr::HEAP_DEFAULT.source(), MemorySource::Heap);
        assert_eq!(OwnerPtr::STATIC.source(), MemorySource::Static);
    }

    #[test_log::test]
    fn test_debug_format() {
        assert!(format!("{:?}", OwnerPtr::HEAP_DEFAULT).contains("Heap"));
        assert!(format!("{:?}", OwnerPtr::heap(9, 0)).contains("512"));
        assert!(format!("{:?}", OwnerPtr::STATIC).contains("Static"));

        let ptr = 0x1000usize as *const ();
        // SAFETY: Synthetic 8-aligned pointer for testing debug output.
        assert!(format!("{:?}", unsafe { OwnerPtr::pool(ptr) }).contains("Pool"));
        // SAFETY: Synthetic 8-aligned pointer for testing debug output.
        let dbg = format!("{:?}", unsafe { OwnerPtr::provided(ptr, true) });
        assert!(dbg.contains("Provided") && dbg.contains("registered"));
    }
}
