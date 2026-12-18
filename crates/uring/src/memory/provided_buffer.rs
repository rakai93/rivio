//! Provided buffer groups for multishot `io_uring` operations.
//!
//! Some `io_uring` operations (e.g. `IORING_OP_RECV_MULTISHOT`, `IORING_OP_ACCEPT_MULTISHOT`)
//! select a destination buffer from a *provided buffer group* that was registered with the
//! kernel in advance. After the kernel completes such an operation it hands ownership of one
//! buffer back to user-space; user-space must re-provide the buffer before the kernel can
//! select it again.
//!
//! This module models that lifecycle through three types:
//!
//! - [`Group<S>`]: owns a contiguous raw memory slice, splits it into equal-sized chunks, and
//!   tracks which chunks are available, currently provided to the kernel, or in use by
//!   user-space code.
//! - [`WeakGroup<S>`]: a non-owning weak reference to a [`Group`], suitable for storing in
//!   contexts where the group may be dropped independently.
//! - [`ProvidedChunk<S>`]: represents a single buffer that the kernel has selected and returned
//!   to user-space. Dropping a [`ProvidedChunk`] automatically returns it to the `Unused` state
//!   so it can be re-provided in a subsequent I/O cycle.
//!
//! # Chunk state machine
//!
//! Each chunk inside a group follows this state machine:
//!
//! ```text
//! Unused --> (provide_buffers) --> Provided --> (kernel selects) --> InUse
//!   ^                                                                  |
//!   +---------------------- (ProvidedChunk dropped) ------------------+
//! ```
//!
//! The executor drives the `Unused -> Provided` transition by calling
//! [`Group::iter_ranges_to_provide`] and then submitting a `ProvideBuffers` operation.
//! The `Provided -> InUse` transition happens when the kernel completes a multishot operation
//! and [`Group::pop`] is called. The `InUse -> Unused` transition happens automatically when
//! the [`ProvidedChunk`] is dropped.

use std::{
    borrow::Cow,
    cell::Cell,
    fmt,
    mem::MaybeUninit,
    ops::Range,
    pin::Pin,
    ptr::NonNull,
    rc::{Rc, Weak},
};

use crate::{
    memory::{
        IntoStableRawSlice, PinnedRawSlice, SplittableRawSlice, StableRawSlice,
        registered_slice::Registered,
    },
    op::ProvidedBufferSource,
    utils::{Mut, MutCell},
};

/// A provided buffer group backed by a single contiguous raw memory slice.
///
/// The slice is split into `total_size / chunk_size` equal-sized chunks. Each chunk can be
/// in one of three states: `Unused`, `Provided` (given to the kernel), or `InUse` (currently
/// held by user-space as a [`ProvidedChunk`]). See the module-level documentation for the
/// full state machine.
///
/// `Group` is reference-counted via [`Rc`], so it can be cloned cheaply. All clones share the
/// same state and observe each other's mutations. A [`WeakGroup`] can be obtained via
/// [`Group::downgrade`] for contexts where the group may outlive the weak handle.
pub struct Group<S: ProvidedBufferSource> {
    inner: Rc<GroupInner<S>>,
}

impl<S: ProvidedBufferSource> Clone for Group<S> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<S: ProvidedBufferSource> fmt::Debug for Group<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Group")
            .field("group_id", &self.inner.group_id)
            .field("chunk_size", &self.inner.chunk_size)
            .finish_non_exhaustive()
    }
}

impl<S: ProvidedBufferSource> PartialEq for Group<S> {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }
}

impl<S: ProvidedBufferSource> From<Group<S>> for Cow<'_, Group<S>> {
    #[inline]
    fn from(value: Group<S>) -> Self {
        Cow::Owned(value)
    }
}

impl<'g, S: ProvidedBufferSource> From<&'g Group<S>> for Cow<'g, Group<S>> {
    #[inline]
    fn from(value: &'g Group<S>) -> Self {
        Cow::Borrowed(value)
    }
}

impl<'g, S: ProvidedBufferSource> From<&'g mut Group<S>> for Cow<'g, Group<S>> {
    #[inline]
    fn from(value: &'g mut Group<S>) -> Self {
        Cow::Borrowed(value)
    }
}

#[derive(Debug)]
struct GroupInner<S: ProvidedBufferSource> {
    /// Size of a single chunk in this group.
    chunk_size: u32,
    /// The group's ID.
    group_id: u16,
    /// Kernel-registered buffer index of the backing memory, if registered.
    registered_index: Option<i32>,
    /// The group's start address.
    start: NonNull<MaybeUninit<u8>>,
    /// Set when any chunk transitions to `Unused` (i.e. needs to be re-provided).
    /// Cleared by [`Group::iter_ranges_to_provide`]. Allows the executor to skip
    /// the expensive state scan when no chunks have been returned since the last cycle.
    needs_reprovide: Cell<bool>,
    mutable: MutCell<GroupInnerMut<S>>,
    /// Per-group metadata provided by the [`ProvidedBufferSource`] implementation.
    metadata: S::Metadata,
}

#[derive(Debug)]
struct GroupInnerMut<S> {
    /// The slice that spans the entire group.
    slice: S,
    /// State of all chunks in this group.
    states: Box<[ChunkState]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkState {
    /// The chunk is currently unused and should be provided to the kernel.
    Unused,
    /// The chunk is provided but was not yet selected.
    Provided,
    /// The chunk is currently in use.
    InUse,
}

impl<S: ProvidedBufferSource> Group<S> {
    /// Constructs a new provided buffer group by splitting `slice` into chunks of `chunk_size` bytes.
    ///
    /// The group will contain `total_size / chunk_size` chunks (integer division; any trailing
    /// bytes that do not fill a complete chunk are silently ignored). All chunks start in the
    /// `Unused` state.
    ///
    /// # Panics
    ///
    /// This method panics if `chunk_size` is larger than the total slice's size (i.e. zero
    /// full chunks would result).
    pub fn new(
        slice: impl IntoStableRawSlice<StableRawSlice = S>,
        chunk_size: u32,
        group_id: u16,
    ) -> Self {
        let mut slice = slice.into_stable_raw_slice();
        let total_size = slice.get_pinned_slice().len();
        let num_chunks = total_size / chunk_size as usize;
        assert!(
            num_chunks > 0,
            "chunk size larger than slice length in `Group::new`"
        );
        let registered_index = None;
        let start = slice.get_pinned_slice_mut().as_non_null().cast();

        let states = std::iter::repeat_n(ChunkState::Unused, num_chunks).collect();
        let metadata = S::create_metadata(num_chunks);
        Self {
            inner: Rc::new(GroupInner {
                chunk_size,
                group_id,
                registered_index,
                start,
                needs_reprovide: Cell::new(true),
                mutable: MutCell::new(GroupInnerMut { slice, states }),
                metadata,
            }),
        }
    }

    /// Constructs a new group, recording the registered buffer index of the backing memory.
    ///
    /// Use this when the slice is backed by kernel-registered memory and you need
    /// [`registered_index`](Self::registered_index) to return `Some(index)`.
    ///
    /// # Panics
    ///
    /// Panics if `chunk_size` is larger than the slice's total size.
    pub fn new_registered(
        slice: impl IntoStableRawSlice<StableRawSlice = S>,
        chunk_size: u32,
        group_id: u16,
        registered_index: Option<i32>,
    ) -> Self {
        let mut slice = slice.into_stable_raw_slice();
        let total_size = slice.get_pinned_slice().len();
        let num_chunks = total_size / chunk_size as usize;
        assert!(
            num_chunks > 0,
            "chunk size larger than slice length in `Group::new_registered`"
        );
        let start = slice.get_pinned_slice_mut().as_non_null().cast();

        let states = std::iter::repeat_n(ChunkState::Unused, num_chunks).collect();
        let metadata = S::create_metadata(num_chunks);
        Self {
            inner: Rc::new(GroupInner {
                chunk_size,
                group_id,
                registered_index,
                start,
                needs_reprovide: Cell::new(true),
                mutable: MutCell::new(GroupInnerMut { slice, states }),
                metadata,
            }),
        }
    }

    /// Creates a weak handle to this group.
    ///
    /// The [`WeakGroup`] does not prevent the group from being dropped. Upgrade it back
    /// to a strong [`Group`] reference with [`WeakGroup::upgrade`].
    pub fn downgrade(&self) -> WeakGroup<S> {
        WeakGroup {
            inner: Rc::downgrade(&self.inner),
        }
    }

    /// Returns the number of chunks in this group.
    #[inline]
    pub fn num_chunks(&self) -> usize {
        // TODO: Does this work without a borrow?
        self.inner.mutable.borrow_mut().states.len()
    }

    /// Returns the size of chunks inside this group.
    #[inline]
    pub fn chunk_size(&self) -> u32 {
        self.inner.chunk_size
    }

    /// Returns the ID assigned to this group.
    #[inline]
    pub fn group_id(&self) -> u16 {
        self.inner.group_id
    }

    /// Returns the registered buffer index of the backing memory, if registered.
    #[inline]
    pub fn registered_index(&self) -> Option<i32> {
        self.inner.registered_index
    }

    /// Returns true if any of the buffers inside this group is currently provided to the kernel.
    pub fn has_provided_buffer(&self) -> bool {
        let mutable = self.inner.mutable.borrow_mut();
        mutable
            .states
            .iter()
            .any(|state| matches!(state, ChunkState::Provided))
    }

    /// Marks all chunks in this group as provided.
    ///
    /// This is only useful for testing.
    #[cfg(feature = "testing")]
    pub fn mark_all_as_provided(&self) {
        let mut mutable = self.inner.mutable.borrow_mut();
        for state in &mut mutable.states {
            *state = ChunkState::Provided;
        }
    }

    /// Returns the start address of the entire memory region covered by this group.
    pub fn start(&self) -> NonNull<MaybeUninit<u8>> {
        self.inner.start
    }

    /// Transitions the chunks in `range` from `Unused` to `Provided`.
    ///
    /// This is called after submitting a `ProvideBuffers` `io_uring` operation for the
    /// corresponding chunk range so that the internal bookkeeping stays in sync with the
    /// kernel's view of available buffers.
    ///
    /// # Panics
    ///
    /// Panics if any chunk in `range` is not currently in the `Unused` state, or if `range`
    /// is out of bounds.
    #[cfg(not(feature = "testing"))]
    pub(crate) fn provide_buffers(&self, range: Range<usize>) {
        self.provide_buffers_inner(range);
    }

    /// Transitions the chunks in `range` from `Unused` to `Provided`.
    ///
    /// This is called after submitting a `ProvideBuffers` `io_uring` operation for the
    /// corresponding chunk range so that the internal bookkeeping stays in sync with the
    /// kernel's view of available buffers.
    ///
    /// # Panics
    ///
    /// Panics if any chunk in `range` is not currently in the `Unused` state, or if `range`
    /// is out of bounds.
    #[cfg(feature = "testing")]
    pub fn provide_buffers(&self, range: Range<usize>) {
        self.provide_buffers_inner(range);
    }

    fn provide_buffers_inner(&self, range: Range<usize>) {
        let mut mutable = self.inner.mutable.borrow_mut();
        assert!(
            mutable.states[range.clone()]
                .iter()
                .all(|state| *state == ChunkState::Unused),
            "cannot provide chunks as not all requested chunks are currently unused",
        );

        for state in &mut mutable.states[range.clone()] {
            *state = ChunkState::Provided;
        }
    }

    /// Pops a chunk from this group.
    ///
    /// # Panics
    ///
    /// This method panics if the index is out of bounds or if the requested chunk is not currently provided.
    pub fn pop(&self, index: usize) -> ProvidedChunk<S> {
        let mut mutable = self.inner.mutable.borrow_mut();
        assert_eq!(
            mutable.states[index],
            ChunkState::Provided,
            "trying to pop a buffer that was not yet provided to the kernel"
        );
        mutable.states[index] = ChunkState::InUse;

        let slice = mutable.subslice(index, self.inner.chunk_size as usize);
        // SAFETY:
        // * We took care of bookkeeping, the chunk is not acquired twice
        // * The returned provided chunk keeps a strong reference to the owning slice,
        //   so the slice will outlive the chunk.
        let chunk = unsafe { mutable.slice.chunk(slice) };
        ProvidedChunk {
            chunk,
            group: self.clone(),
        }
    }

    /// Provides an empty chunk.
    ///
    /// This is useful if an operation using "provided buffers" returns without data,
    /// but some result needs to be sent to the caller.
    pub fn empty_chunk(&self) -> ProvidedChunk<S> {
        let mutable = self.inner.mutable.borrow_mut();
        let chunk = mutable.slice.empty_chunk();
        ProvidedChunk {
            chunk,
            group: self.clone(),
        }
    }

    /// Returns `true` if any chunk has been returned to `Unused` since the last
    /// call to [`Self::iter_ranges_to_provide`] (or since construction).
    ///
    /// This allows callers to skip the expensive state scan when no buffers need
    /// re-providing.
    #[inline]
    pub fn needs_reprovide(&self) -> bool {
        self.inner.needs_reprovide.get()
    }

    /// Iterates over ranges that can be provided to the kernel.
    ///
    /// Clears the dirty flag so that [`Self::needs_reprovide`] returns `false`
    /// until the next chunk is returned to `Unused`.
    ///
    /// Note that the returned iterator holds a borrow on the group's internal shared state,
    /// so trying to perform other operations of this group or a clone of it while
    /// the iterator is alive will cause a panic.
    #[inline]
    pub fn iter_ranges_to_provide(&self) -> impl Iterator<Item = Range<usize>> + '_ {
        self.inner.needs_reprovide.set(false);
        ProvideRangesIter {
            group: self.inner.mutable.borrow_mut(),
            next: 0,
        }
    }

    /// Returns a chunk to the group using only its data pointer.
    ///
    /// This computes the chunk index from pointer arithmetic
    /// (`(ptr - group_start) / chunk_size`) and transitions it to `Unused`.
    ///
    /// # Safety
    ///
    /// - `ptr` must point to the start of a chunk that was previously taken from this group.
    /// - The chunk must currently be in the `InUse` state.
    pub unsafe fn return_chunk_by_ptr(&self, ptr: NonNull<u8>) {
        let start = self.inner.start.as_ptr().cast::<u8>() as usize;
        let chunk_ptr = ptr.as_ptr() as usize;
        debug_assert!(chunk_ptr >= start, "ptr is before group start");
        let offset = chunk_ptr - start;
        let index = offset / self.inner.chunk_size as usize;

        let mut mutable = self.inner.mutable.borrow_mut();
        debug_assert!(
            index < mutable.states.len(),
            "chunk index {index} out of bounds (group has {} chunks)",
            mutable.states.len()
        );
        mutable.states[index] = ChunkState::Unused;
        self.inner.needs_reprovide.set(true);
    }

    /// Returns a raw pointer suitable for use as an `IoBuffer` `owner` field.
    ///
    /// The returned pointer is the result of `Rc::into_raw` on a clone of the inner
    /// allocation. The caller takes ownership of one strong reference and must
    /// eventually call `Rc::from_raw` to release it.
    #[inline]
    pub fn raw_owner(&self) -> *const () {
        let raw = Rc::into_raw(self.inner.clone());
        raw.cast()
    }

    /// Reconstructs a `Group` from a raw owner pointer previously obtained via
    /// [`raw_owner`](Self::raw_owner).
    ///
    /// Callers can wrap the returned group into [`ManuallyDrop`](std::mem::ManuallyDrop)
    /// to obtain a temporary borrow without incrementing or decrementing the inner reference
    /// counts. This is useful to temporary access.
    ///
    /// # Safety
    ///
    /// - `ptr` must have been obtained from `raw_owner` on a `Group<S>`.
    /// - The strong reference count must not have been decremented for this pointer yet.
    #[inline]
    pub unsafe fn from_raw_owner(ptr: *const ()) -> Self {
        // SAFETY: Caller guarantees ptr came from raw_owner.
        let inner = unsafe { Rc::from_raw(ptr.cast::<GroupInner<S>>()) };
        Self { inner }
    }

    /// Wraps a [`ProvidedChunk`] in the buffer type defined by the source's [`ProvidedBufferSource`]
    /// implementation, delegating to the inner slice.
    pub(crate) fn chunk_into_buffer(&self, chunk: ProvidedChunk<S>) -> S::Buffer {
        self.inner
            .mutable
            .borrow_mut()
            .slice
            .chunk_into_buffer(chunk)
    }

    /// Returns a reference to the group's metadata.
    #[inline]
    pub fn metadata(&self) -> &S::Metadata {
        &self.inner.metadata
    }

    /// Looks up a metadata element by buffer pointer from a raw owner pointer.
    ///
    /// Computes the chunk index from `buf_ptr` and indexes into the metadata.
    ///
    /// # Safety
    ///
    /// - `raw_owner` must have been obtained from [`raw_owner()`](Self::raw_owner) on this group.
    /// - The Rc must still be alive (strong count > 0).
    /// - `buf_ptr` must point to the start of a chunk within this group.
    /// - The returned reference must not outlive the Rc.
    pub unsafe fn metadata_element_from_raw<'a, E>(
        raw_owner: *const (),
        buf_ptr: NonNull<u8>,
    ) -> &'a E
    where
        S: 'a,
        S::Metadata: AsRef<[E]>,
    {
        // SAFETY: Caller guarantees raw_owner points to a valid, live GroupInner.
        let inner: &GroupInner<S> = unsafe { &*raw_owner.cast() };
        let start = inner.start.as_ptr().cast::<u8>() as usize;
        let index = (buf_ptr.as_ptr() as usize - start) / inner.chunk_size as usize;
        &inner.metadata.as_ref()[index]
    }
}

impl<B: SplittableRawSlice> GroupInnerMut<B> {
    /// Returns a subslice covering one buffer as described by the given index.
    #[inline]
    fn subslice(&mut self, index: usize, size: usize) -> NonNull<PinnedRawSlice> {
        self.slice
            .get_pinned_slice_mut()
            .subslice_mut(index * size..(index + 1) * size)
            .as_non_null()
    }

    /// Returns the index of a chunk that was created using the subslice method above.
    ///
    /// # Safety
    ///
    /// The chunk must be one that was created using a subslice from [`GroupInnerMut::subslice`].
    unsafe fn index_of_chunk(&self, chunk: &B::Chunk, size: usize) -> usize {
        let self_ptr = self.slice.get_pinned_slice().as_ptr();
        let chunk_ptr = chunk.get_pinned_slice().as_ptr();
        // SAFETY: The caller ensures that the chunk was created by us, so it is a subslice
        // and thus the offset must be unsigned.
        unsafe { chunk_ptr.offset_from_unsigned(self_ptr) / size }
    }
}

/// A weak, non-owning reference to a provided buffer group.
///
/// Obtained via [`Group::downgrade`]. Does not prevent the group from being deallocated.
/// Call [`WeakGroup::upgrade`] to attempt to obtain a strong [`Group`] reference; this
/// returns `None` if all strong references have already been dropped.
#[derive(Debug)]
pub struct WeakGroup<B: ProvidedBufferSource> {
    inner: Weak<GroupInner<B>>,
}

impl<B: ProvidedBufferSource> WeakGroup<B> {
    /// Attempt to upgrade the weak handle to a strong one, if the group is still alive.
    pub fn upgrade(&self) -> Option<Group<B>> {
        Some(Group {
            inner: self.inner.upgrade()?,
        })
    }
}

/// Internal iterator that yields contiguous ranges of `Unused` chunks.
///
/// Used by [`Group::iter_ranges_to_provide`] to determine which chunks can be submitted to
/// the kernel in a single `ProvideBuffers` operation. Consecutive `Unused` chunks are merged
/// into a single range to minimise the number of `io_uring` submissions.
///
/// This struct holds a borrow on the group's shared mutable state, so no other operation on
/// the group (or any clone of it) may be performed while the iterator is alive.
struct ProvideRangesIter<'g, B> {
    group: Mut<'g, GroupInnerMut<B>>,
    next: usize,
}

impl<B> ProvideRangesIter<'_, B> {
    fn next_start(&mut self) -> Option<usize> {
        loop {
            match self.group.states.get(self.next) {
                Some(ChunkState::Unused) => {
                    let start = self.next;
                    self.next += 1;
                    return Some(start);
                }
                Some(_) => self.next += 1,
                None => return None,
            }
        }
    }

    fn next_end(&mut self) -> usize {
        loop {
            match self.group.states.get(self.next) {
                Some(ChunkState::Unused) => self.next += 1,
                Some(_) => {
                    let end = self.next;
                    self.next += 1;
                    return end;
                }
                None => return self.next,
            }
        }
    }
}

impl<B> Iterator for ProvideRangesIter<'_, B> {
    type Item = Range<usize>;

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.next_start()?;
        let end = self.next_end();
        Some(start..end)
    }
}

/// A single buffer that the kernel has selected from a provided buffer group.
///
/// A `ProvidedChunk` is obtained by calling [`Group::pop`] after the kernel completes a
/// multishot operation (e.g. `IORING_OP_RECV_MULTISHOT`). It represents one chunk of raw
/// memory whose state has been transitioned from `Provided` to `InUse`.
///
/// When this value is dropped, the chunk is automatically returned to the `Unused` state in
/// the parent group so it can be re-provided to the kernel in a subsequent I/O cycle.
///
/// The chunk only represents raw memory; to read data written into it by the kernel, wrap it
/// in a buffer type such as [`Cursor`](crate::prelude::Cursor) and set the appropriate length.
#[derive(Debug)]
pub struct ProvidedChunk<B: ProvidedBufferSource> {
    chunk: B::Chunk,
    group: Group<B>,
}

impl<B: ProvidedBufferSource> fmt::Pointer for ProvidedChunk<B>
where
    B::Chunk: fmt::Pointer,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Pointer::fmt(&self.chunk, f)
    }
}

impl<B: ProvidedBufferSource> ProvidedChunk<B> {
    /// Returns a reference to the inner chunk.
    #[inline]
    pub fn get_ref(&self) -> &B::Chunk {
        &self.chunk
    }

    /// Returns a reference to the group this chunk belongs to.
    #[inline]
    pub fn group(&self) -> &Group<B> {
        &self.group
    }
}

// SAFETY: A chunk is always required to implement `StableRawSlice` and we only forward calls
unsafe impl<B: ProvidedBufferSource> StableRawSlice for ProvidedChunk<B> {
    #[inline]
    fn get_pinned_slice(&self) -> &PinnedRawSlice {
        self.chunk.get_pinned_slice()
    }

    #[inline]
    fn get_pinned_slice_mut(&mut self) -> Pin<&mut PinnedRawSlice> {
        self.chunk.get_pinned_slice_mut()
    }
}

// If a chunk implements `Registered`, so does the provided chunk
impl<B: ProvidedBufferSource> Registered for ProvidedChunk<B>
where
    B::Chunk: Registered,
{
    #[inline]
    fn index(&self) -> Option<i32> {
        self.chunk.index()
    }
}

impl<B: ProvidedBufferSource> Drop for ProvidedChunk<B> {
    fn drop(&mut self) {
        let mut mutable = self.group.inner.mutable.borrow_mut();
        if !self.chunk.ptr_eq(&mutable.slice.empty_chunk()) {
            // SAFETY: Chunk was created from this object and checked to not be the empty chunk.
            let index =
                unsafe { mutable.index_of_chunk(&self.chunk, self.chunk.get_pinned_slice().len()) };
            mutable.states[index] = ChunkState::Unused;
            self.group.inner.needs_reprovide.set(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::memory::registered_slice::RegisteredSlice;

    use super::*;

    #[test_log::test]
    fn test_new() {
        let mut vec = vec![0u8; 13];
        let addr = vec.as_mut_ptr().cast::<MaybeUninit<u8>>();
        let group = Group::new(vec, 3, 0);
        assert_eq!(
            group.chunk_size(),
            3,
            "chunk_size should match constructor argument"
        );
        assert_eq!(group.num_chunks(), 4, "13 bytes / 3 = 4 full chunks");
        assert_eq!(
            group.group_id(),
            0,
            "group_id should match constructor argument"
        );
        assert_eq!(
            group.start().as_ptr(),
            addr,
            "start pointer should reference the allocated memory"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "chunk size larger than slice length in `Group::new`")]
    fn test_new_chunk_size_too_large() {
        let _ = Group::new(vec![0u8; 12], 16, 0);
    }

    #[test_log::test]
    fn test_debug_shows_group_id_and_chunk_size() {
        let group = Group::new(vec![0u8; 12], 3, 7);
        let debug = format!("{group:?}");
        assert!(
            debug.contains("chunk_size: 3"),
            "Debug should show chunk_size"
        );
        assert!(debug.contains("group_id: 7"), "Debug should show group_id");
    }

    #[test_log::test]
    fn test_clone_shares_state_with_original() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let clone = group.clone();
        assert_eq!(group, clone, "clone should be equal to original");

        // State changes through one handle are visible through the other
        group.provide_buffers(0..4);
        assert!(
            clone.has_provided_buffer(),
            "clone should observe state changes made through original"
        );
    }

    #[test_log::test]
    fn test_two_distinct_groups_are_not_equal() {
        let group1 = Group::new(vec![0u8; 12], 3, 0);
        let group2 = Group::new(vec![0u8; 12], 3, 0);
        assert_ne!(
            group1, group2,
            "two independently created groups should not be equal"
        );
    }

    #[test_log::test]
    fn test_owned_into_cow() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let original = group.clone();
        let cow: Cow<'_, Group<_>> = group.into();
        assert_eq!(*cow, original, "Cow::Owned should wrap the group by value");
    }

    #[test_log::test]
    fn test_ref_into_cow() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let cow: Cow<'_, Group<_>> = (&group).into();
        assert_eq!(*cow, group, "Cow::Borrowed should reference the same group");
    }

    #[test_log::test]
    fn test_mut_ref_into_cow() {
        let mut group = Group::new(vec![0u8; 12], 3, 0);
        let original = group.clone();
        let cow: Cow<'_, Group<_>> = (&mut group).into();
        assert_eq!(
            cow.into_owned(),
            original,
            "Cow from &mut should borrow and allow owned conversion"
        );
    }

    #[test_log::test]
    fn test_downgrade_upgrade_while_alive() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let weak = group.downgrade();
        let upgraded = weak
            .upgrade()
            .expect("upgrade should succeed while group is alive");
        assert_eq!(
            group, upgraded,
            "upgraded group should refer to the same underlying group"
        );
    }

    #[test_log::test]
    fn test_downgrade_upgrade_fails_after_drop() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let weak = group.downgrade();
        drop(group);
        assert!(
            weak.upgrade().is_none(),
            "upgrade should fail after all strong references are dropped"
        );
    }

    #[test_log::test]
    fn test_has_no_provided_buffers_initially() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        assert!(
            !group.has_provided_buffer(),
            "freshly created group should have no provided buffers"
        );
    }

    #[test_log::test]
    fn test_has_provided_buffers_after_marking() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.mark_all_as_provided();
        assert!(
            group.has_provided_buffer(),
            "group should have provided buffers after marking all"
        );
    }

    #[test_log::test]
    fn test_has_no_provided_buffers_once_all_popped() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.mark_all_as_provided();
        let _c0 = group.pop(0);
        let _c1 = group.pop(1);
        let _c2 = group.pop(2);
        let _c3 = group.pop(3);
        assert!(
            !group.has_provided_buffer(),
            "popping all chunks moves them to InUse, leaving none as Provided"
        );
    }

    #[test_log::test]
    fn test_provide_buffers_enables_pop() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.provide_buffers(1..3);

        // Chunks in [1, 3) can be popped; others still can't
        let _chunk1 = group.pop(1);
        let _chunk2 = group.pop(2);
    }

    #[test_log::test]
    #[should_panic(
        expected = "cannot provide chunks as not all requested chunks are currently unused"
    )]
    fn test_provide_already_provided_panics() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.provide_buffers(0..2);
        group.provide_buffers(1..3);
    }

    #[test_log::test]
    #[should_panic(expected = "range end index 5 out of range for slice of length 4")]
    fn test_provide_out_of_bounds_panics() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.provide_buffers(4..5);
    }

    #[rstest::rstest]
    #[case::first(0)]
    #[case::middle(1)]
    #[case::last(3)]
    #[test_log::test]
    fn test_pop_chunk_points_to_correct_memory(#[case] index: usize) {
        let slice = vec![0u8; 12].into_stable_raw_slice();
        let slice_addr = slice.get_pinned_slice().as_ptr();
        let group = Group::new(slice, 3, 0);
        group.mark_all_as_provided();

        let mut chunk = group.pop(index);
        let chunk_slice = chunk.get_ref().get_pinned_slice();
        // SAFETY: still within the allocation
        let expected_ptr = unsafe { slice_addr.byte_add(index * 3) };
        assert_eq!(
            chunk_slice.as_ptr(),
            expected_ptr,
            "chunk should start at offset index*chunk_size within the group"
        );
        assert_eq!(chunk_slice.len(), 3, "chunk should have the correct size");
        assert_eq!(
            chunk.get_pinned_slice().len(),
            3,
            "StableRawSlice should report the correct size"
        );
        assert_eq!(
            chunk.get_pinned_slice_mut().len(),
            3,
            "mutable StableRawSlice should report the correct size"
        );
        assert_eq!(
            chunk.get_pinned_slice().as_ptr(),
            chunk.get_pinned_slice_mut().as_ptr(),
            "immutable and mutable pinned slices should point to the same memory"
        );
    }

    #[test_log::test]
    fn test_chunk_returns_to_pool_when_dropped() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.provide_buffers(0..1);
        let chunk = group.pop(0);
        // While held, the chunk cannot be provided again
        drop(chunk);
        // After drop, the chunk is Unused and can be provided and popped again
        group.provide_buffers(0..1);
        let _repoped = group.pop(0);
    }

    #[test_log::test]
    #[should_panic(expected = "trying to pop a buffer that was not yet provided to the kernel")]
    fn test_pop_not_provided_panics() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let _ = group.pop(0);
    }

    #[test_log::test]
    fn test_chunk_pointer_format_shows_slice_start() {
        let vec = vec![0u8; 32];
        let addr = vec.as_ptr();
        let group = Group::new(vec, 3, 0);
        group.mark_all_as_provided();
        let chunk = group.pop(0);
        assert_eq!(
            format!("{addr:p}"),
            format!("{chunk:p}"),
            "pointer format should show the start of the chunk's memory region"
        );
    }

    #[test_log::test]
    fn test_chunk_registered_index_propagates() {
        let registered = RegisteredSlice::new_raw(vec![0u8; 16], 3);
        let group = Group::new(registered, 8, 0);
        group.mark_all_as_provided();
        let chunk = group.pop(0);
        assert_eq!(
            chunk.index(),
            Some(3),
            "chunk should carry the registered buffer index from its source slice"
        );
    }

    #[test_log::test]
    fn test_empty_chunk_has_zero_length() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let chunk = group.empty_chunk();
        assert!(
            chunk.get_pinned_slice().is_empty(),
            "empty_chunk should produce a zero-length slice"
        );
    }

    #[test_log::test]
    fn test_empty_chunk_drop_does_not_corrupt_state() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let chunk = group.empty_chunk();
        drop(chunk);
        // State should be intact after dropping the empty sentinel chunk
        group.provide_buffers(0..4);
        assert!(
            group.has_provided_buffer(),
            "state should be intact after dropping empty chunk"
        );
    }

    #[test_log::test]
    fn test_iter_ranges_full_slice_returns_single_range() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        let ranges = group.iter_ranges_to_provide().collect::<Vec<_>>();
        assert_eq!(
            ranges,
            vec![0..4],
            "all unused chunks should form one contiguous range"
        );
    }

    #[test_log::test]
    fn test_iter_ranges_with_gap_returns_two_ranges() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.provide_buffers(1..3);
        let ranges = group.iter_ranges_to_provide().collect::<Vec<_>>();
        assert_eq!(
            ranges,
            vec![0..1, 3..4],
            "provided chunks create gaps between unused ranges"
        );
    }

    #[test_log::test]
    fn test_iter_ranges_empty_when_all_provided() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.mark_all_as_provided();
        let ranges = group.iter_ranges_to_provide().collect::<Vec<_>>();
        let empty: Vec<Range<usize>> = vec![];
        assert_eq!(
            ranges, empty,
            "no unused chunks means nothing to iterate over"
        );
    }

    #[test_log::test]
    fn test_chunk_drop_while_multiple_active() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.provide_buffers(0..4);
        let _chunk0 = group.pop(0);
        let chunk1 = group.pop(1);
        let _chunk2 = group.pop(2);

        // Drop the middle chunk — others stay active
        drop(chunk1);

        // chunk1's slot is back to Unused; chunk0 and chunk2 remain InUse
        // Verify by re-providing and re-popping chunk1's slot only
        group.provide_buffers(1..2);
        let _repoped1 = group.pop(1);
    }

    #[test_log::test]
    fn test_needs_reprovide_true_after_construction() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        assert!(
            group.needs_reprovide(),
            "newly constructed group has Unused chunks that need providing"
        );
    }

    #[test_log::test]
    fn test_needs_reprovide_cleared_by_iter_ranges() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        // Consume the iterator to trigger the scan
        let _ranges: Vec<_> = group.iter_ranges_to_provide().collect();
        assert!(
            !group.needs_reprovide(),
            "flag should be cleared after iter_ranges_to_provide"
        );
    }

    #[test_log::test]
    fn test_needs_reprovide_set_on_chunk_drop() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        group.mark_all_as_provided();
        // Clear the flag
        let _: Vec<_> = group.iter_ranges_to_provide().collect();
        assert!(
            !group.needs_reprovide(),
            "flag should be cleared after iter_ranges_to_provide"
        );

        // Pop a chunk and drop it — transitions InUse → Unused
        let chunk = group.pop(0);
        assert!(
            !group.needs_reprovide(),
            "popping alone does not set the flag"
        );
        drop(chunk);
        assert!(
            group.needs_reprovide(),
            "dropping a chunk should set needs_reprovide"
        );
    }

    #[test_log::test]
    fn test_needs_reprovide_not_set_on_empty_chunk_drop() {
        let group = Group::new(vec![0u8; 12], 3, 0);
        // Clear the flag
        let _: Vec<_> = group.iter_ranges_to_provide().collect();
        assert!(
            !group.needs_reprovide(),
            "flag should be cleared after iter_ranges_to_provide"
        );

        let empty = group.empty_chunk();
        drop(empty);
        assert!(
            !group.needs_reprovide(),
            "dropping the empty sentinel chunk should not set the flag"
        );
    }
}
