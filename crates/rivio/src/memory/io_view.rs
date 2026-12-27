//! Immutable, reference-counted buffer views for zero-copy sharing.

use std::fmt;
use std::mem::ManuallyDrop;
use std::ops::{Bound, Deref, RangeBounds};
use std::pin::Pin;

use bytes::{Buf, BufMut};
use rivio_uring::op::{
    IntoSendKind, IntoWriteKind, KernelResidual, ResumableSendKind, ResumableWriteKind,
    UsingBufRegistered, using_buf_registered,
};

use super::io::IoBuffer;
use super::io_owner::MemorySource;
use crate::utils::PowerOfTwo;

/// An immutable, cheaply-clonable view into an [`IoBuffer`]'s memory.
///
/// Created via [`IoBuffer::freeze()`]. Supports zero-copy slicing via [`slice()`](Self::slice).
///
/// `Clone` is O(1): increments a non-atomic `u32` refcount. The refcount is stored in-band
/// (last 4 bytes of the allocation) for heap/pool buffers, or in a group-side metadata array
/// for provided buffers. Static views (`allocated_len == 0`, `owner == STATIC`) skip
/// refcounting entirely — Clone and Drop are no-ops.
///
/// When the last clone is dropped, the backing memory is freed (heap), returned to the pool,
/// or returned to the provided buffer group — exactly like dropping an [`IoBuffer`].
#[repr(transparent)]
pub struct IoBufferView(pub(super) ManuallyDrop<IoBuffer>);

const _: () = assert!(std::mem::size_of::<IoBufferView>() == 32);

impl IoBufferView {
    /// Returns the number of readable bytes in this view.
    #[inline]
    pub fn len(&self) -> usize {
        (self.0.initialized - self.0.pos) as usize
    }

    /// Returns `true` if this view has no readable bytes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.pos == self.0.initialized
    }

    /// Returns a sub-view sharing the same backing memory.
    ///
    /// The range is relative to the current view (not the allocation start).
    ///
    /// # Panics
    ///
    /// Panics if the range is out of bounds.
    #[must_use]
    pub fn slice(&self, range: impl RangeBounds<usize>) -> Self {
        let len = self.len();
        let start = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => n + 1,
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&n) => n + 1,
            Bound::Excluded(&n) => n,
            Bound::Unbounded => len,
        };
        assert!(
            start <= end && end <= len,
            "IoBufferView::slice out of bounds: {start}..{end} on view of length {len}"
        );
        let mut view = self.clone();
        // SAFETY: ManuallyDrop<IoBuffer> fields are accessible and these adjustments
        // maintain the invariant pos <= initialized <= allocated_len.
        #[allow(clippy::cast_possible_truncation)] // bounded by assert above
        {
            view.0.pos = self.0.pos + start as u32;
            view.0.initialized = self.0.pos + end as u32;
        }
        view
    }

    /// Returns an empty view with no backing allocation.
    ///
    /// The returned view has `remaining() == 0` and `is_empty() == true`.
    /// This is useful as a sentinel value to signal body completion.
    #[must_use]
    pub const fn empty() -> Self {
        Self(ManuallyDrop::new(IoBuffer::empty()))
    }

    /// Creates an immutable view by copying a byte slice.
    ///
    /// Allocates enough memory for the data plus in-band refcount overhead, copies
    /// the slice, and freezes — avoiding the reallocation that
    /// [`IoBuffer::copy_from_slice`]`(data).freeze()` would trigger on a full buffer.
    #[must_use]
    pub fn copy_from_slice(data: &[u8]) -> Self {
        let mut buf = IoBuffer::alloc_from_current(data.len() + 4, None);
        buf.put_slice(data);
        buf.freeze()
    }

    /// Creates an immutable view wrapping a static byte slice without allocation.
    ///
    /// Clone and Drop are no-ops since the backing memory has static lifetime.
    ///
    /// # Panics
    ///
    /// Panics if `data.len()` exceeds `u32::MAX`.
    #[must_use]
    #[inline]
    pub fn from_static(data: &'static [u8]) -> Self {
        IoBuffer::from_static(data).freeze()
    }

    /// Creates an immutable view wrapping a static string slice without allocation.
    ///
    /// Equivalent to [`IoBufferView::from_static(data.as_bytes())`](Self::from_static).
    /// Clone and Drop are no-ops since the backing memory has static lifetime.
    ///
    /// # Panics
    ///
    /// Panics if `data.len()` exceeds `u32::MAX`.
    #[must_use]
    #[inline]
    pub fn from_static_str(data: &'static str) -> Self {
        Self::from_static(data.as_bytes())
    }

    #[allow(clippy::inline_always)] // profiled hot path: called on every IoBufferView clone
    #[inline(always)]
    pub(super) fn increment_refcount(&self) {
        if self.0.allocated_len == 0 {
            return;
        }
        match self.0.owner.source() {
            MemorySource::Heap | MemorySource::Pool => {
                let rc = self.inband_refcount_ptr();
                // SAFETY: The refcount is within bounds (guaranteed by freeze()) and we
                // are the only thread (thread-per-core, !Send).
                unsafe {
                    let count = rc.read_unaligned();
                    rc.write_unaligned(count + 1);
                }
            }
            MemorySource::Provided => {
                // SAFETY: owner is Provided and Rc is alive (refcount > 0).
                let cell = unsafe { self.0.owner.provided_refcount_cell(self.0.ptr) };
                cell.set(cell.get() + 1);
            }
            // SAFETY: Static views always have allocated_len == 0 and early-return above.
            MemorySource::Static => unreachable!(),
        }
    }

    #[allow(clippy::inline_always)] // profiled hot path: called on every IoBufferView drop
    #[inline(always)]
    pub(super) fn decrement_refcount_is_last(&self) -> bool {
        if self.0.allocated_len == 0 {
            return false;
        }
        match self.0.owner.source() {
            MemorySource::Heap | MemorySource::Pool => {
                let rc = self.inband_refcount_ptr();
                // SAFETY: Same as increment_refcount.
                let count = unsafe { rc.read_unaligned() };
                if count == 1 {
                    return true;
                }
                // SAFETY: ptr is valid and we are the only thread accessing it.
                unsafe { rc.write_unaligned(count - 1) };
                false
            }
            MemorySource::Provided => {
                // SAFETY: owner is Provided and Rc is alive.
                let cell = unsafe { self.0.owner.provided_refcount_cell(self.0.ptr) };
                let count = cell.get();
                if count == 1 {
                    cell.set(0);
                    return true;
                }
                cell.set(count - 1);
                false
            }
            // SAFETY: Static views always have allocated_len == 0 and early-return above.
            MemorySource::Static => unreachable!(),
        }
    }

    #[inline]
    fn inband_refcount_ptr(&self) -> *mut u32 {
        // SAFETY: ptr + allocated_len - 4 is within the allocation (guaranteed by freeze()).
        unsafe {
            self.0
                .ptr
                .as_ptr()
                .add(self.0.allocated_len as usize - 4)
                .cast()
        }
    }
}

impl Clone for IoBufferView {
    #[allow(clippy::inline_always)] // profiled hot path: 32-byte copy + refcount bump
    #[inline(always)]
    fn clone(&self) -> Self {
        self.increment_refcount();
        // Bitwise copy of all fields — both views reference the same allocation.
        Self(ManuallyDrop::new(IoBuffer {
            ptr: self.0.ptr,
            owner: self.0.owner,
            allocated_len: self.0.allocated_len,
            pos: self.0.pos,
            initialized: self.0.initialized,
            capacity_or_zero: self.0.capacity_or_zero,
        }))
    }
}

impl Drop for IoBufferView {
    #[allow(clippy::inline_always)] // profiled hot path: 1.5% self-time in H1 via Request::drop
    #[inline(always)]
    fn drop(&mut self) {
        if self.decrement_refcount_is_last() {
            // SAFETY: We are the last reference. Running IoBuffer::drop will free/return
            // the memory exactly once — matching the single Rc strong ref held by owner.
            unsafe { ManuallyDrop::drop(&mut self.0) };
        }
        // If not last: ManuallyDrop prevents IoBuffer::drop from running.
    }
}

impl Deref for IoBufferView {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl AsRef<[u8]> for IoBufferView {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl Buf for IoBufferView {
    #[inline]
    fn remaining(&self) -> usize {
        self.len()
    }

    #[inline]
    fn chunk(&self) -> &[u8] {
        self.0.as_ref()
    }

    #[inline]
    fn advance(&mut self, cnt: usize) {
        assert!(
            cnt <= self.len(),
            "IoBufferView::advance({cnt}) exceeds remaining {}",
            self.len()
        );
        #[allow(clippy::cast_possible_truncation)] // bounded by assert above
        {
            self.0.pos += cnt as u32;
        }
    }
}

// SAFETY: IoBufferView wraps IoBuffer whose backing memory has a stable address.
// advance() only moves the pos cursor; the underlying allocation never moves.
unsafe impl rivio_uring::memory::StableBuf for IoBufferView {}

impl rivio_uring::memory::registered_slice::Registered for IoBufferView {
    #[inline]
    fn index(&self) -> Option<i32> {
        self.0.index()
    }
}

// SAFETY: Invariants upheld:
// 1. slice.len() = remaining().next_multiple_of(mws) — always a multiple of mws
// 2. slice[..initialized] = ptr[pos..self.0.initialized] = same as Buf::chunk()
// 3. slice excludes the 4-byte in-band refcount for heap/pool buffers
// 4. Pointer alignment is guaranteed by the IoRequirements used at allocation time
// 5. StableBuf guarantees the allocation is pinned
unsafe impl super::DioBuffer for IoBufferView {
    fn dio_chunk(&self) -> super::DioChunk<'_> {
        let initialized = self.remaining();
        let mws = self
            .0
            .requirements()
            .minimum_write_size
            .map_or(1, PowerOfTwo::get);
        let padded_len = initialized.next_multiple_of(mws);
        // Heap/pool buffers reserve the last 4 bytes for an in-band refcount.
        // Provided/static buffers store the refcount externally (or have none).
        let usable = match self.0.owner.source() {
            MemorySource::Provided | MemorySource::Static => {
                (self.0.initialized - self.0.pos) as usize
            }
            _ => (self.0.allocated_len - self.0.pos - 4) as usize,
        };
        debug_assert!(
            padded_len <= usable,
            "DIO padding extends beyond usable allocation: padded_len={padded_len}, \
             usable={usable} (allocated_len={}, pos={}, source={:?})",
            self.0.allocated_len,
            self.0.pos,
            self.0.owner.source(),
        );
        // SAFETY: ptr is valid for allocated_len bytes. pos + padded_len stays within
        // the usable region (asserted above). MaybeUninit<u8> is valid for any bit
        // pattern, including uninitialized memory.
        let slice = unsafe {
            std::slice::from_raw_parts(
                self.0
                    .ptr
                    .as_ptr()
                    .add(self.0.pos as usize)
                    .cast::<std::mem::MaybeUninit<u8>>(),
                padded_len,
            )
        };
        super::DioChunk { slice, initialized }
    }
}

impl fmt::Debug for IoBufferView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoBufferView")
            .field("len", &self.len())
            .field("data", &format_args!("{:?}", &self[..self.len().min(64)]))
            .finish()
    }
}

impl PartialEq for IoBufferView {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl Eq for IoBufferView {}

impl From<Vec<u8>> for IoBufferView {
    /// Creates an immutable view by taking ownership of a [`Vec<u8>`] allocation.
    ///
    /// **Zero-copy if the Vec has at least 4 bytes of spare capacity** (needed for the
    /// in-band refcount). If spare capacity is insufficient, the data is copied into a
    /// new allocation with room for the refcount.
    ///
    /// # Panics
    ///
    /// Panics if `vec.capacity()` exceeds `u32::MAX`.
    #[inline]
    fn from(vec: Vec<u8>) -> Self {
        IoBuffer::from(vec).freeze()
    }
}

impl From<String> for IoBufferView {
    /// Creates an immutable view by taking ownership of a [`String`]'s allocation.
    ///
    /// **Zero-copy if the String has at least 4 bytes of spare capacity.** Delegates
    /// to [`From<Vec<u8>>`](Self) via [`String::into_bytes()`].
    #[inline]
    fn from(s: String) -> Self {
        Self::from(s.into_bytes())
    }
}

impl From<&'static [u8]> for IoBufferView {
    /// Creates an immutable view wrapping a static byte slice.
    ///
    /// **No allocation, no copy.** Clone and Drop are no-ops.
    /// Equivalent to [`IoBufferView::from_static`].
    #[inline]
    fn from(data: &'static [u8]) -> Self {
        Self::from_static(data)
    }
}

impl<const N: usize> From<&'static [u8; N]> for IoBufferView {
    /// Creates an immutable view wrapping a static byte array.
    ///
    /// **No allocation, no copy.** Clone and Drop are no-ops.
    /// Equivalent to [`IoBufferView::from_static`].
    #[inline]
    fn from(data: &'static [u8; N]) -> Self {
        Self::from_static(data)
    }
}

impl From<&'static str> for IoBufferView {
    /// Creates an immutable view wrapping a static string slice.
    ///
    /// **No allocation, no copy.** Clone and Drop are no-ops.
    /// Equivalent to [`IoBufferView::from_static_str`].
    #[inline]
    fn from(data: &'static str) -> Self {
        Self::from_static_str(data)
    }
}

impl From<IoBuffer> for IoBufferView {
    /// Creates an [`IoBufferView`] by freezing the given [`IoBuffer`].
    ///
    /// Equivalent to [`IoBuffer::freeze`].
    #[inline]
    fn from(value: IoBuffer) -> Self {
        value.freeze()
    }
}

/// Wraps an [`IoBufferView`] into a helper that supports send and write operations.
#[inline]
pub fn using_io_buffer_view_write(buffer: IoBufferView) -> UsingIoBufferViewWrite {
    UsingIoBufferViewWrite(using_buf_registered(buffer))
}

/// Access helper that instructs send and write operations to use an [`IoBufferView`].
#[derive(Clone)]
pub struct UsingIoBufferViewWrite(UsingBufRegistered<IoBufferView>);

impl UsingIoBufferViewWrite {
    /// Returns a reference to the contained view, if not yet consumed.
    pub fn buffer(&self) -> Option<&IoBufferView> {
        self.0.get_ref()
    }
}

impl fmt::Debug for UsingIoBufferViewWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_tuple("UsingIoBufferViewWrite");
        if let Some(buffer) = self.0.get_ref() {
            debug.field(buffer);
        } else {
            debug.field(&"<taken>");
        }
        debug.finish()
    }
}

impl rivio_uring::op::WriteKind for UsingIoBufferViewWrite {
    type Ok = (IoBufferView, u64);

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
        self: Pin<&mut Self>,
        sqe: &mut rivio_uring::Sqe,
        fd: &rivio_uring::fd::Fd<'static>,
        offset: u64,
    ) {
        // No apply_minimum_write_size — IoBufferView is immutable.
        Pin::new(&mut self.get_mut().0).prepare(sqe, fd, offset);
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

impl ResumableWriteKind for UsingIoBufferViewWrite {
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_written) = ok;
        if buffer.has_remaining() {
            Some(using_io_buffer_view_write(buffer))
        } else {
            None
        }
    }
}

impl rivio_uring::op::SendKind for UsingIoBufferViewWrite {
    type Ok = (IoBufferView, u64);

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
        self: Pin<&mut Self>,
        sqe: &mut rivio_uring::Sqe,
        fd: &rivio_uring::fd::Fd<'static>,
        flags: rivio_uring::op::SendFlags,
    ) {
        // No apply_minimum_write_size — IoBufferView is immutable.
        Pin::new(self.get_mut().0.as_unregistered_mut()).prepare(sqe, fd, flags);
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

impl ResumableSendKind for UsingIoBufferViewWrite {
    fn resume(ok: Self::Ok) -> Option<Self> {
        let (buffer, _bytes_sent) = ok;
        if buffer.has_remaining() {
            Some(using_io_buffer_view_write(buffer))
        } else {
            None
        }
    }
}

impl IntoWriteKind for IoBufferView {
    type Kind = UsingIoBufferViewWrite;

    #[inline]
    fn into_write_kind(self) -> UsingIoBufferViewWrite {
        using_io_buffer_view_write(self)
    }
}

impl IntoSendKind for IoBufferView {
    type Kind = UsingIoBufferViewWrite;

    #[inline]
    fn into_send_kind(self) -> UsingIoBufferViewWrite {
        using_io_buffer_view_write(self)
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;

    use bytes::{Buf, BufMut};
    use rivio_uring::Cqe;
    use rivio_uring::fd::Fd;
    use rivio_uring::memory::provided_buffer::Group;
    use rivio_uring::op::{KernelResidual, ProvidedBufferSource, SendKind, WriteKind};

    use crate::executor::Executor;
    use crate::memory::DioBuffer;
    use crate::memory::io::{IoMemory, IoRequirements};
    use crate::utils::PowerOfTwo;

    use super::*;

    #[test_log::test]
    fn test_heap_freeze_clone_drop() {
        let buf = IoBuffer::copy_from_slice(b"hello world");
        let view = buf.freeze();
        assert_eq!(&*view, b"hello world");

        let v2 = view.clone();
        let v3 = view.clone();
        assert_eq!(&*v2, b"hello world");
        assert_eq!(&*v3, b"hello world");

        drop(view);
        assert_eq!(&*v2, b"hello world");

        drop(v2);
        assert_eq!(&*v3, b"hello world");

        drop(v3); // last drop frees the memory
    }

    #[test_log::test]
    fn test_heap_freeze_full_buffer_reallocs() {
        // Create a buffer that's exactly full (allocated_len == initialized).
        let data = b"exactly16bytes!!";
        let buf = IoBuffer::copy_from_slice(data);
        // Verify it's actually full — copy_from_slice allocates exactly data.len().
        assert_eq!(buf.remaining(), 16);
        assert_eq!(buf.allocated_len(), 16);

        let view = buf.freeze();
        assert_eq!(&*view, data.as_slice());

        let v2 = view.clone();
        drop(view);
        assert_eq!(&*v2, data.as_slice());
    }

    #[test_log::test]
    fn test_slice_sub_views() {
        let buf = IoBuffer::copy_from_slice(b"hello world");
        let view = buf.freeze();

        let hello = view.slice(..5);
        let world = view.slice(6..);
        let lo_wo = view.slice(3..8);

        assert_eq!(&*hello, b"hello");
        assert_eq!(&*world, b"world");
        assert_eq!(&*lo_wo, b"lo wo");

        drop(view);
        // Sub-views are still valid after original is dropped.
        assert_eq!(&*hello, b"hello");
        assert_eq!(&*world, b"world");
        assert_eq!(&*lo_wo, b"lo wo");
    }

    #[test_log::test]
    fn test_slice_clone_independence() {
        let buf = IoBuffer::copy_from_slice(b"abcdefgh");
        let view = buf.freeze();

        let mut a = view.slice(..4);
        let b = a.clone();

        // Advancing one doesn't affect the other.
        a.advance(2);
        assert_eq!(&*a, b"cd");
        assert_eq!(&*b, b"abcd");
    }

    #[test_log::test]
    fn test_buf_trait() {
        let buf = IoBuffer::copy_from_slice(b"hello");
        let mut view = buf.freeze();

        assert_eq!(view.remaining(), 5);
        assert_eq!(view.chunk(), b"hello");

        view.advance(2);
        assert_eq!(view.remaining(), 3);
        assert_eq!(view.chunk(), b"llo");
    }

    #[test_log::test]
    fn test_empty_buffer_freeze() {
        let buf = IoBuffer::copy_from_slice(b"");
        let view = buf.freeze();
        assert!(view.is_empty());
        assert_eq!(view.len(), 0);

        let v2 = view.clone();
        assert!(v2.is_empty());
    }

    #[test_log::test]
    fn test_deref_as_ref() {
        let buf = IoBuffer::copy_from_slice(b"test data");
        let view = buf.freeze();

        let slice: &[u8] = &view;
        assert_eq!(slice, b"test data");

        let as_ref: &[u8] = view.as_ref();
        assert_eq!(as_ref, b"test data");
    }

    #[test_log::test]
    fn test_partial_eq() {
        let v1 = IoBuffer::copy_from_slice(b"abc").freeze();
        let v2 = IoBuffer::copy_from_slice(b"abc").freeze();
        let v3 = IoBuffer::copy_from_slice(b"xyz").freeze();

        assert_eq!(v1, v2);
        assert_ne!(v1, v3);
    }

    #[test_log::test]
    fn test_debug_format() {
        let view = IoBuffer::copy_from_slice(b"hi").freeze();
        let dbg = format!("{view:?}");
        assert!(dbg.contains("IoBufferView"));
        assert!(dbg.contains("len"));
    }

    #[test_log::test]
    fn test_copy_from_slice_avoids_realloc() {
        let view = IoBufferView::copy_from_slice(b"exactly16bytes!!");
        assert_eq!(&*view, b"exactly16bytes!!");
        // allocated_len is data.len() + 4 (refcount space) — no realloc needed.
        assert_eq!(view.0.allocated_len as usize, 16 + 4);

        let v2 = view.clone();
        drop(view);
        assert_eq!(&*v2, b"exactly16bytes!!");
    }

    #[test_log::test]
    fn test_pool_freeze_clone_drop() {
        let executor = Executor::builder()
            .io_memory(1024 * 1024)
            .build()
            .expect("failed to build executor with io_memory");

        executor
            .block_on(async {
                // Allocate from pool (registered io_memory).
                let mut buf = IoBuffer::alloc_from_current(64, None);
                assert!(buf.is_io_memory(), "should be pool-allocated");
                buf.put_slice(b"pool data");

                let view = buf.freeze();
                assert_eq!(&*view, b"pool data");

                let v2 = view.clone();
                let v3 = view.clone();
                drop(view);
                assert_eq!(&*v2, b"pool data");
                drop(v2);
                assert_eq!(&*v3, b"pool data");
                // Last drop returns to pool.
                drop(v3);
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_provided_freeze_clone_drop() {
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
        group.provide_buffers(0..4);
        let chunk = group.pop(0);

        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let mut buf = mem2.chunk_into_buffer(chunk);
        buf.put_slice(b"provided data");

        // Verify the group-side refcount is initially 0.
        assert_eq!(group.metadata()[0].get(), 0);

        let view = buf.freeze();
        assert_eq!(&*view, b"provided data");
        // After freeze, refcount should be 1.
        assert_eq!(group.metadata()[0].get(), 1);

        let v2 = view.clone();
        assert_eq!(group.metadata()[0].get(), 2);

        let v3 = view.clone();
        assert_eq!(group.metadata()[0].get(), 3);

        drop(view);
        assert_eq!(group.metadata()[0].get(), 2);
        assert_eq!(&*v2, b"provided data");

        drop(v2);
        assert_eq!(group.metadata()[0].get(), 1);

        // Last drop returns chunk to group (refcount → 0).
        drop(v3);
        assert_eq!(group.metadata()[0].get(), 0);
        // Chunk is now returned — group should need reprovide.
        assert!(group.needs_reprovide());
    }

    #[test_log::test]
    fn test_provided_slice_shares_refcount() {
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
        group.provide_buffers(0..4);
        let chunk = group.pop(1);

        let mut mem2 = IoMemory::alloc_with(
            executor.io_memory_allocator(),
            256,
            IoRequirements::default(),
        );
        let mut buf = mem2.chunk_into_buffer(chunk);
        buf.put_slice(b"hello world");

        let view = buf.freeze();
        assert_eq!(group.metadata()[1].get(), 1);

        let hello = view.slice(..5);
        assert_eq!(group.metadata()[1].get(), 2);
        assert_eq!(&*hello, b"hello");

        let world = view.slice(6..);
        assert_eq!(group.metadata()[1].get(), 3);
        assert_eq!(&*world, b"world");

        drop(view);
        assert_eq!(group.metadata()[1].get(), 2);

        drop(hello);
        assert_eq!(group.metadata()[1].get(), 1);

        drop(world);
        assert_eq!(group.metadata()[1].get(), 0);
        assert!(group.needs_reprovide());
    }

    struct ViewWriteDesc<'a>(&'a UsingIoBufferViewWrite);
    impl fmt::Display for ViewWriteDesc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            WriteKind::description(self.0, f)
        }
    }

    struct ViewSendDesc<'a>(&'a UsingIoBufferViewWrite);
    impl fmt::Display for ViewSendDesc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            SendKind::description(self.0, f)
        }
    }

    #[test_log::test]
    fn test_view_write_kind_remaining() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let helper = using_io_buffer_view_write(view);
        assert_eq!(WriteKind::remaining(&helper), 5);
    }

    #[test_log::test]
    fn test_view_send_kind_remaining() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let helper = using_io_buffer_view_write(view);
        assert_eq!(SendKind::remaining(&helper), 5);
    }

    #[test_log::test]
    fn test_view_write_kind_description() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let helper = using_io_buffer_view_write(view);
        let formatted = format!("{}", ViewWriteDesc(&helper));
        assert_ne!(formatted, "");
    }

    #[test_log::test]
    fn test_view_send_kind_description() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let helper = using_io_buffer_view_write(view);
        let formatted = format!("{}", ViewSendDesc(&helper));
        assert_ne!(formatted, "");
    }

    #[test_log::test]
    fn test_view_write_kind_debug() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let helper = using_io_buffer_view_write(view);
        let formatted = format!("{helper:?}");
        assert!(
            formatted.contains("UsingIoBufferViewWrite"),
            "got: {formatted}"
        );
    }

    #[test_log::test]
    fn test_view_write_kind_debug_taken() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let mut helper = using_io_buffer_view_write(view);
        let file = std::fs::File::open("/dev/null").expect("open /dev/null");
        let fd = Fd::raw(std::os::fd::AsRawFd::as_raw_fd(&file));
        let cqe = Cqe::ZEROED;
        let (_buf, _bytes) = WriteKind::complete(Pin::new(&mut helper), &cqe, &fd);
        let formatted = format!("{helper:?}");
        assert!(formatted.contains("<taken>"), "got: {formatted}");
    }

    #[test_log::test]
    fn test_view_resumable_write_kind_some_when_data_remains() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let resumed = <UsingIoBufferViewWrite as ResumableWriteKind>::resume((view, 0))
            .expect("Some when buffer has data");
        assert_eq!(WriteKind::remaining(&resumed), 5);
    }

    #[test_log::test]
    fn test_view_resumable_write_kind_none_when_drained() {
        let mut view = IoBufferView::copy_from_slice(b"hi");
        view.advance(2);
        assert_eq!(view.remaining(), 0);
        let resumed = <UsingIoBufferViewWrite as ResumableWriteKind>::resume((view, 2));
        assert!(resumed.is_none());
    }

    #[test_log::test]
    fn test_view_resumable_send_kind_some_when_data_remains() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let resumed = <UsingIoBufferViewWrite as ResumableSendKind>::resume((view, 0))
            .expect("Some when buffer has data");
        assert_eq!(SendKind::remaining(&resumed), 5);
    }

    #[test_log::test]
    fn test_view_write_kind_take_kernel_residual() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let mut kind = using_io_buffer_view_write(view);
        let residual: KernelResidual =
            <UsingIoBufferViewWrite as WriteKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "should extract buffer as residual");
        let residual: KernelResidual =
            <UsingIoBufferViewWrite as WriteKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_none(), "buffer already taken");
    }

    #[test_log::test]
    fn test_view_send_kind_take_kernel_residual() {
        let view = IoBufferView::copy_from_slice(b"hello");
        let mut kind = using_io_buffer_view_write(view);
        let residual: KernelResidual =
            <UsingIoBufferViewWrite as SendKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_some(), "should extract buffer as residual");
        let residual: KernelResidual =
            <UsingIoBufferViewWrite as SendKind>::take_kernel_residual(Pin::new(&mut kind));
        assert!(residual.is_none(), "buffer already taken");
    }

    #[test_log::test]
    fn test_view_into_send_kind() {
        let view = IoBufferView::copy_from_slice(b"data");
        let kind = IntoSendKind::into_send_kind(view);
        assert_eq!(SendKind::remaining(&kind), 4);
    }

    #[test_log::test]
    fn test_view_into_write_kind() {
        let view = IoBufferView::copy_from_slice(b"data");
        let kind = IntoWriteKind::into_write_kind(view);
        assert_eq!(WriteKind::remaining(&kind), 4);
    }

    #[test_log::test]
    fn test_dio_chunk_aligned_view() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        let mut buf = IoBuffer::alloc_from_current(512 + 4, Some(reqs));
        buf.set_capacity(512);
        buf.put_bytes(0xAA, 512);
        let view = buf.freeze();

        let chunk = view.dio_chunk();
        assert_eq!(chunk.initialized, 512);
        assert_eq!(chunk.slice.len(), 512);
    }

    #[test_log::test]
    fn test_dio_chunk_unaligned_view() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        // Allocate 1024 + 4 bytes (for refcount headroom after freeze)
        let mut buf = IoBuffer::alloc_from_current(1024 + 4, Some(reqs));
        buf.set_capacity(1024);
        buf.put_bytes(0xBB, 300);
        let view = buf.freeze();

        let chunk = view.dio_chunk();
        assert_eq!(chunk.initialized, 300);
        assert_eq!(chunk.slice.len(), 512); // padded to next multiple of 512
        assert!(chunk.initialized < chunk.slice.len());
    }

    #[test_log::test]
    fn test_dio_chunk_excludes_refcount() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        // Allocate exactly 512 + 4 bytes. After freeze, refcount occupies last 4.
        // Usable region = 512 + 4 - 4 = 512 bytes (from pos=0).
        let mut buf = IoBuffer::alloc_from_current(512 + 4, Some(reqs));
        buf.set_capacity(512);
        buf.put_bytes(0xCC, 512);
        let view = buf.freeze();

        let chunk = view.dio_chunk();
        // 512 bytes initialized, padded to 512 — fits in usable region (512)
        assert_eq!(chunk.initialized, 512);
        assert_eq!(chunk.slice.len(), 512);
    }

    #[test_log::test]
    fn test_dio_chunk_view_data_matches_chunk() {
        // SAFETY: 512 is a power of two
        let mws = unsafe { PowerOfTwo::new_unchecked(512) };
        let reqs = IoRequirements {
            alignment: Some(mws),
            minimum_write_size: Some(mws),
        };
        let mut buf = IoBuffer::alloc_from_current(1024 + 4, Some(reqs));
        buf.set_capacity(1024);
        buf.put_bytes(0xDD, 200);
        let view = buf.freeze();

        let dio = view.dio_chunk();
        let regular = view.chunk();

        assert_eq!(dio.initialized, regular.len());
        for (i, byte) in regular.iter().enumerate() {
            // SAFETY: first `initialized` bytes are guaranteed initialized by DioBuffer contract
            assert_eq!(unsafe { dio.slice[i].assume_init() }, *byte);
        }
    }

    #[test_log::test]
    fn test_static_freeze_clone_drop() {
        let view = IoBufferView::from_static(b"hello static");
        assert_eq!(&*view, b"hello static");
        assert_eq!(view.len(), 12);

        let v2 = view.clone();
        let v3 = view.clone();
        assert_eq!(&*v2, b"hello static");
        assert_eq!(&*v3, b"hello static");

        drop(view);
        assert_eq!(&*v2, b"hello static");

        drop(v2);
        assert_eq!(&*v3, b"hello static");

        // Last drop is still a no-op — no deallocation.
        drop(v3);
    }

    #[test_log::test]
    fn test_static_view_buf_trait() {
        let mut view = IoBufferView::from_static(b"hello");
        assert_eq!(view.remaining(), 5);
        assert_eq!(view.chunk(), b"hello");

        view.advance(2);
        assert_eq!(view.remaining(), 3);
        assert_eq!(view.chunk(), b"llo");
    }

    #[test_log::test]
    fn test_static_view_slice() {
        let view = IoBufferView::from_static(b"hello world");
        let hello = view.slice(..5);
        let world = view.slice(6..);

        assert_eq!(&*hello, b"hello");
        assert_eq!(&*world, b"world");

        drop(view);
        // Sub-views still valid after original is dropped.
        assert_eq!(&*hello, b"hello");
        assert_eq!(&*world, b"world");
    }

    #[test_log::test]
    fn test_static_empty_slice() {
        let view = IoBufferView::from_static(b"");
        assert!(view.is_empty());
        assert_eq!(view.len(), 0);

        let v2 = view.clone();
        assert!(v2.is_empty());
    }

    #[test_log::test]
    fn test_from_vec_zero_copy() {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(b"hello");
        let ptr_before = v.as_ptr();
        let view = IoBufferView::from(v);

        // 32 - 5 = 27 bytes spare >= 4, so zero-copy.
        assert_eq!(view.as_ref(), b"hello");
        assert_eq!(
            &raw const view[0], ptr_before,
            "from(Vec) must reuse the Vec allocation (zero-copy)"
        );
    }

    #[test_log::test]
    fn test_from_vec_copies_when_full() {
        let v = b"full vec".to_vec();
        assert_eq!(v.len(), v.capacity());
        let view = IoBufferView::from(v);

        assert_eq!(view.as_ref(), b"full vec");
    }

    #[test_log::test]
    fn test_from_vec_empty() {
        let view = IoBufferView::from(Vec::new());

        assert!(view.is_empty());
        assert_eq!(view.len(), 0);
    }

    #[test_log::test]
    fn test_from_vec_clone_works() {
        let mut v = Vec::with_capacity(32);
        v.extend_from_slice(b"shared");
        let view = IoBufferView::from(v);
        let v2 = view.clone();
        let v3 = view.clone();

        assert_eq!(view.as_ref(), b"shared");
        assert_eq!(v2.as_ref(), b"shared");
        assert_eq!(v3.as_ref(), b"shared");

        drop(view);
        assert_eq!(v2.as_ref(), b"shared");

        drop(v2);
        assert_eq!(v3.as_ref(), b"shared");
    }

    #[test_log::test]
    fn test_from_string() {
        let view = IoBufferView::from(String::from("hello string"));

        assert_eq!(view.as_ref(), b"hello string");
    }

    #[test_log::test]
    fn test_from_static_slice_trait() {
        let view: IoBufferView = b"static".as_slice().into();

        assert_eq!(view.as_ref(), b"static");
        assert_eq!(view.len(), 6);

        // Clone and drop are no-ops for static.
        let v2 = view.clone();
        drop(view);
        assert_eq!(v2.as_ref(), b"static");
    }

    #[test_log::test]
    fn test_from_static_str_method() {
        let view = IoBufferView::from_static_str("hello str");

        assert_eq!(view.as_ref(), b"hello str");
        assert_eq!(view.len(), 9);
    }

    #[test_log::test]
    fn test_from_static_str_trait() {
        let view: IoBufferView = "static str".into();

        assert_eq!(view.as_ref(), b"static str");
        assert_eq!(view.len(), 10);

        let v2 = view.clone();
        drop(view);
        assert_eq!(v2.as_ref(), b"static str");
    }

    #[test_log::test]
    fn test_from_io_buffer() {
        let buffer = IoBuffer::copy_from_slice(b"hello from IoBuffer");
        let view: IoBufferView = buffer.into();

        assert_eq!(view.as_ref(), b"hello from IoBuffer");
        assert_eq!(view.len(), 19);

        let v2 = view.clone();
        drop(view);
        assert_eq!(v2.as_ref(), b"hello from IoBuffer");
    }
}
