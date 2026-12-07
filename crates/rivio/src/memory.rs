//! Memory management utilities for I/O-optimized buffer allocation.
//!
//! This module provides types and helpers for allocating buffers that are
//! well-suited for use with `io_uring` operations.
//!
//! # Registered I/O Memory
//!
//! When the executor is configured with [`crate::executor::Executor::builder`] and a
//! non-zero `io_memory` value, a contiguous region of memory is pre-registered with
//! the kernel via `io_uring_register`. I/O operations using buffers from this region
//! avoid per-operation kernel mapping overhead, which can significantly improve
//! throughput for workloads that perform many small I/O operations.
//!
//! The [`io::IoBuffer`] type abstracts over registered and heap-allocated memory:
//! it first attempts to allocate from the registered region, and falls back to the
//! system heap when no registered memory is available.
//!
//! # Provided Buffer Groups
//!
//! Multishot operations (e.g., `recv_many`, `recvmsg_many`) use kernel-provided
//! buffer groups. Buffers are registered with the kernel as a group and returned to
//! the pool automatically when dropped. See [`ProvidedBufferGroups`] for details.
//!
//! # Alignment
//!
//! The [`aligned`] submodule provides page-aligned allocation, required for direct I/O.
//! Callers should use [`crate::fs::DioFile::alloc_dio_buffer`] rather than constructing
//! aligned buffers directly.

use std::fmt;
use std::mem::MaybeUninit;

use rivio_uring::memory::{StableBuf, registered_slice::Registered};

pub(crate) mod aligned;
pub(crate) mod allocator;
pub use allocator::AllocatedChunk;
#[cfg(feature = "testing")]
pub use allocator::Allocator;
pub mod io;
pub mod io_view;
pub use io_view::IoBufferView;
mod io_owner;
mod provided_buffer_groups;
pub use provided_buffer_groups::ProvidedBufferGroups;

/// A DIO-ready view of a buffer's writable region.
///
/// Returned by [`DioBuffer::dio_chunk`]. The `slice` field spans the full region
/// the kernel may read for a write syscall; only the first `initialized` bytes
/// contain meaningful data. The remaining bytes are padding (possibly uninitialized)
/// that will be written to disk and subsequently removed by `ftruncate`.
pub struct DioChunk<'b> {
    /// The full region the kernel may read for a write syscall.
    ///
    /// Length is always a multiple of the buffer's `minimum_write_size`.
    /// Only the first `initialized` bytes are meaningful data; the rest
    /// may be uninitialized.
    pub slice: &'b [MaybeUninit<u8>],

    /// Number of leading bytes that contain real data.
    ///
    /// Invariant: `initialized <= slice.len()`.
    pub initialized: usize,
}

impl fmt::Debug for DioChunk<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DioChunk")
            .field("slice_len", &self.slice.len())
            .field("initialized", &self.initialized)
            .finish()
    }
}

/// Trait for buffers that can be written to a direct I/O file.
///
/// Implementations provide [`dio_chunk`](DioBuffer::dio_chunk) which returns a
/// [`DioChunk`] — a slice whose length satisfies DIO alignment requirements.
/// The caller ([`crate::fs::DioFileSink`]) writes the full slice to disk and
/// uses `ftruncate` at close to trim any trailing padding.
///
/// # Safety
///
/// Implementors must guarantee:
/// 1. `slice.len()` is a multiple of the buffer's `minimum_write_size`
/// 2. `slice[..initialized]` contains the same data as [`bytes::Buf::chunk()`]
/// 3. `slice` does not include buffer metadata (e.g. in-band refcounts)
/// 4. The slice pointer satisfies the buffer's alignment requirement
/// 5. The memory backing `slice` remains valid as long as `&self` is live
///    (guaranteed by the [`StableBuf`] supertrait)
pub unsafe trait DioBuffer: StableBuf + Registered + fmt::Debug + 'static {
    /// Returns a DIO-aligned view of this buffer's data region.
    ///
    /// The returned slice may extend beyond the initialized data to satisfy
    /// DIO alignment. The padding bytes are within the allocation but may
    /// not be initialized.
    fn dio_chunk(&self) -> DioChunk<'_>;
}
