use std::{fmt::Debug, pin::Pin, ptr::NonNull};

use crate::{
    Cqe, Sqe, liburing::io_uring_prep_madvise, memory::StableRawSlice, probe::UringOperation,
};

use super::{CheckedOp, KernelResidual};

/// Advice for an [`Madvise`] operation.
///
/// See the [`madvise(2)` man page](https://www.man7.org/linux/man-pages/man2/madvise.2.html)
/// for details on each variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum MadviseAdvice {
    /// No special treatment. This is the default.
    Normal = libc::MADV_NORMAL,
    /// Expect page references in random order.
    Random = libc::MADV_RANDOM,
    /// Expect page references in sequential order.
    Sequential = libc::MADV_SEQUENTIAL,
    /// Expect access in the near future.
    WillNeed = libc::MADV_WILLNEED,
    /// Do not expect access in the near future.
    DontNeed = libc::MADV_DONTNEED,
    /// The application no longer requires the pages; the kernel can free them.
    Free = libc::MADV_FREE,
    /// Free up the pages, used on tmpfs/shmem.
    Remove = libc::MADV_REMOVE,
    /// Do not inherit across fork.
    DontFork = libc::MADV_DONTFORK,
    /// Undo the effect of [`DontFork`](Self::DontFork).
    DoFork = libc::MADV_DOFORK,
    /// Enable Kernel Samepage Merging (KSM).
    Mergeable = libc::MADV_MERGEABLE,
    /// Undo the effect of [`Mergeable`](Self::Mergeable).
    Unmergeable = libc::MADV_UNMERGEABLE,
    /// Enable transparent huge pages (THP).
    Hugepage = libc::MADV_HUGEPAGE,
    /// Disable transparent huge pages (THP).
    NoHugepage = libc::MADV_NOHUGEPAGE,
    /// Exclude pages from a core dump.
    DontDump = libc::MADV_DONTDUMP,
    /// Undo the effect of [`DontDump`](Self::DontDump).
    DoDump = libc::MADV_DODUMP,
    /// Deactivate pages — hint that they are not in active use.
    Cold = libc::MADV_COLD,
    /// Reclaim pages — hint that they can be swapped out.
    Pageout = libc::MADV_PAGEOUT,
    /// Populate (prefault) page tables for reading.
    PopulateRead = libc::MADV_POPULATE_READ,
    /// Populate (prefault) page tables for writing.
    PopulateWrite = libc::MADV_POPULATE_WRITE,
}

/// Operation that advises the kernel about expected memory access patterns.
///
/// Wraps the `madvise(2)` syscall via `io_uring`. On success, returns `()`.
#[derive(Debug)]
pub struct Madvise {
    addr: NonNull<u8>,
    len: u32,
    advice: MadviseAdvice,
}

impl Madvise {
    /// Creates a new madvise operation for the given memory region.
    ///
    /// Extracts the address and length from the provided [`StableRawSlice`].
    ///
    /// # Panics
    ///
    /// Panics if the slice length exceeds `u32::MAX`.
    pub fn new(slice: &impl StableRawSlice, advice: MadviseAdvice) -> Self {
        let pinned = slice.get_pinned_slice();
        let addr = NonNull::new(pinned.as_ptr().cast::<u8>().cast_mut())
            .expect("StableRawSlice pointer must be non-null");
        let len =
            u32::try_from(pinned.len()).expect("slice length exceeds u32::MAX for madvise op");
        Self { addr, len, advice }
    }

    /// Creates a new madvise operation from a raw address and length.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `addr` points to a valid memory region of at least
    /// `len` bytes that remains allocated for the lifetime of this operation.
    pub unsafe fn from_raw(addr: NonNull<u8>, len: u32, advice: MadviseAdvice) -> Self {
        Self { addr, len, advice }
    }
}

impl CheckedOp for Madvise {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "advise kernel on {} bytes at {:p} with {:?}",
            self.len, self.addr, self.advice
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Madvise
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let addr = self.addr.as_ptr().cast();
        let len = self.len;
        let advice = self.advice as i32;

        // SAFETY: ffi
        unsafe {
            io_uring_prep_madvise(sqe.as_sqe_ptr(), addr, len, advice);
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        tracing::debug!(
            addr = ?self.addr,
            len = self.len,
            advice = ?self.advice,
            "Madvise completed",
        );
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

#[cfg(test)]
mod tests {
    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_madvise_context, op::FormatDescription, tests::utils::ptr_eq,
    };

    use super::*;

    /// A test-only [`StableRawSlice`] backed by a Vec.
    struct TestSlice {
        data: Vec<u8>,
    }

    impl TestSlice {
        fn new(size: usize) -> Self {
            Self {
                data: vec![0u8; size],
            }
        }
    }

    // SAFETY: Vec on the heap doesn't move its buffer unless reallocated,
    // and we never mutate the Vec after construction.
    unsafe impl StableRawSlice for TestSlice {
        fn get_pinned_slice(&self) -> &crate::memory::PinnedRawSlice {
            use std::mem::MaybeUninit;
            // SAFETY: &[u8] and &[MaybeUninit<u8>] have the same layout
            let uninit_slice: &[MaybeUninit<u8>] = unsafe {
                &*(std::ptr::from_ref::<[u8]>(self.data.as_slice()) as *const [MaybeUninit<u8>])
            };
            let ptr = NonNull::from(uninit_slice);
            // SAFETY: PinnedRawSlice is repr(transparent) over [MaybeUninit<u8>]
            unsafe { crate::memory::PinnedRawSlice::wrap_ptr(ptr).as_ref() }
        }

        fn get_pinned_slice_mut(&mut self) -> Pin<&mut crate::memory::PinnedRawSlice> {
            use std::mem::MaybeUninit;
            // SAFETY: same layout cast
            let uninit_slice: &mut [MaybeUninit<u8>] = unsafe {
                &mut *(std::ptr::from_mut::<[u8]>(self.data.as_mut_slice())
                    as *mut [MaybeUninit<u8>])
            };
            let ptr = NonNull::from(uninit_slice);
            // SAFETY: PinnedRawSlice is repr(transparent), and Vec doesn't move its buffer
            unsafe { Pin::new_unchecked(crate::memory::PinnedRawSlice::wrap_ptr(ptr).as_mut()) }
        }
    }

    #[test_log::test]
    fn test_new() {
        let slice = TestSlice::new(4096);
        let expected_addr = slice.data.as_ptr();
        let madvise = Madvise::new(&slice, MadviseAdvice::Hugepage);

        assert_eq!(
            madvise.addr.as_ptr().cast_const(),
            expected_addr,
            "address should match slice pointer"
        );
        assert_eq!(madvise.len, 4096, "length should match slice size");
        assert_eq!(
            madvise.advice,
            MadviseAdvice::Hugepage,
            "advice should match"
        );
    }

    #[test_log::test]
    fn test_prepare_and_complete() {
        let mut sqe = Sqe::ZEROED;
        let slice = TestSlice::new(8192);
        let expected_addr = slice.data.as_ptr() as *mut std::ffi::c_void;

        let mut madvise = Madvise::new(&slice, MadviseAdvice::Hugepage);
        assert_eq!(madvise.op_code(), UringOperation::Madvise);
        assert_eq!(
            FormatDescription(&madvise).to_string(),
            format!("advise kernel on 8192 bytes at {expected_addr:?} with Hugepage")
        );

        let mut madvise = Pin::new(&mut madvise);

        let context = io_uring_prep_madvise_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                ptr_eq(expected_addr),
                eq(8192u32),
                eq(MadviseAdvice::Hugepage as i32),
            )
            .return_const(());

        madvise.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        madvise.complete_ok(&mut cqe);
    }
}
