// All casts in this module are constant expressions converting kernel-defined u32 values that fit
// in u8 (SQE flags: 7 bit positions) or u16 (CQE buffer index: upper 16 bits of u32 flags).
#![allow(clippy::cast_possible_truncation)]

use std::fmt::Debug;

use bitflags::bitflags;

use crate::probe::UringOperation;

bitflags! {
    /// Flags to be set on a submission queue entry (SQE), see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man3/io_uring_sqe_set_flags.3.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    #[repr(transparent)]
    #[allow(clippy::cast_possible_truncation)]
    pub struct SqeFlags: u8 {
        /// Use a pre-registered file descriptor instead of a raw fd.
        const FIXED_FILE = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_FIXED_FILE_BIT;
        /// Drain the submission queue before executing this operation.
        const IO_DRAIN = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_IO_DRAIN_BIT;
        /// Link this operation to the next; the next starts only after this completes.
        const IO_LINK = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_IO_LINK_BIT;
        /// Like `IO_LINK`, but the chain continues even if this operation fails.
        const IO_HARDLINK = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_IO_HARDLINK_BIT;
        /// Force asynchronous execution even if the operation could complete inline.
        const ASYNC = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_ASYNC_BIT;
        /// Select a buffer from a provided buffer group.
        const BUFFER_SELECT = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_BUFFER_SELECT_BIT;
        /// Do not generate a CQE if this operation completes successfully.
        const CQE_SKIP_SUCCESS = 1 << rivio_liburing_sys::io_uring_sqe_flags_bit_IOSQE_CQE_SKIP_SUCCESS_BIT;
    }
}

/// A typed wrapper around [`rivio_liburing_sys::io_uring_sqe`].
///
/// This struct is `#[repr(C)]` and has the same layout as [`rivio_liburing_sys::io_uring_sqe`],
/// so pointers to SQEs can be reinterpreted as references to [`Sqe`].
///
/// [`Sqe`] is the primary interface used inside [`crate::op::Op::prepare`] implementations
/// to configure an `io_uring` submission before it is handed to the kernel. Each field maps
/// directly to the corresponding field in the raw kernel structure.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
#[non_exhaustive]
pub struct Sqe {
    /// The operation type (e.g., read, write, accept).
    pub opcode: UringOperation,
    /// Submission flags controlling operation behavior.
    pub flags: SqeFlags,
    /// I/O priority class and level (see `ioprio_set(2)`).
    pub io_priority: u16,
    /// File descriptor or fixed file index for this operation.
    pub fd: i32,
    /// Offset within the file, or second address (`addr2`) for path-based operations
    /// like renameat, symlinkat, and linkat. These share the same field in the kernel SQE.
    pub off: u64,
    /// Buffer address or pointer to operation-specific data.
    pub addr: u64,
    /// Buffer length or number of entries.
    pub len: u32,
    // TODO: better typing for flags
    /// Operation-specific flags (e.g., `O_CREAT` for open, `MSG_DONTWAIT` for send).
    pub op_flags: u32,
    /// Opaque value passed through to the CQE (used for operation lookup).
    pub user_data: u64,
    /// Buffer index for fixed buffers, or buffer group ID for provided buffers.
    pub buffer_index: SqeBufferIndex,
    /// Personality (credentials) to use for this operation.
    pub personality: u16,
    // Remaining fields not yet named
    union0: u32,
    /// TODO: Should be a union
    pub addr3: u64,
}

/// Buffer index or buffer group, annotated with `#[repr(packed)]` just like in [`rivio_liburing_sys::io_uring_sqe`].
#[derive(Clone, Copy)]
#[repr(C, packed)]
pub struct SqeBufferIndex(pub u16);

impl Debug for SqeBufferIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let index_ptr = std::ptr::addr_of!(self.0);
        // SAFETY: pointer is valid, but unaligned
        let index = unsafe { std::ptr::read_unaligned(index_ptr) };
        write!(f, "{index}")
    }
}

impl Sqe {
    /// A zero-initialized [`Sqe`].
    ///
    /// All fields are set to zero, which is a valid initial state for an SQE. Useful as a
    /// starting point in tests or when constructing operations manually.
    // SAFETY: A zeroed SQE is valid
    pub const ZEROED: Self = unsafe { std::mem::zeroed() };

    /// A zero-initialized raw [`rivio_liburing_sys::io_uring_sqe`].
    ///
    /// Useful in tests that need to fill in fields of the underlying C struct directly before
    /// wrapping it with [`Sqe::from_sqe_ptr`].
    // SAFETY: A zeroed SQE is valid
    pub const ZEROED_RAW: rivio_liburing_sys::io_uring_sqe = unsafe { std::mem::zeroed() };

    /// Wraps an existing liburing SQE and returns a mutable reference to the wrapper.
    ///
    /// # Safety
    ///
    /// It is the callers responsibility to ensure that the pointer points to a valid SQE entry
    /// and that the original data outlives the wrapper reference.
    pub unsafe fn from_sqe_ptr<'a>(ptr: *mut rivio_liburing_sys::io_uring_sqe) -> &'a mut Self {
        // SAFETY: Ensured by caller
        unsafe { &mut *ptr.cast() }
    }

    /// Returns the underlying pointer to the liburing SQE.
    pub fn as_sqe_ptr(&mut self) -> *mut rivio_liburing_sys::io_uring_sqe {
        std::ptr::from_mut(self).cast()
    }

    /// Sets the `addr2` field, which shares the same offset as [`Self::off`] in the kernel SQE.
    ///
    /// Used by operations like renameat, symlinkat, and linkat to pass a second pointer
    /// (typically a destination path).
    #[inline]
    pub fn set_addr2(&mut self, addr2: u64) {
        self.off = addr2;
    }

    /// Returns the `addr2` field (same offset as [`Self::off`]).
    #[inline]
    pub fn addr2(&self) -> u64 {
        self.off
    }

    /// Returns the `cmd_op` field (same offset as [`Self::off`], but only first 32 bit).
    #[inline]
    pub fn cmd_op(&self) -> u32 {
        // SAFETY: 2 `u32` fields make up one `u64`
        let [first, _]: [u32; 2] = unsafe { std::mem::transmute_copy(&self.off) };
        first
    }
}

bitflags! {
    /// Flags to be set on a completion queue entry (CQE), see the related [man page].
    ///
    /// [man page]: https://man.archlinux.org/man/io_uring.7#Reading_completion_events
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    pub struct CqeFlags: u32 {
        /// A buffer was selected from a provided buffer group; the index is in the upper 16 bits.
        const BUFFER = rivio_liburing_sys::IORING_CQE_F_BUFFER;
        /// More CQEs will follow for this operation (multishot).
        const MORE = rivio_liburing_sys::IORING_CQE_F_MORE;
        /// The socket still has data available after this recv operation.
        const SOCK_NONEMPTY = rivio_liburing_sys::IORING_CQE_F_SOCK_NONEMPTY;
        /// This is a notification CQE (e.g., from zero-copy send).
        const NOTIF = rivio_liburing_sys::IORING_CQE_F_NOTIF;
        /// More buffers are available in the buffer group after this completion.
        const BUF_MORE = rivio_liburing_sys::IORING_CQE_F_BUF_MORE;
    }
}

impl CqeFlags {
    /// Extracts the buffer index from CQE flags that contain [`CqeFlags::BUFFER`].
    ///
    /// If the [`CqeFlags::BUFFER`] flag is not set, this returns [`None`].
    pub fn buffer_index(self) -> Option<u16> {
        if self.contains(Self::BUFFER) {
            Some((self.bits() >> 16) as u16)
        } else {
            None
        }
    }

    /// Sets the buffer index in this CQE by inserting the [`CqeFlags::BUFFER`] flag
    /// together with the index bits.
    pub fn set_buffer_index(&mut self, index: u16) {
        self.insert(Self::BUFFER | Self::from_bits_retain(u32::from(index) << 16));
    }
}

/// A typed wrapper around [`rivio_liburing_sys::io_uring_cqe`].
///
/// This struct is `#[repr(C)]` and has the same layout as [`rivio_liburing_sys::io_uring_cqe`],
/// so pointers to CQEs can be reinterpreted as references to [`Cqe`].
///
/// Completion queue entries are produced by the kernel after an operation finishes and
/// are consumed inside [`crate::op::Op::complete`] implementations to extract the result.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
#[non_exhaustive]
pub struct Cqe {
    /// Opaque value copied from the corresponding SQE (used to identify which operation completed).
    pub user_data: u64,
    /// Operation result: non-negative for success (often bytes transferred), negative errno on failure.
    pub result: i32,
    /// Completion flags providing additional status information.
    pub flags: CqeFlags,
    // Omit remaining fields
}

impl Cqe {
    /// A zero-initialized [`Cqe`].
    ///
    /// All fields are set to zero, which is a valid initial state for a CQE. Useful as a
    /// baseline in tests or mock completions where the default result of `0` is acceptable.
    // SAFETY: A zeroed CQE is valid
    pub const ZEROED: Self = unsafe { std::mem::zeroed() };

    /// A zero-initialized raw [`rivio_liburing_sys::io_uring_cqe`].
    ///
    /// Useful in tests that need to fill in fields of the underlying C struct directly before
    /// wrapping it with [`Cqe::from_cqe_ptr`].
    // SAFETY: A zeroed CQE is valid
    pub const ZEROED_RAW: rivio_liburing_sys::io_uring_cqe = unsafe { std::mem::zeroed() };

    /// Wraps an existing liburing CQE and returns a mutable reference to the wrapper.
    ///
    /// # Safety
    ///
    /// It is the callers responsibility to ensure that the pointer points to a valid CQE entry
    /// and that the original data outlives the wrapper reference.
    pub unsafe fn from_cqe_ptr<'a>(ptr: *mut rivio_liburing_sys::io_uring_cqe) -> &'a mut Self {
        // SAFETY: Ensured by caller
        unsafe { &mut *ptr.cast() }
    }

    /// Returns the underlying pointer to the liburing CQE.
    pub fn as_cqe_ptr(&mut self) -> *mut rivio_liburing_sys::io_uring_cqe {
        std::ptr::from_mut(self).cast()
    }
}

#[cfg(test)]
mod tests {
    use std::ptr::addr_of;

    use rivio_liburing_sys::{
        io_uring_sqe__bindgen_ty_1, io_uring_sqe__bindgen_ty_2, io_uring_sqe__bindgen_ty_3,
        io_uring_sqe__bindgen_ty_4,
    };

    use super::*;

    // SqeFlags

    #[test_log::test]
    fn test_sqe_flags_combine() {
        let flags = SqeFlags::IO_LINK | SqeFlags::ASYNC;
        assert!(flags.contains(SqeFlags::IO_LINK), "IO_LINK should be set");
        assert!(flags.contains(SqeFlags::ASYNC), "ASYNC should be set");
        assert!(
            !flags.contains(SqeFlags::IO_DRAIN),
            "IO_DRAIN should not be set"
        );
    }

    #[test_log::test]
    fn test_sqe_flags_default_is_empty() {
        let flags = SqeFlags::default();
        assert!(
            flags.is_empty(),
            "default SqeFlags should have no flags set"
        );
    }

    // Sqe layout and pointer identity

    #[test_log::test]
    fn test_sqe_layout_matches_liburing_struct() {
        let mut raw = Sqe::ZEROED_RAW;
        raw.opcode = 1; // Readv
        raw.flags = 2; // IO_DRAIN
        raw.ioprio = 3;
        raw.fd = 4;
        raw.__bindgen_anon_1 = io_uring_sqe__bindgen_ty_1 { off: 5 };
        raw.__bindgen_anon_2 = io_uring_sqe__bindgen_ty_2 { addr: 6 };
        raw.len = 7;
        raw.__bindgen_anon_3 = io_uring_sqe__bindgen_ty_3 { rw_flags: 8 };
        raw.user_data = 9;
        raw.__bindgen_anon_4 = io_uring_sqe__bindgen_ty_4 { buf_index: 10 };
        raw.personality = 11;

        // SAFETY: raw is on the stack and outlives the wrapper
        let sqe = unsafe { Sqe::from_sqe_ptr(&raw mut raw) };
        assert_eq!(
            sqe.opcode,
            UringOperation::Readv,
            "opcode field should map to UringOperation"
        );
        assert_eq!(
            sqe.flags,
            SqeFlags::IO_DRAIN,
            "flags should map to SqeFlags"
        );
        assert_eq!(sqe.io_priority, 3, "ioprio field mapping");
        assert_eq!(sqe.fd, 4, "fd field mapping");
        assert_eq!(sqe.off, 5, "offset field mapping");
        assert_eq!(sqe.addr, 6, "addr field mapping");
        assert_eq!(sqe.len, 7, "len field mapping");
        assert_eq!(sqe.op_flags, 8, "op_flags field mapping");
        assert_eq!(sqe.user_data, 9, "user_data field mapping");
        assert_eq!(
            // SAFETY: Pointer is valid; packed field requires unaligned read
            unsafe { std::ptr::read(addr_of!(sqe.buffer_index.0)) },
            10,
            "buffer_index field mapping"
        );
        assert_eq!(sqe.personality, 11, "personality field mapping");
    }

    #[test_log::test]
    fn test_sqe_as_sqe_ptr_returns_same_address() {
        let mut raw = Sqe::ZEROED_RAW;
        // SAFETY: raw is on the stack
        let sqe = unsafe { Sqe::from_sqe_ptr(&raw mut raw) };
        assert_eq!(
            sqe.as_sqe_ptr(),
            &raw mut raw,
            "as_sqe_ptr should return pointer to the original allocation"
        );
    }

    // SqeBufferIndex

    #[test_log::test]
    fn test_sqe_buffer_index_debug_uses_unaligned_read() {
        // SqeBufferIndex is repr(packed) so Debug must use unaligned pointer read
        let index = SqeBufferIndex(42);
        assert_eq!(
            format!("{index:?}"),
            "42",
            "Debug should show the index value"
        );
    }

    #[test_log::test]
    fn test_sqe_buffer_index_zero() {
        let index = SqeBufferIndex(0);
        assert_eq!(format!("{index:?}"), "0", "zero index should format as 0");
    }

    // Cqe layout and pointer identity

    #[test_log::test]
    fn test_cqe_layout_matches_liburing_struct() {
        let mut raw = Cqe::ZEROED_RAW;
        raw.user_data = 100;
        raw.res = -5; // negative result (error)
        raw.flags = rivio_liburing_sys::IORING_CQE_F_MORE;

        // SAFETY: raw is on the stack and outlives the wrapper
        let cqe = unsafe { Cqe::from_cqe_ptr(&raw mut raw) };
        assert_eq!(cqe.user_data, 100, "user_data field mapping");
        assert_eq!(cqe.result, -5, "result field mapping (negative = error)");
        assert_eq!(
            cqe.flags,
            CqeFlags::MORE,
            "flags should map to CqeFlags::MORE"
        );
    }

    #[test_log::test]
    fn test_cqe_as_cqe_ptr_returns_same_address() {
        let mut raw = Cqe::ZEROED_RAW;
        // SAFETY: raw is on the stack
        let cqe = unsafe { Cqe::from_cqe_ptr(&raw mut raw) };
        assert_eq!(
            cqe.as_cqe_ptr(),
            &raw mut raw,
            "as_cqe_ptr should return pointer to the original allocation"
        );
    }

    // CqeFlags buffer_index round-trip

    #[test_log::test]
    fn test_cqe_flags_buffer_index_absent_when_buffer_flag_not_set() {
        let flags = CqeFlags::MORE;
        assert_eq!(
            flags.buffer_index(),
            None,
            "buffer_index should be None when BUFFER flag is absent"
        );
    }

    #[test_log::test]
    fn test_cqe_flags_buffer_index_round_trip() {
        let mut flags = CqeFlags::empty();
        flags.set_buffer_index(7);
        assert!(
            flags.contains(CqeFlags::BUFFER),
            "BUFFER flag should be set after set_buffer_index"
        );
        assert_eq!(
            flags.buffer_index(),
            Some(7),
            "buffer_index should return the value set by set_buffer_index"
        );
    }

    #[test_log::test]
    fn test_cqe_flags_buffer_index_zero() {
        let mut flags = CqeFlags::empty();
        flags.set_buffer_index(0);
        assert!(
            flags.contains(CqeFlags::BUFFER),
            "BUFFER flag should be set even for index 0"
        );
        assert_eq!(
            flags.buffer_index(),
            Some(0),
            "index 0 should be retrievable"
        );
    }

    #[test_log::test]
    fn test_cqe_flags_buffer_index_max() {
        let mut flags = CqeFlags::empty();
        flags.set_buffer_index(u16::MAX);
        assert_eq!(
            flags.buffer_index(),
            Some(u16::MAX),
            "maximum index value should round-trip correctly"
        );
    }

    #[test_log::test]
    fn test_cqe_flags_more_does_not_affect_buffer_index() {
        let mut flags = CqeFlags::MORE;
        flags.set_buffer_index(5);
        assert!(
            flags.contains(CqeFlags::MORE),
            "MORE flag should be preserved"
        );
        assert_eq!(
            flags.buffer_index(),
            Some(5),
            "buffer_index should still be readable when MORE is also set"
        );
    }
}
