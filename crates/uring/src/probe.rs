use std::ptr::NonNull;

use error_stack::{IntoReport, Report};

use crate::{
    Result,
    liburing::{
        io_uring, io_uring_free_probe, io_uring_get_probe, io_uring_get_probe_ring,
        io_uring_opcode_supported, io_uring_probe,
    },
};

/// Holds information about the capabilities of this kernel.
///
/// Probing queries the kernel (via [`io_uring_get_probe`] or [`io_uring_get_probe_ring`]) to
/// determine which [`UringOperation`] codes are available on the running system. This matters
/// because `io_uring` opcodes are added across kernel versions; submitting an unsupported opcode
/// would result in a runtime error.
///
/// Results are cached after the first query so that repeated calls to [`Probe::opcode_supported`]
/// do not incur repeated kernel round-trips. Operations can also be forcibly marked unsupported
/// via [`Probe::unsupport_opcode`], which is useful for testing or working around known-buggy
/// kernel versions.
#[derive(Debug)]
pub struct Probe {
    raw: NonNull<io_uring_probe>,
    /// Bit N set means opcode N has been queried.
    probed: u64,
    /// Bit N set means opcode N is supported (only valid when the corresponding `probed` bit is set).
    supported: u64,
}

/// Enumeration of ``io_uring`` operation codes, see the related [man page].
///
/// [man page]: https://man7.org/linux/man-pages/man2/io_uring_enter.2.html
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
// io_uring opcodes are sequential values starting at 0; all current opcodes fit in u8
#[allow(clippy::cast_possible_truncation)]
pub enum UringOperation {
    /// No-op; does nothing but generates a completion event.
    Nop = rivio_liburing_sys::io_uring_op_IORING_OP_NOP as u8,
    /// Vectored read (scatter).
    Readv = rivio_liburing_sys::io_uring_op_IORING_OP_READV as u8,
    /// Vectored write (gather).
    Writev = rivio_liburing_sys::io_uring_op_IORING_OP_WRITEV as u8,
    /// File sync (`fsync(2)`).
    Fsync = rivio_liburing_sys::io_uring_op_IORING_OP_FSYNC as u8,
    /// Read using a pre-registered buffer.
    ReadFixed = rivio_liburing_sys::io_uring_op_IORING_OP_READ_FIXED as u8,
    /// Write using a pre-registered buffer.
    WriteFixed = rivio_liburing_sys::io_uring_op_IORING_OP_WRITE_FIXED as u8,
    /// Add a poll event monitor.
    PollAdd = rivio_liburing_sys::io_uring_op_IORING_OP_POLL_ADD as u8,
    /// Remove a previously added poll monitor.
    PollRemove = rivio_liburing_sys::io_uring_op_IORING_OP_POLL_REMOVE as u8,
    /// Sync a file range (`sync_file_range(2)`).
    SyncFileRange = rivio_liburing_sys::io_uring_op_IORING_OP_SYNC_FILE_RANGE as u8,
    /// Send a message on a socket (`sendmsg(2)`).
    SendMsg = rivio_liburing_sys::io_uring_op_IORING_OP_SENDMSG as u8,
    /// Receive a message from a socket (`recvmsg(2)`).
    RecvMsg = rivio_liburing_sys::io_uring_op_IORING_OP_RECVMSG as u8,
    /// Wait for a timeout to expire.
    Timeout = rivio_liburing_sys::io_uring_op_IORING_OP_TIMEOUT as u8,
    /// Remove a previously submitted timeout.
    TimeoutRemove = rivio_liburing_sys::io_uring_op_IORING_OP_TIMEOUT_REMOVE as u8,
    /// Accept a connection on a socket (`accept4(2)`).
    Accept = rivio_liburing_sys::io_uring_op_IORING_OP_ACCEPT as u8,
    /// Cancel a previously submitted operation.
    AsyncCancel = rivio_liburing_sys::io_uring_op_IORING_OP_ASYNC_CANCEL as u8,
    /// Timeout linked to the previous operation.
    LinkTimeout = rivio_liburing_sys::io_uring_op_IORING_OP_LINK_TIMEOUT as u8,
    /// Connect a socket (`connect(2)`).
    Connect = rivio_liburing_sys::io_uring_op_IORING_OP_CONNECT as u8,
    /// Allocate or deallocate file space (`fallocate(2)`).
    Fallocate = rivio_liburing_sys::io_uring_op_IORING_OP_FALLOCATE as u8,
    /// Open a file relative to a directory fd (`openat(2)`).
    OpenAt = rivio_liburing_sys::io_uring_op_IORING_OP_OPENAT as u8,
    /// Close a file descriptor (`close(2)`).
    Close = rivio_liburing_sys::io_uring_op_IORING_OP_CLOSE as u8,
    /// Update the registered file set.
    FilesUpdate = rivio_liburing_sys::io_uring_op_IORING_OP_FILES_UPDATE as u8,
    /// Get file status (`statx(2)`).
    Statx = rivio_liburing_sys::io_uring_op_IORING_OP_STATX as u8,
    /// Read from a file descriptor.
    Read = rivio_liburing_sys::io_uring_op_IORING_OP_READ as u8,
    /// Write to a file descriptor.
    Write = rivio_liburing_sys::io_uring_op_IORING_OP_WRITE as u8,
    /// File access pattern advice (`fadvise(2)`).
    Fadvise = rivio_liburing_sys::io_uring_op_IORING_OP_FADVISE as u8,
    /// Memory access pattern advice (`madvise(2)`).
    Madvise = rivio_liburing_sys::io_uring_op_IORING_OP_MADVISE as u8,
    /// Send data on a socket (`send(2)`).
    Send = rivio_liburing_sys::io_uring_op_IORING_OP_SEND as u8,
    /// Receive data from a socket (`recv(2)`).
    Recv = rivio_liburing_sys::io_uring_op_IORING_OP_RECV as u8,
    /// Open a file with extended options (`openat2(2)`).
    OpenAt2 = rivio_liburing_sys::io_uring_op_IORING_OP_OPENAT2 as u8,
    /// Epoll control (`epoll_ctl(2)`).
    EpollCtl = rivio_liburing_sys::io_uring_op_IORING_OP_EPOLL_CTL as u8,
    /// Splice data between file descriptors (`splice(2)`).
    Splice = rivio_liburing_sys::io_uring_op_IORING_OP_SPLICE as u8,
    /// Provide buffers to a buffer group for kernel use.
    ProvideBuffers = rivio_liburing_sys::io_uring_op_IORING_OP_PROVIDE_BUFFERS as u8,
    /// Remove previously provided buffers.
    RemoveBuffers = rivio_liburing_sys::io_uring_op_IORING_OP_REMOVE_BUFFERS as u8,
    /// Duplicate pipe content (`tee(2)`).
    Tee = rivio_liburing_sys::io_uring_op_IORING_OP_TEE as u8,
    /// Shut down part of a socket connection (`shutdown(2)`).
    Shutdown = rivio_liburing_sys::io_uring_op_IORING_OP_SHUTDOWN as u8,
    /// Rename a file (`renameat2(2)`).
    RenameAt = rivio_liburing_sys::io_uring_op_IORING_OP_RENAMEAT as u8,
    /// Delete a file (`unlinkat(2)`).
    UnlinkAt = rivio_liburing_sys::io_uring_op_IORING_OP_UNLINKAT as u8,
    /// Create a directory (`mkdirat(2)`).
    MkdirAt = rivio_liburing_sys::io_uring_op_IORING_OP_MKDIRAT as u8,
    /// Create a symbolic link (`symlinkat(2)`).
    SymlinkAt = rivio_liburing_sys::io_uring_op_IORING_OP_SYMLINKAT as u8,
    /// Create a hard link (`linkat(2)`).
    LinkAt = rivio_liburing_sys::io_uring_op_IORING_OP_LINKAT as u8,
    /// Send a message to another ring.
    MsgRing = rivio_liburing_sys::io_uring_op_IORING_OP_MSG_RING as u8,
    /// Set an extended attribute on a file descriptor.
    FsetXattr = rivio_liburing_sys::io_uring_op_IORING_OP_FSETXATTR as u8,
    /// Set an extended attribute by path.
    SetXattr = rivio_liburing_sys::io_uring_op_IORING_OP_SETXATTR as u8,
    /// Get an extended attribute from a file descriptor.
    FgetXattr = rivio_liburing_sys::io_uring_op_IORING_OP_FGETXATTR as u8,
    /// Get an extended attribute by path.
    GetXattr = rivio_liburing_sys::io_uring_op_IORING_OP_GETXATTR as u8,
    /// Create a socket (`socket(2)`).
    Socket = rivio_liburing_sys::io_uring_op_IORING_OP_SOCKET as u8,
    /// Issue a device-specific uring command.
    UringCmd = rivio_liburing_sys::io_uring_op_IORING_OP_URING_CMD as u8,
    /// Zero-copy send.
    SendZc = rivio_liburing_sys::io_uring_op_IORING_OP_SEND_ZC as u8,
    /// Zero-copy sendmsg.
    SendMsgZc = rivio_liburing_sys::io_uring_op_IORING_OP_SENDMSG_ZC as u8,
    /// Multishot read (provides multiple buffers).
    ReadMultishot = rivio_liburing_sys::io_uring_op_IORING_OP_READ_MULTISHOT as u8,
    /// Wait for a process state change (`waitid(2)`).
    WaitId = rivio_liburing_sys::io_uring_op_IORING_OP_WAITID as u8,
    /// Wait on a futex.
    FutexWait = rivio_liburing_sys::io_uring_op_IORING_OP_FUTEX_WAIT as u8,
    /// Wake waiters on a futex.
    FutexWake = rivio_liburing_sys::io_uring_op_IORING_OP_FUTEX_WAKE as u8,
    /// Wait on multiple futexes.
    FutexWaitv = rivio_liburing_sys::io_uring_op_IORING_OP_FUTEX_WAITV as u8,
    /// Install a fixed file descriptor into the process fd table.
    FixedFdInstall = rivio_liburing_sys::io_uring_op_IORING_OP_FIXED_FD_INSTALL as u8,
    /// Truncate a file (`ftruncate(2)`).
    Ftruncate = rivio_liburing_sys::io_uring_op_IORING_OP_FTRUNCATE as u8,
    /// Bind a socket to an address (`bind(2)`).
    Bind = rivio_liburing_sys::io_uring_op_IORING_OP_BIND as u8,
    /// Listen for connections on a socket (`listen(2)`).
    Listen = rivio_liburing_sys::io_uring_op_IORING_OP_LISTEN as u8,
}

impl Probe {
    /// Creates a new probe.
    ///
    /// # Errors
    ///
    /// If the [`io_uring_get_probe`] call fails, this method returns an I/O error.
    pub fn new() -> Result<Self> {
        // SAFETY: ffi
        let raw = NonNull::new(unsafe { io_uring_get_probe() }).ok_or_else(probe_err)?;
        Ok(Self {
            raw,
            probed: 0,
            supported: 0,
        })
    }

    /// Creates a new probe by testing the given ring's capabilities.
    ///
    /// Unlike [`Probe::new`], which allocates a temporary ring internally, this method
    /// tests the specific ring pointed to by `ring`, which may have a different feature set
    /// if the ring was created with non-default flags.
    pub(crate) fn from_ring(ring: *mut io_uring) -> Result<Self> {
        // SAFETY: ffi
        let raw = NonNull::new(unsafe { io_uring_get_probe_ring(ring) }).ok_or_else(probe_err)?;
        Ok(Self {
            raw,
            probed: 0,
            supported: 0,
        })
    }

    /// Manually marks an operation code as unsupported.
    ///
    /// This is useful for testing or for disabling operations that are known to be buggy on
    /// certain kernel versions. Once marked, [`Probe::opcode_supported`] will return `false`
    /// for the given `op` without querying the kernel.
    pub fn unsupport_opcode(&mut self, op: UringOperation) {
        tracing::debug!(?op, "Manually marking opcode as unsupported");
        let bit = 1u64 << op as u8;
        self.probed |= bit;
        self.supported &= !bit;
    }

    /// Checks whether an ``io_uring`` operation code is supported.
    #[allow(clippy::inline_always)] // Benchmarks identified function call overhead
    #[inline(always)]
    pub fn opcode_supported(&mut self, op: UringOperation) -> bool {
        let bit = 1u64 << op as u8;
        if self.probed & bit != 0 {
            self.supported & bit != 0
        } else {
            self.opcode_supported_slow(op, bit)
        }
    }

    /// Slow path: queries the kernel for opcode support and caches the result.
    #[inline(never)]
    fn opcode_supported_slow(&mut self, op: UringOperation, bit: u64) -> bool {
        // SAFETY: ffi, `probe` was allocated using `io_uring_get_probe*`
        #[allow(clippy::cast_possible_wrap)]
        let is_supported = unsafe { io_uring_opcode_supported(self.raw.as_ptr(), op as i32) != 0 };
        tracing::debug!(
            ?op,
            supported = is_supported,
            "Queried kernel for opcode support"
        );
        self.probed |= bit;
        if is_supported {
            self.supported |= bit;
        }
        is_supported
    }
}

#[inline(never)]
#[cold]
/// Constructs an I/O error report for probe failures.
fn probe_err() -> Report<std::io::Error> {
    std::io::Error::from(std::io::ErrorKind::Other)
        .into_report()
        .attach("failed to get io_uring probe")
}

impl Drop for Probe {
    fn drop(&mut self) {
        // SAFETY: ffi, `probe` was allocated uring `io_uring_get_probe*`
        unsafe {
            io_uring_free_probe(self.raw.as_ptr());
        }
    }
}

#[cfg(test)]
mod tests {
    use mockall::{Sequence, predicate::eq};

    use crate::{
        liburing::{
            io_uring_free_probe_context, io_uring_get_probe_context,
            io_uring_get_probe_ring_context, io_uring_opcode_supported_context,
        },
        tests::utils::ptr_eq,
    };

    use super::*;

    #[test_log::test]
    fn test_supported_opcode_is_found() {
        // SAFETY: we never dereference this
        let mut probe_box = Box::new(unsafe { std::mem::zeroed::<io_uring_probe>() });
        let probe_ptr = std::ptr::from_mut(&mut *probe_box);

        let get = io_uring_get_probe_context();
        let supported = io_uring_opcode_supported_context();
        let free = io_uring_free_probe_context();

        let mut seq = Sequence::new();
        get.expect()
            .once()
            .in_sequence(&mut seq)
            .return_const_st(probe_ptr);
        supported
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(probe_ptr), eq(UringOperation::Nop as i32))
            .return_const(true);
        free.expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(probe_ptr))
            .return_const(());

        let mut probe = Probe::new().expect("Probe::new should succeed");
        assert!(
            probe.opcode_supported(UringOperation::Nop),
            "opcode_supported should return true when the kernel reports the opcode as supported"
        );
    }

    #[test_log::test]
    fn test_opcode_supported_is_cached_after_first_check() {
        // SAFETY: we never dereference this
        let mut probe_box = Box::new(unsafe { std::mem::zeroed::<io_uring_probe>() });
        let probe_ptr = std::ptr::from_mut(&mut *probe_box);

        let get = io_uring_get_probe_context();
        let supported = io_uring_opcode_supported_context();
        let free = io_uring_free_probe_context();

        let mut seq = Sequence::new();
        get.expect()
            .once()
            .in_sequence(&mut seq)
            .return_const_st(probe_ptr);
        // FFI must be invoked exactly once even when opcode is checked multiple times
        supported
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(probe_ptr), eq(UringOperation::Nop as i32))
            .return_const(true);
        free.expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(probe_ptr))
            .return_const(());

        let mut probe = Probe::new().expect("Probe::new should succeed");
        assert!(probe.opcode_supported(UringOperation::Nop));
        assert!(
            probe.opcode_supported(UringOperation::Nop),
            "second check should use the cached result without issuing another kernel probe"
        );
    }

    #[test_log::test]
    fn test_manually_unsupported_opcode_returns_false() {
        // SAFETY: we never dereference this
        let mut probe_box = Box::new(unsafe { std::mem::zeroed::<io_uring_probe>() });
        let probe_ptr = std::ptr::from_mut(&mut *probe_box);

        let get = io_uring_get_probe_context();
        let supported = io_uring_opcode_supported_context();
        let free = io_uring_free_probe_context();

        get.expect().once().return_const_st(probe_ptr);
        // Manually unsupported opcodes must never reach the kernel probe
        supported.expect().never();
        free.expect()
            .once()
            .with(ptr_eq(probe_ptr))
            .return_const(());

        let mut probe = Probe::new().expect("Probe::new should succeed");
        probe.unsupport_opcode(UringOperation::Accept);
        assert!(
            !probe.opcode_supported(UringOperation::Accept),
            "opcode_supported should return false for manually unsupported opcodes without FFI call"
        );
    }

    #[test_log::test]
    fn test_new_returns_error_when_kernel_probe_fails() {
        let get = io_uring_get_probe_context();
        let free = io_uring_free_probe_context();

        get.expect().once().return_const_st(std::ptr::null_mut());
        free.expect().never();

        let err =
            Probe::new().expect_err("Probe::new should fail when the kernel returns a null probe");
        assert!(
            err.downcast_ref::<std::io::Error>().is_some(),
            "error should wrap an I/O error"
        );
    }

    #[test_log::test]
    fn test_from_ring_passes_ring_pointer_to_kernel() {
        // SAFETY: we never dereference this ring or probe
        let mut ring = Box::new(unsafe { std::mem::zeroed::<io_uring>() });
        let ring_ptr = std::ptr::from_mut(&mut *ring);
        // SAFETY: we never dereference this probe
        let mut probe_box = Box::new(unsafe { std::mem::zeroed::<io_uring_probe>() });
        let probe_ptr = std::ptr::from_mut(&mut *probe_box);

        let get = io_uring_get_probe_ring_context();
        let supported = io_uring_opcode_supported_context();
        let free = io_uring_free_probe_context();

        let mut seq = Sequence::new();
        get.expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(ring_ptr))
            .return_const_st(probe_ptr);
        supported
            .expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(probe_ptr), eq(UringOperation::Nop as i32))
            .return_const(true);
        free.expect()
            .once()
            .in_sequence(&mut seq)
            .with(ptr_eq(probe_ptr))
            .return_const(());

        let mut probe =
            Probe::from_ring(ring_ptr).expect("from_ring should succeed with a valid ring");
        assert!(
            probe.opcode_supported(UringOperation::Nop),
            "probe created from ring should support opcodes"
        );
    }

    #[test_log::test]
    fn test_from_ring_returns_error_when_kernel_probe_fails() {
        // SAFETY: we never dereference this ring
        let mut ring = Box::new(unsafe { std::mem::zeroed::<io_uring>() });
        let ring_ptr = std::ptr::from_mut(&mut *ring);

        let get = io_uring_get_probe_ring_context();
        let free = io_uring_free_probe_context();

        get.expect()
            .once()
            .with(ptr_eq(ring_ptr))
            .return_const_st(std::ptr::null_mut());
        free.expect().never();

        let err = Probe::from_ring(ring_ptr)
            .expect_err("from_ring should fail when the kernel returns a null probe");
        assert!(
            err.downcast_ref::<std::io::Error>().is_some(),
            "error should wrap an I/O error"
        );
    }
}
