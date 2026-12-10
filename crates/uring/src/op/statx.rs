use std::{
    ffi::{CString, OsStr},
    fmt::Debug,
    mem::MaybeUninit,
    os::unix::ffi::OsStrExt,
    pin::Pin,
    time::{Duration, SystemTime},
};

use bitflags::bitflags;
use pin_project::pin_project;

use crate::{
    Cqe, Sqe, SqeFlags,
    fd::Fd,
    liburing::{io_uring_prep_statx, statx, statx_timestamp},
    probe::UringOperation,
    utils::CStrDebug,
};

use super::{CheckedOp, KernelResidual, OpenMode};

/// Operation that queries extended file metadata.
///
/// Wraps the `statx(2)` syscall via `io_uring`. The `fd` is used as the directory
/// file descriptor for relative paths (equivalent to `AT_FDCWD` when `path` is
/// given). Passing `path = None` with [`StatxFlags::EMPTY_PATH`] queries the fd
/// itself.
///
/// On success, returns a [`StatxResult`] that provides typed accessors for all
/// fields returned by the kernel.
#[pin_project]
#[derive(derive_more::Debug)]
pub struct Statx {
    fd: Fd<'static>,
    #[debug("{:?}", path.as_deref().map(CStrDebug))]
    path: Option<CString>,
    flags: StatxFlags,
    mask: StatxMask,
    #[debug(skip)]
    result: Option<Box<MaybeUninit<statx>>>,
}

bitflags! {
    /// Flags for an [`Statx`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/statx.2.html
    #[derive(Default, Debug, Clone, Copy)]
    pub struct StatxFlags: i32 {
        const EMPTY_PATH = libc::AT_EMPTY_PATH;
        const NO_AUTO_MOUNT = libc::AT_NO_AUTOMOUNT;
        const SYMLINK_NO_FOLLOW = libc::AT_SYMLINK_NOFOLLOW;

        const SYNC_AS_STAT = libc::AT_STATX_SYNC_AS_STAT;
        const FORCE_SYNC = libc::AT_STATX_FORCE_SYNC;
        const DONT_SYNC = libc::AT_STATX_DONT_SYNC;
    }
}

bitflags! {
    /// Mask for an [`Statx`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/statx.2.html
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct StatxMask: u32 {
        const TYPE = libc::STATX_TYPE;
        const MODE = libc::STATX_MODE;
        const NLINK = libc::STATX_NLINK;
        const UID = libc::STATX_UID;
        const GID = libc::STATX_GID;
        const ATIME = libc::STATX_ATIME;
        const MTIME = libc::STATX_MTIME;
        const CTIME = libc::STATX_CTIME;
        const INO = libc::STATX_INO;
        const SIZE = libc::STATX_SIZE;
        const BLOCKS = libc::STATX_BLOCKS;
        const BASIC_STATS = libc::STATX_BASIC_STATS;
        const BTIME = libc::STATX_BTIME;
        const MNT_ID = libc::STATX_MNT_ID;
        #[cfg(kernel_6_1)]
        const DIRECT_IO_ALIGN = libc::STATX_DIOALIGN;
    }
}

impl Default for StatxMask {
    #[inline]
    fn default() -> Self {
        Self::BASIC_STATS
    }
}

impl Statx {
    /// Creates a new statx operation.
    ///
    /// - `fd`: file descriptor used as base for relative `path` lookups, or
    ///   as the target itself when `path` is `None` and [`StatxFlags::EMPTY_PATH`]
    ///   is set.
    /// - `path`: optional path to query relative to `fd`; `None` queries `fd`
    ///   directly (requires [`StatxFlags::EMPTY_PATH`]).
    /// - `flags`: controls path resolution and synchronisation behavior.
    /// - `mask`: bitmask of fields to fill in the result (see [`StatxMask`]).
    ///
    /// # Panics
    ///
    /// This method panics if the path contains null characters.
    pub fn new(
        fd: Fd<'static>,
        path: Option<impl AsRef<OsStr>>,
        flags: StatxFlags,
        mask: StatxMask,
    ) -> Self {
        let path = path.map(|path| {
            CString::new(path.as_ref().as_bytes()).expect("path must not contain a null char")
        });
        Self {
            fd,
            path,
            flags,
            mask,
            result: Some(Box::new(MaybeUninit::uninit())),
        }
    }
}

impl CheckedOp for Statx {
    type Ok = StatxResult;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "get statx from fd {}", self.fd)?;
        if let Some(path) = self.path.as_deref() {
            write!(f, " with path {}", CStrDebug(path))?;
        }
        Ok(())
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Statx
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let dfd = this.fd.sqe_fd();
        // Using NULL here as fallback causes EBADF even if flags include AT_EMPTY_PATH
        let path = this.path.as_deref().unwrap_or(c"").as_ptr();
        let flags = this.flags.bits();
        let mask = this.mask.bits();
        let statxbuf = this
            .result
            .as_mut()
            .expect("result must be present during prepare")
            .as_mut_ptr();

        // SAFETY: ffi
        unsafe {
            io_uring_prep_statx(sqe.as_sqe_ptr(), dfd, path, flags, mask, statxbuf);
        }
        if this.fd.is_fixed() {
            sqe.flags |= SqeFlags::FIXED_FILE;
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {
        let this = self.project();
        let result = this
            .result
            .take()
            .expect("result must be present during complete_ok");
        // SAFETY: The `statx` struct is filled by this operation
        StatxResult(unsafe { *result.assume_init() })
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.project();
        let path = this.path.take();
        let result = this.result.take();
        if path.is_none() && result.is_none() {
            return None;
        }
        Some(Box::new((path, result)))
    }
}

/// Result of a [`Statx`] operation.
#[repr(transparent)]
pub struct StatxResult(statx);

bitflags! {
    /// Typed representation of a Linux file type, see the related [man page].
    ///
    /// [man page]: https://manpages.ubuntu.com/manpages//kinetic/man7/inode.7.html
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct FileType: u32 {
        const SOCKET = libc::S_IFSOCK;
        const LINK = libc::S_IFLNK;
        const FILE = libc::S_IFREG;
        const BLOCK_DEVICE = libc::S_IFBLK;
        const DIRECTORY = libc::S_IFDIR;
        const CHARACTER_DEVICE = libc::S_IFCHR;
        const FIFO = libc::S_IFIFO;
    }
}

impl StatxResult {
    /// Returns the mask of values contained in this object.
    #[inline]
    pub fn mask(&self) -> StatxMask {
        StatxMask::from_bits_retain(self.0.stx_mask)
    }

    /// The device's block size.
    #[inline]
    pub fn block_size(&self) -> u32 {
        self.0.stx_blksize
    }

    /// Extended file attributes.
    #[inline]
    pub fn file_attributes(&self) -> u64 {
        self.0.stx_attributes
    }

    /// Mask indicating which extended file attributes are filled.
    #[inline]
    pub fn file_attributes_mask(&self) -> u64 {
        self.0.stx_attributes_mask
    }

    /// Number of hard-links.
    #[inline]
    pub fn nlinks(&self) -> u32 {
        self.0.stx_nlink
    }

    /// The file's user ID.
    #[inline]
    pub fn user_id(&self) -> u32 {
        self.0.stx_uid
    }

    /// The file's group ID.
    #[inline]
    pub fn group_id(&self) -> u32 {
        self.0.stx_gid
    }

    /// The file's type.
    #[inline]
    pub fn file_type(&self) -> FileType {
        FileType::from_bits_retain(u32::from(self.0.stx_mode) & libc::S_IFMT)
    }

    /// The file's mode.
    #[inline]
    pub fn mode(&self) -> OpenMode {
        OpenMode::from_bits_retain(u32::from(self.0.stx_mode) & !libc::S_IFMT)
    }

    /// The inode number.
    #[inline]
    pub fn inode(&self) -> u64 {
        self.0.stx_ino
    }

    /// The file's size.
    #[inline]
    pub fn size(&self) -> u64 {
        self.0.stx_size
    }

    /// Number of 512B blocks allocated for this file.
    #[inline]
    pub fn blocks(&self) -> u64 {
        self.0.stx_blocks
    }

    /// Last access timestamp.
    #[inline]
    pub fn atime(&self) -> SystemTime {
        statx_timestamp_to_system_time(self.0.stx_atime)
    }

    /// Creation timestamp.
    #[inline]
    pub fn btime(&self) -> SystemTime {
        statx_timestamp_to_system_time(self.0.stx_btime)
    }

    /// Last status change timestamp.
    #[inline]
    pub fn ctime(&self) -> SystemTime {
        statx_timestamp_to_system_time(self.0.stx_ctime)
    }

    /// Last modification timestamp.
    #[inline]
    pub fn mtime(&self) -> SystemTime {
        statx_timestamp_to_system_time(self.0.stx_mtime)
    }

    /// The file device's major.
    #[inline]
    pub fn device_major(&self) -> u32 {
        self.0.stx_dev_major
    }

    /// The file device's minor.
    #[inline]
    pub fn device_minor(&self) -> u32 {
        self.0.stx_dev_minor
    }

    /// The underlying mount ID.
    #[inline]
    pub fn mount_id(&self) -> u64 {
        self.0.stx_mnt_id
    }
}

#[inline]
fn statx_timestamp_to_system_time(timestamp: statx_timestamp) -> SystemTime {
    let duration = Duration::new(
        timestamp.tv_sec.try_into().expect("timestamp too large"),
        timestamp.tv_nsec,
    );
    SystemTime::UNIX_EPOCH + duration
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use mockall::predicate::eq;
    use std::ffi::CStr;

    use crate::{
        liburing::io_uring_prep_statx_context,
        op::FormatDescription,
        tests::utils::{cstr_eq, ptr_eq},
    };

    use super::*;

    fn system_time_to_statx_timestamp(time: SystemTime) -> statx_timestamp {
        let diff = time.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        statx_timestamp {
            tv_sec: diff.as_secs().try_into().unwrap(),
            tv_nsec: diff.subsec_nanos(),
            __reserved: 0,
        }
    }

    #[rstest::rstest]
    #[case::with_path(Some("some/path"), c"some/path", " with path some/path")]
    #[case::without_path(None, c"", "")]
    #[test_log::test]
    fn test(
        #[case] path: Option<&'static str>,
        #[case] expected_path: &'static CStr,
        #[case] desc_ext: &'static str,
    ) {
        let mut sqe = Sqe::ZEROED;
        let fd = Fd::from_into_raw_fd(5);
        let mut statx = Statx::new(fd, path, StatxFlags::default(), StatxMask::default());
        assert_eq!(statx.op_code(), UringOperation::Statx);
        assert_eq!(
            FormatDescription(&statx).to_string(),
            format!("get statx from fd 5{desc_ext}")
        );

        let mut statx = Pin::new(&mut statx);

        let context = io_uring_prep_statx_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                eq(5),
                cstr_eq(expected_path),
                eq(StatxFlags::default().bits()),
                eq(StatxMask::default().bits()),
                ptr_eq(statx.result.as_mut().unwrap().as_mut_ptr()),
            )
            .return_const(());

        statx.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let atime = SystemTime::now();
        let btime = atime - Duration::from_secs(1);
        let ctime = atime - Duration::from_mins(1);
        let mtime = atime - Duration::from_hours(1);

        // SAFETY: Zeroed `statx`
        let mut result: statx = unsafe { std::mem::zeroed() };
        result.stx_mask = StatxMask::default().bits();
        result.stx_blksize = 512;
        result.stx_attributes = 123;
        result.stx_attributes_mask = 456;
        result.stx_nlink = 1;
        result.stx_uid = 2;
        result.stx_gid = 3;
        result.stx_mode = (FileType::FILE.bits() | OpenMode::USER_READ.bits()) as u16;
        result.stx_ino = 4;
        result.stx_size = 5;
        result.stx_blocks = 6;
        result.stx_atime = system_time_to_statx_timestamp(atime);
        result.stx_btime = system_time_to_statx_timestamp(btime);
        result.stx_ctime = system_time_to_statx_timestamp(ctime);
        result.stx_mtime = system_time_to_statx_timestamp(mtime);
        result.stx_dev_major = 7;
        result.stx_dev_minor = 8;
        result.stx_mnt_id = 9;
        **statx.result.as_mut().unwrap() = MaybeUninit::new(result);

        let mut cqe = Cqe::ZEROED;
        let result = statx.complete_ok(&mut cqe);
        assert_eq!(result.mask(), StatxMask::default());
        assert_eq!(result.block_size(), 512);
        assert_eq!(result.file_attributes(), 123);
        assert_eq!(result.file_attributes_mask(), 456);
        assert_eq!(result.nlinks(), 1);
        assert_eq!(result.user_id(), 2);
        assert_eq!(result.group_id(), 3);
        assert_eq!(result.file_type(), FileType::FILE);
        assert_eq!(result.mode(), OpenMode::USER_READ);
        assert_eq!(result.inode(), 4);
        assert_eq!(result.size(), 5);
        assert_eq!(result.blocks(), 6);
        assert_eq!(result.atime(), atime);
        assert_eq!(result.btime(), btime);
        assert_eq!(result.ctime(), ctime);
        assert_eq!(result.mtime(), mtime);
        assert_eq!(result.device_major(), 7);
        assert_eq!(result.device_minor(), 8);
        assert_eq!(result.mount_id(), 9);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let fd = Fd::from_into_raw_fd(5);
        let mut statx = Statx::new(
            fd,
            Some("path"),
            StatxFlags::default(),
            StatxMask::default(),
        );
        let mut statx = Pin::new(&mut statx);

        let residual = statx.as_mut().take_kernel_residual();
        assert!(residual.is_some());

        let residual = statx.as_mut().take_kernel_residual();
        assert!(residual.is_none());
    }
}
