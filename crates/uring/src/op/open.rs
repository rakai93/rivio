use std::{
    ffi::{CString, OsStr},
    os::{fd::FromRawFd, unix::ffi::OsStrExt},
    pin::Pin,
};

use bitflags::bitflags;

use crate::{
    Cqe, Sqe, fd::Fd, liburing::io_uring_prep_open, probe::UringOperation, utils::CStrDebug,
};

use super::{CheckedOp, KernelResidual};

/// Operation that opens a file.
///
/// Wraps the `openat(2)` syscall via `io_uring`. The file is always opened relative
/// to the current working directory (equivalent to passing `AT_FDCWD`).
///
/// On success, returns a new [`Fd`] owning the opened file descriptor.
#[derive(derive_more::Debug)]
pub struct Open {
    #[debug("{}", path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    path: Option<CString>,
    flags: OpenFlags,
    mode: OpenMode,
}

bitflags! {
    /// Flags for an [`Open`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/open.2.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    pub struct OpenFlags: i32 {
        const READ_ONLY = libc::O_RDONLY;
        const WRITE_ONLY = libc::O_WRONLY;
        const READ_WRITE = libc::O_RDWR;
        const APPEND = libc::O_APPEND;
        const ASYNC = libc::O_ASYNC;
        const CLOSE_ON_EXIT = libc::O_CLOEXEC;
        const CREATE = libc::O_CREAT;
        const DIRECT = libc::O_DIRECT;
        const DIRECTORY = libc::O_DIRECTORY;
        const DATA_SYNC = libc::O_DSYNC;
        const EXCLUSIVE = libc::O_EXCL;
        const LARGE_FILE = libc::O_LARGEFILE;
        const NO_ATIME = libc::O_NOATIME;
        const NO_CONTROLLING_TTY = libc::O_NOCTTY;
        const NO_FOLLOW = libc::O_NOFOLLOW;
        const NON_BLOCKING = libc::O_NONBLOCK;
        const PATH = libc::O_PATH;
        const SYNC = libc::O_SYNC;
        const TMP_FILE = libc::O_TMPFILE;
        const TRUNCATE = libc::O_TRUNC;
    }
}

bitflags! {
    /// Mode for an [`Open`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/open.2.html
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct OpenMode: u32 {
        const USER_READ = libc::S_IRUSR;
        const USER_WRITE = libc::S_IWUSR;
        const USER_EXECUTE = libc::S_IXUSR;
        const USER_READ_WRITE = OpenMode::USER_READ.bits() | OpenMode::USER_WRITE.bits();
        const USER_ALL = OpenMode::USER_READ.bits() | OpenMode::USER_WRITE.bits() | OpenMode::USER_EXECUTE.bits();

        const GROUP_READ = libc::S_IRGRP;
        const GROUP_WRITE = libc::S_IWGRP;
        const GROUP_EXECUTE = libc::S_IXGRP;
        const GROUP_READ_WRITE = OpenMode::GROUP_READ.bits() | OpenMode::GROUP_WRITE.bits();
        const GROUP_ALL = OpenMode::GROUP_READ.bits() | OpenMode::GROUP_WRITE.bits() | OpenMode::GROUP_EXECUTE.bits();

        const OTHERS_READ = libc::S_IROTH;
        const OTHERS_WRITE = libc::S_IWOTH;
        const OTHERS_EXECUTE = libc::S_IXOTH;
        const OTHERS_READ_WRITE = OpenMode::OTHERS_READ.bits() | OpenMode::OTHERS_WRITE.bits();
        const OTHERS_ALL = OpenMode::OTHERS_READ.bits() | OpenMode::OTHERS_WRITE.bits() | OpenMode::OTHERS_EXECUTE.bits();

        const SET_USER_ID = libc::S_ISUID;
        const SET_GROUP_ID = libc::S_ISGID;
        const STICKY = libc::S_ISVTX;

        const DEFAULT = OpenMode::USER_READ_WRITE.bits() | OpenMode::GROUP_READ.bits() | OpenMode::OTHERS_READ.bits();
    }
}

impl Default for OpenMode {
    #[inline]
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl Open {
    /// Creates a new open operation.
    ///
    /// # Panics
    ///
    /// This method panics if the path contains null characters.
    #[inline]
    pub fn new(path: impl AsRef<OsStr>, flags: OpenFlags, mode: OpenMode) -> Self {
        let path =
            CString::new(path.as_ref().as_bytes()).expect("path must not contain a null char");
        Self {
            path: Some(path),
            flags,
            mode,
        }
    }

    /// Returns the flags stored in this operation.
    #[inline]
    pub fn flags(&self) -> OpenFlags {
        self.flags
    }

    /// Returns the mode stored in this operation.
    #[inline]
    pub fn mode(&self) -> OpenMode {
        self.mode
    }
}

impl CheckedOp for Open {
    type Ok = Fd<'static>;
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = self.path.as_ref().expect("description called after take");
        write!(f, "open file {} as ", CStrDebug(path))?;
        if self.flags.is_empty() {
            // empty flags (here READ_ONLY) are never printed, so do it manually
            write!(f, "READ_ONLY")
        } else {
            bitflags::parser::to_writer(&self.flags, f)
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::OpenAt
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let path = self
            .path
            .as_ref()
            .expect("prepare called after take")
            .as_ptr();
        let flags = self.flags.bits();
        let mode = self.mode.bits();

        // SAFETY: ffi
        unsafe {
            io_uring_prep_open(sqe.as_sqe_ptr(), path, flags, mode);
        }
    }

    fn complete_ok(self: Pin<&mut Self>, cqe: &mut Cqe) -> Self::Ok {
        let fd = cqe.result;
        let path = self.path.as_ref().expect("complete_ok called after take");
        tracing::debug!(
            path = String::from_utf8_lossy(path.as_bytes()).as_ref(),
            flags = ?self.flags,
            mode = ?self.mode,
            fd,
            "Opened file"
        );
        // SAFETY: We just opened the file descriptor and own it.
        // TODO: In a future optimization, new fds could be installed directly
        // into fixed file slots via IORING_FILE_INDEX_ALLOC.
        unsafe { Fd::from_raw_fd(fd) }
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let path = self.get_mut().path.take()?;
        Some(Box::new(path))
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::IntoRawFd;

    use mockall::predicate::eq;

    use crate::{
        liburing::io_uring_prep_open_context,
        op::FormatDescription,
        tests::utils::{cstr_eq, ptr_eq},
    };

    use super::*;

    #[rstest::rstest]
    #[case::read_only(OpenFlags::default(), "READ_ONLY")]
    #[case::write_only(OpenFlags::WRITE_ONLY, "WRITE_ONLY")]
    #[test_log::test]
    fn test(#[case] flags: OpenFlags, #[case] desc: &'static str) {
        let mut sqe = Sqe::ZEROED;
        let mut open = Open::new("some/path", flags, OpenMode::default());
        assert_eq!(open.op_code(), UringOperation::OpenAt);
        assert_eq!(open.flags(), flags);
        assert_eq!(open.mode(), OpenMode::default());
        assert_eq!(
            FormatDescription(&open).to_string(),
            format!("open file some/path as {desc}")
        );

        let mut open = Pin::new(&mut open);

        let context = io_uring_prep_open_context();
        context
            .expect()
            .once()
            .with(
                ptr_eq(sqe.as_sqe_ptr()),
                cstr_eq(c"some/path"),
                eq(flags.bits()),
                eq(OpenMode::default().bits()),
            )
            .return_const(());

        open.as_mut().prepare(&mut sqe);
        context.checkpoint();

        let mut cqe = Cqe::ZEROED;
        cqe.result = 6;
        let fd = open.complete_ok(&mut cqe);
        assert_eq!(fd.into_raw_fd(), 6);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut open = Open::new("some/path", OpenFlags::default(), OpenMode::default());
        let residual = Pin::new(&mut open).take_kernel_residual();
        assert!(residual.is_some(), "should extract path as residual");
        let residual = Pin::new(&mut open).take_kernel_residual();
        assert!(residual.is_none(), "path already taken");
    }
}
