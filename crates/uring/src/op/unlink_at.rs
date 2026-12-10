use std::{
    ffi::{CString, OsStr},
    os::unix::ffi::OsStrExt,
    pin::Pin,
};

use bitflags::bitflags;

use crate::{Cqe, Sqe, probe::UringOperation, utils::CStrDebug};

use super::{CheckedOp, KernelResidual};

/// Operation that deletes a file or directory entry.
///
/// Wraps the `unlinkat(2)` syscall via `io_uring`. The path is interpreted
/// relative to the current working directory (equivalent to `AT_FDCWD`).
///
/// To remove a directory, set [`UnlinkFlags::REMOVEDIR`]. Without this flag,
/// the operation removes a file (like `unlink(2)`).
///
/// On success, returns `()`.
#[derive(derive_more::Debug)]
pub struct UnlinkAt {
    #[debug("{}", path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    path: Option<CString>,
    flags: UnlinkFlags,
}

bitflags! {
    /// Flags for an [`UnlinkAt`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/unlinkat.2.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    pub struct UnlinkFlags: u32 {
        /// Remove a directory instead of a file (equivalent to `rmdir(2)`).
        const REMOVEDIR = libc::AT_REMOVEDIR.cast_unsigned();
    }
}

impl UnlinkAt {
    /// Creates a new unlink operation.
    ///
    /// # Panics
    ///
    /// This method panics if the path contains null characters.
    pub fn new(path: impl AsRef<OsStr>, flags: UnlinkFlags) -> Self {
        let path =
            CString::new(path.as_ref().as_bytes()).expect("path must not contain a null char");
        Self {
            path: Some(path),
            flags,
        }
    }
}

impl CheckedOp for UnlinkAt {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = self.path.as_ref().expect("description called after take");
        if self.flags.contains(UnlinkFlags::REMOVEDIR) {
            write!(f, "remove directory {}", CStrDebug(path))
        } else {
            write!(f, "unlink {}", CStrDebug(path))
        }
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::UnlinkAt
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // TODO: use io_uring_prep_unlinkat once available in liburing
        let path = self.path.as_ref().expect("prepare called after take");
        sqe.opcode = UringOperation::UnlinkAt;
        sqe.fd = libc::AT_FDCWD;
        sqe.addr = path.as_ptr() as u64;
        sqe.op_flags = self.flags.bits();
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let path = self.get_mut().path.take()?;
        Some(Box::new(path))
    }
}

#[cfg(test)]
mod tests {
    use crate::op::FormatDescription;

    use super::*;

    #[test_log::test]
    fn test_prepare_unlink_file() {
        let mut sqe = Sqe::ZEROED;
        let mut op = UnlinkAt::new("some/file", UnlinkFlags::default());
        assert_eq!(op.op_code(), UringOperation::UnlinkAt);
        assert_eq!(FormatDescription(&op).to_string(), "unlink some/file");

        let path_ptr = op.path.as_ref().unwrap().as_ptr() as u64;
        let mut op = Pin::new(&mut op);

        op.as_mut().prepare(&mut sqe);

        assert_eq!(sqe.opcode, UringOperation::UnlinkAt);
        assert_eq!(sqe.fd, libc::AT_FDCWD);
        assert_eq!(sqe.addr, path_ptr);
        assert_eq!(sqe.op_flags, 0);

        let mut cqe = Cqe::ZEROED;
        op.complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_prepare_remove_dir() {
        let mut sqe = Sqe::ZEROED;
        let mut op = UnlinkAt::new("some/dir", UnlinkFlags::REMOVEDIR);
        assert_eq!(
            FormatDescription(&op).to_string(),
            "remove directory some/dir"
        );

        let mut op = Pin::new(&mut op);
        op.as_mut().prepare(&mut sqe);

        assert_eq!(sqe.op_flags, UnlinkFlags::REMOVEDIR.bits());
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut op = UnlinkAt::new("some/file", UnlinkFlags::default());
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_some(), "should extract path as residual");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_none(), "path already taken");
    }
}
