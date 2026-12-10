use std::{
    ffi::{CString, OsStr},
    os::unix::ffi::OsStrExt,
    pin::Pin,
};

use bitflags::bitflags;

use crate::{Cqe, Sqe, probe::UringOperation, utils::CStrDebug};

use super::{CheckedOp, KernelResidual};

/// Operation that renames a file or directory.
///
/// Wraps the `renameat2(2)` syscall via `io_uring`. Both paths are interpreted
/// relative to the current working directory (equivalent to `AT_FDCWD`).
///
/// On success, returns `()`.
#[derive(derive_more::Debug)]
pub struct RenameAt {
    #[debug("{}", old_path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    old_path: Option<CString>,
    #[debug("{}", new_path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    new_path: Option<CString>,
    flags: RenameFlags,
}

bitflags! {
    /// Flags for a [`RenameAt`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/renameat2.2.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    pub struct RenameFlags: u32 {
        /// Don't overwrite the target if it already exists.
        const NOREPLACE = libc::RENAME_NOREPLACE;
        /// Atomically exchange the old and new paths.
        const EXCHANGE = libc::RENAME_EXCHANGE;
        /// Create a whiteout object at the source (used with overlay filesystems).
        const WHITEOUT = libc::RENAME_WHITEOUT;
    }
}

impl RenameAt {
    /// Creates a new rename operation.
    ///
    /// # Panics
    ///
    /// This method panics if either path contains null characters.
    pub fn new(
        old_path: impl AsRef<OsStr>,
        new_path: impl AsRef<OsStr>,
        flags: RenameFlags,
    ) -> Self {
        let old_path = CString::new(old_path.as_ref().as_bytes())
            .expect("old_path must not contain a null char");
        let new_path = CString::new(new_path.as_ref().as_bytes())
            .expect("new_path must not contain a null char");
        Self {
            old_path: Some(old_path),
            new_path: Some(new_path),
            flags,
        }
    }
}

impl CheckedOp for RenameAt {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let old_path = self
            .old_path
            .as_ref()
            .expect("description called after take");
        let new_path = self
            .new_path
            .as_ref()
            .expect("description called after take");
        write!(
            f,
            "rename {} to {}",
            CStrDebug(old_path),
            CStrDebug(new_path)
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::RenameAt
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // TODO: use io_uring_prep_renameat once available in liburing
        let old_path = self.old_path.as_ref().expect("prepare called after take");
        let new_path = self.new_path.as_ref().expect("prepare called after take");
        sqe.opcode = UringOperation::RenameAt;
        sqe.fd = libc::AT_FDCWD;
        sqe.addr = old_path.as_ptr() as u64;
        sqe.len = libc::AT_FDCWD.cast_unsigned();
        sqe.set_addr2(new_path.as_ptr() as u64);
        sqe.op_flags = self.flags.bits();
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.get_mut();
        let old_path = this.old_path.take();
        let new_path = this.new_path.take();
        if old_path.is_none() && new_path.is_none() {
            return None;
        }
        Some(Box::new((old_path, new_path)))
    }
}

#[cfg(test)]
mod tests {
    use crate::op::FormatDescription;

    use super::*;

    #[test_log::test]
    fn test_prepare_sets_sqe_fields() {
        let mut sqe = Sqe::ZEROED;
        let mut op = RenameAt::new("old/path", "new/path", RenameFlags::NOREPLACE);
        assert_eq!(op.op_code(), UringOperation::RenameAt);
        assert_eq!(
            FormatDescription(&op).to_string(),
            "rename old/path to new/path"
        );

        let old_ptr = op.old_path.as_ref().unwrap().as_ptr() as u64;
        let new_ptr = op.new_path.as_ref().unwrap().as_ptr() as u64;
        let mut op = Pin::new(&mut op);

        op.as_mut().prepare(&mut sqe);

        assert_eq!(sqe.opcode, UringOperation::RenameAt);
        assert_eq!(sqe.fd, libc::AT_FDCWD);
        assert_eq!(sqe.addr, old_ptr);
        assert_eq!(sqe.len, libc::AT_FDCWD.cast_unsigned());
        assert_eq!(sqe.addr2(), new_ptr);
        assert_eq!(sqe.op_flags, RenameFlags::NOREPLACE.bits());

        let mut cqe = Cqe::ZEROED;
        op.complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_default_flags() {
        let mut sqe = Sqe::ZEROED;
        let mut op = RenameAt::new("a", "b", RenameFlags::default());
        Pin::new(&mut op).prepare(&mut sqe);
        assert_eq!(sqe.op_flags, 0);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut op = RenameAt::new("old", "new", RenameFlags::default());
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_some(), "should extract paths as residual");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_none(), "paths already taken");
    }
}
