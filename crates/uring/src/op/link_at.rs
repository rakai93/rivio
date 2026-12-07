use std::{
    ffi::{CString, OsStr},
    os::unix::ffi::OsStrExt,
    pin::Pin,
};

use bitflags::bitflags;

use crate::{Cqe, Sqe, probe::UringOperation, utils::CStrDebug};

use super::{CheckedOp, KernelResidual};

/// Operation that creates a hard link.
///
/// Wraps the `linkat(2)` syscall via `io_uring`. Both paths are interpreted
/// relative to the current working directory (equivalent to `AT_FDCWD`).
///
/// On success, returns `()`.
#[derive(derive_more::Debug)]
pub struct LinkAt {
    #[debug("{}", old_path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    old_path: Option<CString>,
    #[debug("{}", new_path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    new_path: Option<CString>,
    flags: LinkFlags,
}

bitflags! {
    /// Flags for a [`LinkAt`] operation, see the related [man page].
    ///
    /// [man page]: https://www.man7.org/linux/man-pages/man2/linkat.2.html
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    pub struct LinkFlags: u32 {
        /// Follow symbolic links when resolving the old path.
        const SYMLINK_FOLLOW = libc::AT_SYMLINK_FOLLOW.cast_unsigned();
        /// Allow linking to an empty path (requires `CAP_DAC_READ_SEARCH`).
        const EMPTY_PATH = libc::AT_EMPTY_PATH.cast_unsigned();
    }
}

impl LinkAt {
    /// Creates a new hard link operation.
    ///
    /// # Panics
    ///
    /// This method panics if either path contains null characters.
    pub fn new(old_path: impl AsRef<OsStr>, new_path: impl AsRef<OsStr>, flags: LinkFlags) -> Self {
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

impl CheckedOp for LinkAt {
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
            "hard link {} to {}",
            CStrDebug(old_path),
            CStrDebug(new_path)
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::LinkAt
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // TODO: use io_uring_prep_linkat once available in liburing
        let old_path = self.old_path.as_ref().expect("prepare called after take");
        let new_path = self.new_path.as_ref().expect("prepare called after take");
        sqe.opcode = UringOperation::LinkAt;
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
        let mut op = LinkAt::new("original", "link", LinkFlags::SYMLINK_FOLLOW);
        assert_eq!(op.op_code(), UringOperation::LinkAt);
        assert_eq!(
            FormatDescription(&op).to_string(),
            "hard link original to link"
        );

        let old_ptr = op.old_path.as_ref().unwrap().as_ptr() as u64;
        let new_ptr = op.new_path.as_ref().unwrap().as_ptr() as u64;
        let mut op = Pin::new(&mut op);

        op.as_mut().prepare(&mut sqe);

        assert_eq!(sqe.opcode, UringOperation::LinkAt);
        assert_eq!(sqe.fd, libc::AT_FDCWD);
        assert_eq!(sqe.addr, old_ptr);
        assert_eq!(sqe.len, libc::AT_FDCWD.cast_unsigned());
        assert_eq!(sqe.addr2(), new_ptr);
        assert_eq!(sqe.op_flags, LinkFlags::SYMLINK_FOLLOW.bits());

        let mut cqe = Cqe::ZEROED;
        op.complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_default_flags() {
        let mut sqe = Sqe::ZEROED;
        let mut op = LinkAt::new("a", "b", LinkFlags::default());
        Pin::new(&mut op).prepare(&mut sqe);
        assert_eq!(sqe.op_flags, 0);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut op = LinkAt::new("original", "link", LinkFlags::default());
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_some(), "should extract paths as residual");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_none(), "paths already taken");
    }
}
