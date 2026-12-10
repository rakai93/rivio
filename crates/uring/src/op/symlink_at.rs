use std::{
    ffi::{CString, OsStr},
    os::unix::ffi::OsStrExt,
    pin::Pin,
};

use crate::{Cqe, Sqe, probe::UringOperation, utils::CStrDebug};

use super::{CheckedOp, KernelResidual};

/// Operation that creates a symbolic link.
///
/// Wraps the `symlinkat(2)` syscall via `io_uring`. The link path is interpreted
/// relative to the current working directory (equivalent to `AT_FDCWD`).
///
/// On success, returns `()`.
#[derive(derive_more::Debug)]
pub struct SymlinkAt {
    #[debug("{}", target.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    target: Option<CString>,
    #[debug("{}", link_path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    link_path: Option<CString>,
}

impl SymlinkAt {
    /// Creates a new symlink operation.
    ///
    /// `target` is the path that the symlink will point to.
    /// `link_path` is the path where the symlink will be created.
    ///
    /// # Panics
    ///
    /// This method panics if either path contains null characters.
    pub fn new(target: impl AsRef<OsStr>, link_path: impl AsRef<OsStr>) -> Self {
        let target =
            CString::new(target.as_ref().as_bytes()).expect("target must not contain a null char");
        let link_path = CString::new(link_path.as_ref().as_bytes())
            .expect("link_path must not contain a null char");
        Self {
            target: Some(target),
            link_path: Some(link_path),
        }
    }
}

impl CheckedOp for SymlinkAt {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let target = self.target.as_ref().expect("description called after take");
        let link_path = self
            .link_path
            .as_ref()
            .expect("description called after take");
        write!(
            f,
            "create symlink {} -> {}",
            CStrDebug(link_path),
            CStrDebug(target)
        )
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::SymlinkAt
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // TODO: use io_uring_prep_symlinkat once available in liburing
        let target = self.target.as_ref().expect("prepare called after take");
        let link_path = self.link_path.as_ref().expect("prepare called after take");
        sqe.opcode = UringOperation::SymlinkAt;
        sqe.fd = libc::AT_FDCWD;
        sqe.addr = target.as_ptr() as u64;
        sqe.set_addr2(link_path.as_ptr() as u64);
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) -> Self::Ok {}

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        let this = self.get_mut();
        let target = this.target.take();
        let link_path = this.link_path.take();
        if target.is_none() && link_path.is_none() {
            return None;
        }
        Some(Box::new((target, link_path)))
    }
}

#[cfg(test)]
mod tests {
    use crate::op::FormatDescription;

    use super::*;

    #[test_log::test]
    fn test_prepare_sets_sqe_fields() {
        let mut sqe = Sqe::ZEROED;
        let mut op = SymlinkAt::new("/target/path", "link/path");
        assert_eq!(op.op_code(), UringOperation::SymlinkAt);
        assert_eq!(
            FormatDescription(&op).to_string(),
            "create symlink link/path -> /target/path"
        );

        let target_ptr = op.target.as_ref().unwrap().as_ptr() as u64;
        let link_ptr = op.link_path.as_ref().unwrap().as_ptr() as u64;
        let mut op = Pin::new(&mut op);

        op.as_mut().prepare(&mut sqe);

        assert_eq!(sqe.opcode, UringOperation::SymlinkAt);
        assert_eq!(sqe.fd, libc::AT_FDCWD);
        assert_eq!(sqe.addr, target_ptr);
        assert_eq!(sqe.addr2(), link_ptr);

        let mut cqe = Cqe::ZEROED;
        op.complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut op = SymlinkAt::new("/target", "link");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_some(), "should extract paths as residual");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_none(), "paths already taken");
    }
}
