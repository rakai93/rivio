use std::{
    ffi::{CString, OsStr},
    os::unix::ffi::OsStrExt,
    pin::Pin,
};

use crate::{Cqe, Sqe, probe::UringOperation, utils::CStrDebug};

use super::{CheckedOp, KernelResidual, OpenMode};

/// Operation that creates a directory.
///
/// Wraps the `mkdirat(2)` syscall via `io_uring`. The path is interpreted
/// relative to the current working directory (equivalent to `AT_FDCWD`).
///
/// On success, returns `()`.
#[derive(derive_more::Debug)]
pub struct MkdirAt {
    #[debug("{}", path.as_ref().map_or("<taken>".into(), |p| format!("{:?}", CStrDebug(p))))]
    path: Option<CString>,
    mode: OpenMode,
}

impl MkdirAt {
    /// Creates a new mkdir operation.
    ///
    /// The `mode` parameter specifies the permissions for the new directory
    /// (subject to the process umask).
    ///
    /// # Panics
    ///
    /// This method panics if the path contains null characters.
    pub fn new(path: impl AsRef<OsStr>, mode: OpenMode) -> Self {
        let path =
            CString::new(path.as_ref().as_bytes()).expect("path must not contain a null char");
        Self {
            path: Some(path),
            mode,
        }
    }
}

impl CheckedOp for MkdirAt {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let path = self.path.as_ref().expect("description called after take");
        write!(f, "create directory {}", CStrDebug(path))
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::MkdirAt
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        // TODO: use io_uring_prep_mkdirat once available in liburing
        let path = self.path.as_ref().expect("prepare called after take");
        sqe.opcode = UringOperation::MkdirAt;
        sqe.fd = libc::AT_FDCWD;
        sqe.addr = path.as_ptr() as u64;
        sqe.len = self.mode.bits();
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
    fn test_prepare_sets_sqe_fields() {
        let mut sqe = Sqe::ZEROED;
        let mode = OpenMode::USER_ALL | OpenMode::GROUP_READ | OpenMode::OTHERS_READ;
        let mut op = MkdirAt::new("new/dir", mode);
        assert_eq!(op.op_code(), UringOperation::MkdirAt);
        assert_eq!(
            FormatDescription(&op).to_string(),
            "create directory new/dir"
        );

        let path_ptr = op.path.as_ref().unwrap().as_ptr() as u64;
        let mut op = Pin::new(&mut op);

        op.as_mut().prepare(&mut sqe);

        assert_eq!(sqe.opcode, UringOperation::MkdirAt);
        assert_eq!(sqe.fd, libc::AT_FDCWD);
        assert_eq!(sqe.addr, path_ptr);
        assert_eq!(sqe.len, mode.bits());

        let mut cqe = Cqe::ZEROED;
        op.complete_ok(&mut cqe);
    }

    #[test_log::test]
    fn test_take_kernel_residual() {
        let mut op = MkdirAt::new("new/dir", OpenMode::default());
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_some(), "should extract path as residual");
        let residual = Pin::new(&mut op).take_kernel_residual();
        assert!(residual.is_none(), "path already taken");
    }
}
