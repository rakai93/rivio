//! Pipe creation for use with [`zerocopy`](crate::zerocopy) operations.

use std::os::fd::RawFd;

use error_stack::ResultExt;

use crate::Result;
use crate::fs::file::File;

/// Creates a new pipe via `pipe2(2)` with `O_CLOEXEC`.
///
/// Returns `(read_end, write_end)` as [`File`] objects suitable for use with
/// [`splice`](crate::zerocopy::splice) and [`sendfile`](crate::zerocopy::sendfile).
///
/// # Errors
///
/// Returns an error if the `pipe2` syscall fails (e.g. file descriptor
/// limit reached).
///
/// # Panics
///
/// Panics if called outside of an executor.
pub fn pipe() -> Result<(File, File)> {
    let mut fds = [0 as RawFd; 2];
    // SAFETY: `fds` is a valid 2-element array. `pipe2` writes two valid
    // file descriptors into it on success.
    let ret = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    crate::blocking_syscall(ret).attach("failed to create pipe")?;

    // SAFETY: `pipe2` succeeded (blocking_syscall returned Ok), so fds[0]
    // is a valid open read-end fd.
    let read = unsafe { File::from_raw_fd(fds[0]) };
    // SAFETY: Same as above for fds[1] (write-end).
    let write = unsafe { File::from_raw_fd(fds[1]) };

    Ok((read, write))
}
