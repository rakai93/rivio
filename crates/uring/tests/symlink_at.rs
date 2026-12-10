#![cfg(kernel_5_11)]

use std::fs;
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Op, SymlinkAt},
};

#[test_log::test]
fn test_symlink() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let target = dir.path().join("target_file");
    let link = dir.path().join("symlink");

    fs::File::create(&target)?;

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(SymlinkAt::new(&target, &link)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    op.as_mut().take_result()?;

    assert!(link.exists());
    assert!(fs::symlink_metadata(&link)?.is_symlink());
    assert_eq!(fs::read_link(&link)?, target);
    Ok(())
}
