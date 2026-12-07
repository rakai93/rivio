#![cfg(kernel_5_11)]

use std::pin::pin;
use std::task::Waker;
use std::{fs, os::unix::fs::MetadataExt};

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, LinkAt, LinkFlags, Op},
};

#[test_log::test]
fn test_hard_link() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let original = dir.path().join("original");
    let link = dir.path().join("hardlink");

    fs::File::create(&original)?;

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(LinkAt::new(
        &original,
        &link,
        LinkFlags::default()
    )));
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
    let orig_ino = fs::metadata(&original)?.ino();
    let link_ino = fs::metadata(&link)?.ino();
    assert_eq!(orig_ino, link_ino);
    Ok(())
}
