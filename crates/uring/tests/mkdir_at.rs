#![cfg(kernel_5_11)]

use std::fs;
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, MkdirAt, Op, OpenMode},
};

#[test_log::test]
fn test_mkdir() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("new_directory");

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(MkdirAt::new(
        &path,
        OpenMode::USER_ALL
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

    assert!(path.exists());
    assert!(fs::metadata(&path)?.is_dir());
    Ok(())
}

#[test_log::test]
fn test_mkdir_already_exists_fails() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("existing_dir");
    fs::create_dir(&path)?;

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(MkdirAt::new(
        &path,
        OpenMode::USER_ALL
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    assert!(op.as_mut().take_result().is_err());
    Ok(())
}
