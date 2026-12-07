#![cfg(kernel_5_11)]

use std::pin::pin;
use std::task::Waker;
use std::{fs, io::Write};

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Op, RenameAt, RenameFlags},
};

#[test_log::test]
fn test_rename() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let old_path = dir.path().join("old_file");
    let new_path = dir.path().join("new_file");

    fs::File::create(&old_path)?.write_all(b"content")?;

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(RenameAt::new(
        &old_path,
        &new_path,
        RenameFlags::default()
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

    assert!(!old_path.exists());
    assert!(new_path.exists());
    assert_eq!(fs::read(&new_path)?, b"content");
    Ok(())
}

#[test_log::test]
fn test_rename_noreplace_fails_on_existing() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let old_path = dir.path().join("src");
    let new_path = dir.path().join("dst");

    fs::File::create(&old_path)?;
    fs::File::create(&new_path)?;

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(RenameAt::new(
        &old_path,
        &new_path,
        RenameFlags::NOREPLACE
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
