#![cfg(kernel_5_11)]

use std::pin::pin;
use std::task::Waker;
use std::{fs, io::Write};

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Op, UnlinkAt, UnlinkFlags},
};

#[test_log::test]
fn test_unlink_file() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("file_to_delete");

    fs::File::create(&path)?.write_all(b"data")?;
    assert!(path.exists());

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(UnlinkAt::new(
        &path,
        UnlinkFlags::default()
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

    assert!(!path.exists());
    Ok(())
}

#[test_log::test]
fn test_remove_directory() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("dir_to_remove");

    fs::create_dir(&path)?;
    assert!(path.exists());

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(UnlinkAt::new(
        &path,
        UnlinkFlags::REMOVEDIR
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

    assert!(!path.exists());
    Ok(())
}
