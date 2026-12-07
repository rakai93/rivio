use std::pin::pin;
use std::task::Waker;

use tempfile::{NamedTempFile, TempDir};

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Op, Open, OpenFlags, OpenMode},
};

#[test_log::test]
fn test_open_read_only() -> Result<()> {
    let waker = Waker::noop();
    let file = NamedTempFile::new()?;

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Open::new(
        file.path(),
        OpenFlags::READ_ONLY,
        OpenMode::DEFAULT,
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    open.as_mut().take_result()?;
    Ok(())
}

#[test_log::test]
fn test_open_write_only() -> Result<()> {
    let waker = Waker::noop();
    let file = NamedTempFile::new()?;

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Open::new(
        file.path(),
        OpenFlags::WRITE_ONLY,
        OpenMode::DEFAULT,
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    open.as_mut().take_result()?;
    Ok(())
}

#[test_log::test]
fn test_open_create() -> Result<()> {
    let waker = Waker::noop();
    let dir = TempDir::new()?;
    let path = dir.path().join("file");

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Open::new(
        &path,
        OpenFlags::CREATE,
        OpenMode::DEFAULT
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    open.as_mut().take_result()?;

    assert!(path.exists());
    Ok(())
}

#[test_log::test]
fn test_open_non_existing() -> Result<()> {
    let waker = Waker::noop();
    let file = TempDir::new()?;
    let path = file.path().join("file");

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Open::new(
        &path,
        OpenFlags::READ_ONLY,
        OpenMode::DEFAULT
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let err = open.as_mut().take_result().expect_err("expected an error");
    assert_eq!(
        err.error().current_context().kind(),
        std::io::ErrorKind::NotFound
    );
    Ok(())
}
