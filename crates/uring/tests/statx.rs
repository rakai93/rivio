use std::pin::pin;
use std::task::Waker;
use std::{
    io::Write,
    path::Path,
    time::{Duration, SystemTime},
};

use tempfile::{tempdir, tempfile};

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    op::{CheckedOpWrapper, FileType, Op, Open, OpenFlags, OpenMode, Statx, StatxFlags, StatxMask},
};

#[test_log::test]
fn test_statx_file_fd() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"foobar")?;
    file.flush()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut statx = pin!(CheckedOpWrapper::new(Statx::new(
        fd,
        None::<&Path>,
        StatxFlags::EMPTY_PATH,
        StatxMask::all(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            statx.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let result = statx.as_mut().take_result()?;
    // `result` may contain more bits than expected, but it must contain at least all *known* bits
    assert!(result.mask().contains(StatxMask::all()));
    assert_ne!(result.block_size(), 0);
    assert_eq!(result.file_attributes(), 0);
    assert_ne!(result.file_attributes_mask(), 0);
    assert_eq!(result.nlinks(), 0);
    assert_ne!(result.user_id(), 0);
    assert_ne!(result.group_id(), 0);
    assert_eq!(result.file_type(), FileType::FILE);
    assert!(result.mode().contains(OpenMode::default()));
    assert_ne!(result.inode(), 0);
    assert_eq!(result.size(), 6);
    assert_ne!(result.blocks(), 0);

    let past = SystemTime::now() - Duration::from_secs(1);
    assert!(
        result.atime() >= past,
        "failed: {:?} >= {past:?}",
        result.atime()
    );
    assert!(
        result.btime() >= past,
        "failed: {:?} >= {past:?}",
        result.btime()
    );
    assert!(
        result.ctime() >= past,
        "failed: {:?} >= {past:?}",
        result.ctime()
    );
    assert!(
        result.mtime() >= past,
        "failed: {:?} >= {past:?}",
        result.mtime()
    );

    // Nothing to assert, just coverage
    result.device_major();
    result.device_minor();
    result.mount_id();
    Ok(())
}

#[test_log::test]
fn test_statx_dir_fd_and_path() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempdir()?;

    let mut ring = Uring::new()?;
    let mut open_dir = pin!(CheckedOpWrapper::new(Open::new(
        dir.path(),
        OpenFlags::DIRECTORY,
        OpenMode::DEFAULT,
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open_dir.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let dir_fd = open_dir.as_mut().take_result()?;

    let path = "file";
    let mut file = std::fs::File::create(dir.path().join(path))?;
    file.write_all(b"foobar")?;
    file.flush()?;

    let mut statx = pin!(CheckedOpWrapper::new(Statx::new(
        dir_fd,
        Some(path),
        StatxFlags::empty(),
        StatxMask::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            statx.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let result = statx.as_mut().take_result()?;
    assert_eq!(result.size(), 6);
    Ok(())
}
