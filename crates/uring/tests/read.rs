use std::pin::pin;
use std::task::Waker;
use std::{fs::OpenOptions, io::Write, mem::MaybeUninit};

use bytes::Buf;
use tempfile::{NamedTempFile, tempfile};

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    memory::{IntoStableRawSlice, cursor::Cursor, provided_buffer::Group},
    op::{
        CheckedOpWrapper, Op, ProvideBuffers, Read, using_buf_mut, using_buf_mut_registered,
        using_group,
    },
};

#[test_log::test]
fn test_read() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"foobar")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        0,
        using_buf_mut(Cursor::new(vec![0u8; 16].into_stable_raw_slice())),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let buffer = read.as_mut().take_result()?;
    assert_eq!(buffer.as_ref(), b"foobar");
    Ok(())
}

#[test_log::test]
fn test_read_partial() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"foobar")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        2,
        using_buf_mut(Cursor::new(vec![0u8; 3].into_stable_raw_slice())),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let buffer = read.as_mut().take_result()?;
    assert_eq!(buffer.as_ref(), b"oba");
    Ok(())
}

#[test_log::test]
fn test_read_offset_past_eof() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"foobar")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        12,
        using_buf_mut(Cursor::new(vec![0u8; 16].into_stable_raw_slice())),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let buffer = read.as_mut().take_result()?;
    assert!(!buffer.has_remaining());
    Ok(())
}

#[test_log::test]
fn test_read_write_only_fd() -> Result<()> {
    let waker = Waker::noop();
    let mut file = NamedTempFile::new()?;
    file.write_all(b"foobar")?;
    file.flush()?;
    let file = OpenOptions::new()
        .read(false)
        .write(true)
        .open(file.path())?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        0,
        using_buf_mut(Cursor::new(vec![0u8; 16].into_stable_raw_slice())),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let _err = read.as_mut().take_result().expect_err("expected an error");
    // TODO: Once stable
    // assert_eq!(err.current_context().kind(), std::io::ErrorKind::Uncategorized);
    Ok(())
}

#[test_log::test]
fn test_read_fixed() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile::tempfile()?;
    file.write_all(b"foobar")?;
    file.flush()?;
    let fd = Fd::from_into_raw_fd(file);

    let mut ring = Uring::new()?;
    let buffer = vec![MaybeUninit::uninit(); 128].into_stable_raw_slice();
    let buffer = ring.register_buffer(buffer)?;
    let cursor = Cursor::new(buffer);

    assert!(!cursor.has_remaining());
    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        0,
        using_buf_mut_registered(cursor)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let mut cursor = read.as_mut().take_result()?;
    assert!(cursor.has_remaining());
    assert_eq!(cursor.chunk(), b"foobar");
    cursor.advance(6);

    assert!(!cursor.has_remaining());

    Ok(())
}

#[test_log::test]
fn test_read_provided_buffer() -> Result<()> {
    let waker = Waker::noop();
    let group = Group::new(vec![0; 16], 16, 0);

    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(ProvideBuffers::new(&group, 0..1)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    op.as_mut().take_result()?;

    let mut file = tempfile()?;
    file.write_all(b"foobar")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut read = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_group(group))));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let buffer = read.as_mut().take_result()?;
    assert_eq!(buffer.as_ref(), b"foobar");

    Ok(())
}
