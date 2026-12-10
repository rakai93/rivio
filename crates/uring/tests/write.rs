use std::pin::pin;
use std::task::Waker;
use std::{
    fs::OpenOptions,
    io::{Read, Seek, SeekFrom, Write as _},
    mem::MaybeUninit,
};

use bytes::{Buf, BufMut};
use tempfile::{NamedTempFile, tempfile};

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    memory::{IntoStableRawSlice, cursor::Cursor},
    op::{CheckedOpWrapper, Op, Write, using_buf, using_buf_registered},
};

#[test_log::test]
fn test_write() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        0,
        using_buf(&b"foobar"[..])
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let (buffer, written) = write.as_mut().take_result()?;
    assert!(buffer.is_empty());
    assert_eq!(written, 6);

    let mut string = String::new();
    file.read_to_string(&mut string)?;
    assert_eq!(string, "foobar");
    Ok(())
}

#[test_log::test]
fn test_write_partial() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"foobar")?;
    file.seek(SeekFrom::Start(0))?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        2,
        using_buf(&b"abo"[..])
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let (buffer, written) = write.as_mut().take_result()?;
    assert!(buffer.is_empty());
    assert_eq!(written, 3);

    let mut string = String::new();
    file.read_to_string(&mut string)?;
    assert_eq!(string, "foabor");
    Ok(())
}

#[test_log::test]
fn test_write_read_only_fd() -> Result<()> {
    let waker = Waker::noop();
    let file = NamedTempFile::new()?;
    let file = OpenOptions::new()
        .read(true)
        .write(false)
        .open(file.path())?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        0,
        using_buf(&b"foobar"[..])
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let err = write.as_mut().take_result().expect_err("expected an error");
    assert_eq!(err.error().current_context().raw_os_error(), Some(9));
    Ok(())
}

#[test_log::test]
fn test_write_fixed() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile::tempfile()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let buffer = vec![MaybeUninit::uninit(); 128].into_stable_raw_slice();
    let buffer = ring.register_buffer(buffer)?;
    let mut cursor = Cursor::new(buffer);

    let previous_capacity = cursor.remaining_mut();

    assert!(!cursor.has_remaining());
    cursor.put(&b"foobar"[..]);
    assert!(cursor.has_remaining());
    assert_eq!(cursor.remaining_mut(), previous_capacity - 6);

    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        0,
        using_buf_registered(cursor)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let (cursor, written) = write.as_mut().take_result()?;
    assert!(!cursor.has_remaining());
    assert_eq!(written, 6);

    let mut content = String::new();
    file.read_to_string(&mut content)?;
    assert_eq!(content, "foobar");

    Ok(())
}
