use std::pin::pin;
use std::task::Waker;
use std::{
    io::{Read as _, Write as _},
    mem::MaybeUninit,
};

use bytes::Buf;

use rivio_uring::{
    Result, Uring, UringBuilder,
    fd::Fd,
    memory::{IntoStableRawSlice, cursor::Cursor, provided_buffer::Group},
    op::{
        CheckedOpWrapper, Op, ProvideBuffers, Read, Write, using_buf_mut_registered,
        using_buf_registered, using_group,
    },
};

#[test_log::test]
fn test_read_fixed_write_fixed() -> Result<()> {
    let waker = Waker::noop();
    let mut file1 = tempfile::tempfile()?;
    file1.write_all(b"foobar")?;
    file1.flush()?;
    let fd1 = Fd::from_into_raw_fd(file1);

    let mut file2 = tempfile::tempfile()?;
    let fd2 = Fd::from_into_raw_fd(file2.try_clone().unwrap());

    let mut ring = UringBuilder::<Uring>::default().entries(1).build()?;

    let buffer = vec![MaybeUninit::uninit(); 128].into_stable_raw_slice();
    let buffer = ring.register_buffer(buffer)?;
    let cursor = Cursor::new(buffer);

    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd1,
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
    let cursor = read.as_mut().take_result()?;

    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd2,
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
    file2.read_to_string(&mut content)?;
    assert_eq!(content, "foobar");

    Ok(())
}

#[test_log::test]
fn test_read_provided_write_fixed() -> Result<()> {
    let waker = Waker::noop();
    let mut file1 = tempfile::tempfile()?;
    file1.write_all(b"foobar")?;
    file1.flush()?;
    let fd1 = Fd::from_into_raw_fd(file1);

    let mut file2 = tempfile::tempfile()?;
    let fd2 = Fd::from_into_raw_fd(file2.try_clone().unwrap());

    let mut ring = Uring::new()?;

    let buffer = vec![MaybeUninit::uninit(); 128].into_stable_raw_slice();
    let buffer = ring.register_buffer(buffer)?;

    let group = Group::new(buffer, 16, 0);
    let mut op = pin!(CheckedOpWrapper::new(ProvideBuffers::new(&group, 0..8)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    op.as_mut().take_result()?;

    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd1,
        0,
        using_group(&group)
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

    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd2,
        0,
        using_buf_registered(buffer)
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
    assert!(!buffer.has_remaining());
    assert_eq!(written, 6);

    let mut content = String::new();
    file2.read_to_string(&mut content)?;
    assert_eq!(content, "foobar");

    Ok(())
}
