use std::io::Write;
use std::pin::pin;
use std::task::Waker;

use tempfile::tempfile;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    memory::provided_buffer::Group,
    op::{CheckedOpWrapper, Op, ProvideBuffers, Read, using_group},
};

#[test_log::test]
fn test_out_of_buffers() -> Result<()> {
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

    let mut read = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_group(&group))));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    read.as_mut().take_result()?;

    let mut read = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_group(&group))));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let error = read.as_mut().take_result().expect_err("expected an error");
    let error = error
        .error()
        .downcast_ref::<std::io::Error>()
        .expect("expected an I/O error");
    assert!(error.to_string().contains("No buffer space available"));

    Ok(())
}

#[test_log::test]
fn test_reuse_buffer() -> Result<()> {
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

    let mut read = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_group(&group))));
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
    drop(buffer);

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

    let mut read = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_group(&group))));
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
