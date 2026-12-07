#![cfg(kernel_6_1)]

use std::io::Write;
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    memory::provided_buffer::Group,
    op::{
        CheckedMultishotOpWrapper, CheckedOpWrapper, Op, ProvideBuffers, ReadMultishot, using_group,
    },
};

#[test_log::test]
fn test_read_multishot() -> Result<()> {
    let waker = Waker::noop();
    let (reader, mut writer) = os_pipe::pipe()?;
    let reader_fd = Fd::from_into_raw_fd(reader.try_clone().unwrap());
    writer.write_all(b"foo")?;

    let mut ring = Uring::new()?;
    let group = Group::new(vec![0; 16], 8, 0);
    let mut op = pin!(CheckedOpWrapper::new(ProvideBuffers::new(&group, 0..2)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    op.as_mut().take_result()?;

    let mut read = pin!(CheckedMultishotOpWrapper::new(ReadMultishot::new(
        reader_fd,
        0,
        using_group(group)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };

    ring.poll_wait()?;
    let buffer = read
        .as_mut()
        .pop_result()?
        .expect("expected to receive a buffer");
    assert_eq!(buffer.as_ref(), b"foo");

    writer.write_all(b"bar")?;
    ring.poll_wait()?;
    let buffer = read
        .as_mut()
        .pop_result()?
        .expect("expected to receive a buffer");
    assert_eq!(buffer.as_ref(), b"bar");

    Ok(())
}
