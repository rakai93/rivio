#![cfg(kernel_5_19)]

use std::pin::pin;
use std::task::Waker;
use std::{io::Write, os::unix::net::UnixListener};

use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    memory::provided_buffer::Group,
    op::{
        CheckedMultishotOpWrapper, CheckedOpWrapper, Connect, Op, ProvideBuffers, RecvFlags,
        RecvMultishot, Socket, SocketDomain, SocketType, using_group,
    },
};

#[test_log::test]
fn test_recv_multishot() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobarbaz")
            .expect("failed to write into stream");
    });

    let mut ring = Uring::new()?;
    let group = Group::new(vec![0; 12], 3, 0);
    let mut op = pin!(CheckedOpWrapper::new(ProvideBuffers::new(&group, 0..4)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    op.as_mut().take_result()?;

    let mut open = pin!(CheckedOpWrapper::new(Socket::new(
        SocketDomain::Unix,
        SocketType::STREAM,
        0,
        0
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let fd = open.as_mut().take_result()?;

    let mut connect = pin!(CheckedOpWrapper::new(Connect::new(
        fd,
        UnixSocketAddr::new(&path).unwrap()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    connect.as_mut().take_result()?;

    let mut recv = pin!(CheckedMultishotOpWrapper::new(RecvMultishot::new(
        fd,
        using_group(group),
        RecvFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            recv.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };

    ring.poll_wait()?;
    let buffer = recv
        .as_mut()
        .pop_result()?
        .expect("expected to receive a buffer");
    assert_eq!(buffer.as_ref(), b"foo");
    let buffer = recv
        .as_mut()
        .pop_result()?
        .expect("expected to receive a buffer");
    assert_eq!(buffer.as_ref(), b"bar");
    let buffer = recv
        .as_mut()
        .pop_result()?
        .expect("expected to receive a buffer");
    assert_eq!(buffer.as_ref(), b"baz");

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
