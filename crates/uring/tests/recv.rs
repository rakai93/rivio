#![cfg(kernel_5_19)]

use std::pin::pin;
use std::task::Waker;

#[cfg(kernel_6_11)]
use std::os::unix::net::UnixStream;
use std::{io::Write, os::unix::net::UnixListener};

#[cfg(kernel_6_11)]
use rivio_uring::op::{Accept, AcceptFlags, Bind, Listen};
use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    memory::{IntoStableRawSlice, cursor::Cursor, provided_buffer::Group},
    op::{
        CheckedOpWrapper, Connect, Op, ProvideBuffers, Recv, RecvFlags, Socket, SocketDomain,
        SocketType, using_buf_mut, using_group,
    },
};

#[test_log::test]
fn test_recv_from_connected() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobar")
            .expect("failed to write into stream");
    });

    let mut ring = Uring::new()?;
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

    let mut recv = pin!(CheckedOpWrapper::new(Recv::new(
        fd,
        using_buf_mut(Cursor::new(vec![0u8; 6].into_stable_raw_slice())),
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
    let buffer = recv.as_mut().take_result()?;
    assert_eq!(buffer.as_ref(), b"foobar");

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[cfg(kernel_6_11)]
#[test_log::test]
fn test_recv_from_accepted() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("socket");

    let mut ring = Uring::new()?;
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

    let mut bind = pin!(CheckedOpWrapper::new(Bind::new(
        fd,
        UnixSocketAddr::new(&path).unwrap()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            bind.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    bind.as_mut().take_result()?;

    let mut listen = pin!(CheckedOpWrapper::new(Listen::new(fd, 1)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            listen.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    listen.as_mut().take_result()?;

    let mut accept = pin!(CheckedOpWrapper::new(Accept::<UnixSocketAddr>::new(
        fd,
        AcceptFlags::default()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            accept.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };

    let handle = std::thread::spawn(move || {
        let mut stream = UnixStream::connect(path).expect("failed to connect");
        stream
            .write_all(b"foobar")
            .expect("failed to write into stream");
    });

    ring.poll_wait()?;
    let (new_fd, _) = accept.as_mut().take_result()?;

    let mut recv = pin!(CheckedOpWrapper::new(Recv::new(
        new_fd,
        using_buf_mut(Cursor::new(vec![0u8; 6].into_stable_raw_slice())),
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
    let buffer = recv.as_mut().take_result()?;
    assert_eq!(buffer.as_ref(), b"foobar");

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[test_log::test]
fn test_recv_into_provided_buffer() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobar")
            .expect("failed to write into stream");
    });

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

    let mut recv = pin!(CheckedOpWrapper::new(Recv::new(
        fd,
        using_group(group),
        RecvFlags::default()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            recv.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let buffer = recv.as_mut().take_result()?;
    assert_eq!(buffer.as_ref(), b"foobar");

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
