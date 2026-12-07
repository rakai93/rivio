#![cfg(kernel_5_19)]

use std::pin::pin;
use std::task::Waker;

#[cfg(kernel_6_11)]
use std::os::unix::net::UnixStream;
use std::{io::Read, os::unix::net::UnixListener};

#[cfg(kernel_6_11)]
use rivio_uring::op::{Accept, AcceptFlags, Bind, Listen};
use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    op::{
        CheckedOpWrapper, Close, Connect, Op, Send, SendFlags, Socket, SocketDomain, SocketType,
        using_buf,
    },
};

#[test_log::test]
fn test_send_to_connected() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to read from stream");
        bytes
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

    let mut send = pin!(CheckedOpWrapper::new(Send::new(
        fd,
        using_buf(&b"foobar"[..]),
        SendFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            send.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let (buffer, sent) = send.as_mut().take_result()?;
    assert!(buffer.is_empty());
    assert_eq!(sent, 6);

    let mut close = pin!(CheckedOpWrapper::new(Close::new(fd)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            close.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    close.as_mut().take_result()?;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foobar");
    Ok(())
}

#[cfg(kernel_6_11)]
#[test_log::test]
fn test_send_to_accepted() -> Result<()> {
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
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to read from stream");
        bytes
    });

    ring.poll_wait()?;
    let (new_fd, _) = accept.as_mut().take_result()?;

    let mut send = pin!(CheckedOpWrapper::new(Send::new(
        new_fd,
        using_buf(&b"foobar"[..]),
        SendFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            send.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let (buffer, sent) = send.as_mut().take_result()?;
    assert!(buffer.is_empty());
    assert_eq!(sent, 6);

    let mut close = pin!(CheckedOpWrapper::new(Close::new(new_fd)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            close.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    close.as_mut().take_result()?;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foobar");
    Ok(())
}
