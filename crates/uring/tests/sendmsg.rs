#![cfg(kernel_5_19)]

use std::net::{Ipv4Addr, UdpSocket};
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Ipv4SocketAddr, Result, Uring,
    op::{
        CheckedOpWrapper, Close, Op, SendMsg, SendMsgFlags, SendMsgKind, Socket, SocketDomain,
        SocketType, using_buf_iovec,
    },
};

#[test_log::test]
fn test_sendmsg_udp_to_localhost() -> Result<()> {
    let waker = Waker::noop();
    let receiver = UdpSocket::bind("127.0.0.1:0").expect("failed to bind UDP receiver");
    let receiver_port = receiver.local_addr().unwrap().port();
    receiver
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();

    let mut ring = Uring::new()?;

    let mut open = pin!(CheckedOpWrapper::new(Socket::new(
        SocketDomain::Inet,
        SocketType::DGRAM,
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

    let dest = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, receiver_port);
    let mut send = pin!(CheckedOpWrapper::new(SendMsg::new(
        fd,
        using_buf_iovec(&b"hello via sendmsg"[..]).to_address(dest),
        SendMsgFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            send.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let (remaining, sent) = send.as_mut().take_result()?;
    assert!(remaining.is_empty());
    assert_eq!(sent, 17);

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

    let mut buf = [0u8; 64];
    let n = receiver
        .recv(&mut buf)
        .expect("failed to recv on UDP socket");
    assert_eq!(&buf[..n], b"hello via sendmsg");
    Ok(())
}

#[test_log::test]
fn test_sendmsg_connected_unix() -> Result<()> {
    use std::{io::Read, os::unix::net::UnixListener};

    use rivio_uring::{UnixSocketAddr, op::Connect};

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

    let mut send = pin!(CheckedOpWrapper::new(SendMsg::new(
        fd,
        using_buf_iovec(&b"sendmsg on stream"[..]),
        SendMsgFlags::NO_SIGNAL,
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            send.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let (remaining, sent) = send.as_mut().take_result()?;
    assert!(remaining.is_empty());
    assert_eq!(sent, 17);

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
    assert_eq!(bytes, b"sendmsg on stream");
    Ok(())
}
