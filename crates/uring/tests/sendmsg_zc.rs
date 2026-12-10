//! Integration test for zero-copy sendmsg (`IORING_OP_SENDMSG_ZC`).
//!
//! Requires kernel 6.0+ with io_uring support.

#![cfg(kernel_6_0)]

use std::io::Read;
use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Ipv4SocketAddr, Result, Uring,
    op::{
        CheckedOpWrapper, Close, Connect, Op, SendMsgFlags, SendMsgKind, SendMsgZc, Socket,
        SocketDomain, SocketType, using_buf_iovec,
    },
};

#[test_log::test]
fn test_sendmsg_zc_udp_to_localhost() -> Result<()> {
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
    let mut send = pin!(CheckedOpWrapper::new(SendMsgZc::new(
        fd,
        using_buf_iovec(&b"hello via sendmsg_zc"[..]).to_address(dest),
        SendMsgFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            send.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    // Both CQEs (result + notification) are delivered in a single poll cycle.
    ring.poll_wait()?;
    let (remaining, sent) = send.as_mut().take_result()?;
    assert!(remaining.is_empty());
    assert_eq!(sent, 20);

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
    assert_eq!(&buf[..n], b"hello via sendmsg_zc");
    Ok(())
}

#[test_log::test]
fn test_sendmsg_zc_connected_tcp() -> Result<()> {
    let waker = Waker::noop();
    let listener = TcpListener::bind("127.0.0.1:0").expect("failed to bind TCP listener");
    let port = listener.local_addr().unwrap().port();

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
        SocketDomain::Inet,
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

    let dest = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, port);
    let mut connect = pin!(CheckedOpWrapper::new(Connect::new(fd, dest)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    connect.as_mut().take_result()?;

    let mut send = pin!(CheckedOpWrapper::new(SendMsgZc::new(
        fd,
        using_buf_iovec(&b"sendmsg_zc on stream"[..]),
        SendMsgFlags::NO_SIGNAL,
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            send.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    // Both CQEs (result + notification) are delivered in a single poll cycle.
    ring.poll_wait()?;
    let (remaining, sent) = send.as_mut().take_result()?;
    assert!(remaining.is_empty());
    assert_eq!(sent, 20);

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
    assert_eq!(bytes, b"sendmsg_zc on stream");
    Ok(())
}
