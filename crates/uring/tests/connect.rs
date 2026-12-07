#![cfg(kernel_5_19)]

use std::pin::pin;
use std::task::Waker;
use std::{
    net::{Ipv4Addr, Ipv6Addr, TcpListener},
    os::unix::net::UnixListener,
};

use rivio_uring::{
    Ipv4SocketAddr, Ipv6SocketAddr, Result, UnixSocketAddr, Uring,
    op::{CheckedOpWrapper, Connect, Op, Socket, SocketDomain, SocketType},
};

#[test_log::test]
fn test_connect_unix_not_found() -> Result<()> {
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

    let mut connect = pin!(CheckedOpWrapper::new(Connect::new(
        fd,
        UnixSocketAddr::new(path).unwrap()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let err = connect
        .as_mut()
        .take_result()
        .expect_err("expected an error");
    assert_eq!(
        err.error().current_context().kind(),
        std::io::ErrorKind::NotFound
    );

    Ok(())
}

#[test_log::test]
fn test_connect_unix_not_a_socket() -> Result<()> {
    let waker = Waker::noop();
    let file = tempfile::NamedTempFile::new()?;
    let path = file.path();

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
        UnixSocketAddr::new(path).unwrap()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let err = connect
        .as_mut()
        .take_result()
        .expect_err("expected an error");
    assert_eq!(
        err.error().current_context().kind(),
        std::io::ErrorKind::ConnectionRefused
    );

    Ok(())
}

#[test_log::test]
fn test_connect_unix() -> Result<()> {
    let waker = Waker::noop();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("socket");
    let _listener = UnixListener::bind(&path)?;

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

    let addr = UnixSocketAddr::new(&path).unwrap();
    assert!(format!("{addr:?}").contains(&format!("addr: \"{}\"", path.display())));

    let mut connect = pin!(CheckedOpWrapper::new(Connect::new(fd, addr)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    connect.as_mut().take_result()?;

    Ok(())
}

#[test_log::test]
fn test_connect_ipv4_connection_refused() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Socket::new(
        SocketDomain::Inet,
        SocketType::STREAM,
        libc::IPPROTO_TCP,
        0,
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
        Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 12345),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let err = connect
        .as_mut()
        .take_result()
        .expect_err("expected an error");
    assert_eq!(
        err.error().current_context().kind(),
        std::io::ErrorKind::ConnectionRefused
    );

    Ok(())
}

#[test_log::test]
fn test_connect_ipv4() -> Result<()> {
    let waker = Waker::noop();
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Socket::new(
        SocketDomain::Inet,
        SocketType::STREAM,
        libc::IPPROTO_TCP,
        0,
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

    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, port);
    assert!(format!("{addr:?}").contains(&format!("addr: \"127.0.0.1:{port}\"")));

    let mut connect = pin!(CheckedOpWrapper::new(Connect::new(fd, addr)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    connect.as_mut().take_result()?;

    Ok(())
}

#[test_log::test]
fn test_connect_ipv6_connection_refused() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Socket::new(
        SocketDomain::Inet6,
        SocketType::STREAM,
        libc::IPPROTO_TCP,
        0,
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
        Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 12345),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let err = connect
        .as_mut()
        .take_result()
        .expect_err("expected an error");
    assert_eq!(
        err.error().current_context().kind(),
        std::io::ErrorKind::ConnectionRefused
    );

    Ok(())
}

#[test_log::test]
fn test_connect_ipv6() -> Result<()> {
    let waker = Waker::noop();
    let listener = TcpListener::bind("[::1]:0")?;
    let port = listener.local_addr()?.port();

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Socket::new(
        SocketDomain::Inet6,
        SocketType::STREAM,
        libc::IPPROTO_TCP,
        0,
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

    let addr = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, port);
    assert!(format!("{addr:?}").contains(&format!("addr: \"::1:{port}\"")));

    let mut connect = pin!(CheckedOpWrapper::new(Connect::new(fd, addr)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            connect.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    connect.as_mut().take_result()?;

    Ok(())
}
