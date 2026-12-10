#![cfg(kernel_6_11)]

use std::net::{Ipv4Addr, Ipv6Addr};
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Ipv4SocketAddr, Ipv6SocketAddr, Result, UnixSocketAddr, Uring,
    op::{Bind, CheckedOpWrapper, Op, Socket, SocketDomain, SocketType},
};

#[test_log::test]
fn test_bind_unix() -> Result<()> {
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

    let addr = UnixSocketAddr::new(&path).unwrap();
    assert!(format!("{addr:?}").contains(&format!("addr: \"{}\"", path.display())));

    let mut bind = pin!(CheckedOpWrapper::new(Bind::new(fd, addr)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            bind.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    bind.as_mut().take_result()?;
    Ok(())
}

#[test_log::test]
fn test_bind_ipv4() -> Result<()> {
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

    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 12347);
    assert!(format!("{addr:?}").contains("addr: \"127.0.0.1:12347\""));

    let mut bind = pin!(CheckedOpWrapper::new(Bind::new(fd, addr)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            bind.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    bind.as_mut().take_result()?;
    Ok(())
}

#[test_log::test]
fn test_bind_ipv6() -> Result<()> {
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

    let addr = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 12349);
    assert!(format!("{addr:?}").contains("addr: \"::1:12349\""));

    let mut bind = pin!(CheckedOpWrapper::new(Bind::new(fd, addr)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            bind.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    bind.as_mut().take_result()?;
    Ok(())
}
