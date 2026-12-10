#![cfg(kernel_6_11)]

use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    op::{Bind, CheckedOpWrapper, Listen, Op, Socket, SocketDomain, SocketType},
};

#[test_log::test]
fn test_listen() -> Result<()> {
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
    Ok(())
}
