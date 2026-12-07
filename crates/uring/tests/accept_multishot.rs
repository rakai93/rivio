#![cfg(kernel_6_11)]

use std::os::unix::net::UnixStream;
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    op::{
        AcceptFlags, AcceptMultishot, Bind, CheckedMultishotOpWrapper, CheckedOpWrapper, Listen,
        Op, Socket, SocketDomain, SocketType,
    },
};

#[test_log::test]
fn test_accept_multishot_unix() -> Result<()> {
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

    let mut accept = pin!(CheckedMultishotOpWrapper::new(AcceptMultishot::<
        UnixSocketAddr,
    >::new(
        fd, AcceptFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            accept.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };

    let path_clone = path.clone();
    let handle = std::thread::spawn(move || {
        let _ = UnixStream::connect(path_clone).expect("failed to connect");
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept
        .as_mut()
        .pop_result()?
        .expect("expected a connection");
    assert_eq!(connected_addr, UnixSocketAddr::ANON);

    handle.join().map_err(std::panic::resume_unwind).unwrap();

    ring.poll()?;
    assert!(accept.as_mut().pop_result()?.is_none());

    let handle = std::thread::spawn(move || {
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept
        .as_mut()
        .pop_result()?
        .expect("expected a connection");
    assert_eq!(connected_addr, UnixSocketAddr::ANON);

    handle.join().map_err(std::panic::resume_unwind).unwrap();

    Ok(())
}
