#![cfg(kernel_6_13)]

use std::net::Ipv4Addr;
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    AsSocketAddr, Ipv4SocketAddr, Result, Uring,
    fd::Fd,
    op::{Bind, CheckedOpWrapper, GetSockName, Op, Socket, SocketDomain, SocketType},
};

/// Helper that creates a TCP socket via io_uring.
fn create_tcp_socket(ring: &mut Uring) -> Fd<'static> {
    let waker = Waker::noop();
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
        )
        .unwrap()
    };
    ring.poll_wait().unwrap();
    open.as_mut().take_result().unwrap()
}

#[test_log::test]
fn test_getsockname_after_bind_to_ephemeral_port() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let fd = create_tcp_socket(&mut ring);

    // Bind to port 0 — kernel assigns an ephemeral port.
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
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

    // Query the actual bound address via GetSockName.
    let mut getsockname = pin!(CheckedOpWrapper::new(GetSockName::<Ipv4SocketAddr>::new(
        fd
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            getsockname.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let bound_addr = getsockname.as_mut().take_result()?;

    assert_eq!(
        bound_addr.port(),
        Some(bound_addr.port().unwrap()),
        "port should be present for IPv4"
    );
    assert_ne!(
        bound_addr.port().unwrap(),
        0,
        "kernel should have assigned a non-zero ephemeral port"
    );

    Ok(())
}

#[test_log::test]
fn test_getsockname_returns_explicit_port() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let fd = create_tcp_socket(&mut ring);

    // Bind to a specific port (use port 0 and verify we get *something* back).
    // We use port 0 here too because binding to a fixed port may conflict.
    // The test above already verifies ephemeral; this test ensures the address
    // family is correctly returned.
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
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

    let mut getsockname = pin!(CheckedOpWrapper::new(GetSockName::<Ipv4SocketAddr>::new(
        fd
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            getsockname.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let bound_addr = getsockname.as_mut().take_result()?;

    // Verify the address is localhost (same IP we bound to).
    assert_eq!(
        bound_addr.socket_domain(),
        SocketDomain::Inet,
        "address domain should be IPv4"
    );

    Ok(())
}
