#![cfg(kernel_6_11)]

#[cfg(not(kernel_6_13))]
use std::mem::MaybeUninit;
#[cfg(not(kernel_6_13))]
use std::os::fd::AsRawFd;
use std::pin::pin;
use std::task::Waker;
use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream},
    os::unix::net::UnixStream,
};

#[cfg(kernel_6_13)]
use rivio_uring::op::GetSockName;
use rivio_uring::{
    AnySocketAddr, AsSocketAddr, Ipv4SocketAddr, Ipv6SocketAddr, Result, UnixSocketAddr, Uring,
    fd::Fd,
    op::{
        Accept, AcceptFlags, Bind, CheckedOpWrapper, Listen, Op, Socket, SocketDomain, SocketType,
    },
};

#[cfg(kernel_6_13)]
fn get_bound_port<A: AsSocketAddr>(ring: &mut Uring, fd: Fd<'static>) -> u16 {
    let waker = Waker::noop();
    let mut getsockname = pin!(CheckedOpWrapper::new(GetSockName::<A>::new(fd)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            getsockname.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )
        .unwrap()
    };
    ring.poll_wait().unwrap();
    let addr = getsockname.as_mut().take_result().unwrap();
    addr.port().expect("socket type does not support ports")
}

#[cfg(not(kernel_6_13))]
fn get_bound_port<A: AsSocketAddr>(ring: &mut Uring, fd: Fd<'static>) -> u16 {
    let _ = ring;
    let mut addr = MaybeUninit::<A>::uninit();
    let mut len = std::mem::size_of::<A>() as u32;
    // SAFETY: ffi
    let result =
        unsafe { libc::getsockname(fd.as_raw_fd(), addr.as_mut_ptr().cast(), &raw mut len) };
    assert_eq!(
        result,
        0,
        "getsockname failed: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: len was updated by `libc::getsockname`
    unsafe {
        let addr = A::assume_init_mut(&mut addr, len);
        addr.port().expect("socket type does not support ports")
    }
}

#[test_log::test]
fn test_accept_unix() -> Result<()> {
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
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept.as_mut().take_result()?;
    assert_eq!(connected_addr, UnixSocketAddr::ANON);

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[test_log::test]
fn test_accept_ipv4() -> Result<()> {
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

    let mut addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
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
    let port = get_bound_port::<Ipv4SocketAddr>(&mut ring, fd);
    addr.set_port(port);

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

    let mut accept = pin!(CheckedOpWrapper::new(Accept::<Ipv4SocketAddr>::new(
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
        let stream = TcpStream::connect(addr).expect("failed to connect");
        stream.local_addr().expect("failed to get local address")
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept.as_mut().take_result()?;

    let expected_addr = handle.join().map_err(std::panic::resume_unwind).unwrap();
    let SocketAddr::V4(expected_addr) = expected_addr else {
        panic!("address is not IPv4");
    };

    assert_eq!(connected_addr, Ipv4SocketAddr::from(expected_addr));
    Ok(())
}

#[test_log::test]
fn test_accept_ipv6() -> Result<()> {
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

    let mut addr = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 0);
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
    let port = get_bound_port::<Ipv6SocketAddr>(&mut ring, fd);
    addr.set_port(port);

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

    let mut accept = pin!(CheckedOpWrapper::new(Accept::<Ipv6SocketAddr>::new(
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
        let stream = TcpStream::connect(addr).expect("failed to connect");
        stream.local_addr().expect("failed to get local address")
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept.as_mut().take_result()?;

    let expected_addr = handle.join().map_err(std::panic::resume_unwind).unwrap();
    let SocketAddr::V6(expected_addr) = expected_addr else {
        panic!("address is not IPv6");
    };

    assert_eq!(connected_addr, Ipv6SocketAddr::from(expected_addr));
    Ok(())
}

#[test_log::test]
fn test_accept_unix_via_any() -> Result<()> {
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

    let mut accept = pin!(CheckedOpWrapper::new(Accept::<AnySocketAddr>::new(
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
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept.as_mut().take_result()?;
    assert_eq!(connected_addr, AnySocketAddr::from(UnixSocketAddr::ANON));

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[test_log::test]
fn test_accept_ipv4_via_any() -> Result<()> {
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

    let mut addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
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
    let port = get_bound_port::<Ipv4SocketAddr>(&mut ring, fd);
    addr.set_port(port);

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

    let mut accept = pin!(CheckedOpWrapper::new(Accept::<AnySocketAddr>::new(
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
        let stream = TcpStream::connect(addr).expect("failed to connect");
        stream.local_addr().expect("failed to get local address")
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept.as_mut().take_result()?;

    let expected_addr = handle.join().map_err(std::panic::resume_unwind).unwrap();
    let SocketAddr::V4(expected_addr) = expected_addr else {
        panic!("address is not IPv4");
    };

    assert_eq!(
        connected_addr,
        AnySocketAddr::from(Ipv4SocketAddr::from(expected_addr))
    );
    Ok(())
}

#[test_log::test]
fn test_accept_ipv6_via_any() -> Result<()> {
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

    let mut addr = Ipv6SocketAddr::new(Ipv6Addr::LOCALHOST, 0);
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
    let port = get_bound_port::<Ipv6SocketAddr>(&mut ring, fd);
    addr.set_port(port);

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

    let mut accept = pin!(CheckedOpWrapper::new(Accept::<AnySocketAddr>::new(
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
        let stream = TcpStream::connect(addr).expect("failed to connect");
        stream.local_addr().expect("failed to get local address")
    });

    ring.poll_wait()?;
    let (_, connected_addr) = accept.as_mut().take_result()?;

    let expected_addr = handle.join().map_err(std::panic::resume_unwind).unwrap();
    let SocketAddr::V6(expected_addr) = expected_addr else {
        panic!("address is not IPv6");
    };

    assert_eq!(
        connected_addr,
        AnySocketAddr::from(Ipv6SocketAddr::from(expected_addr))
    );
    Ok(())
}
