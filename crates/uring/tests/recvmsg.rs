#![cfg(kernel_5_19)]

use std::pin::pin;
use std::task::Waker;
use std::{io::Write, os::unix::net::UnixListener};

use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    op::{
        CheckedOpWrapper, Connect, Op, RecvMsg, RecvMsgFlags, RecvMsgKind, Socket, SocketDomain,
        SocketType, using_buf_mut_iovec,
    },
    prelude::Cursor,
};

#[test_log::test]
fn test_recv_only_data() -> Result<()> {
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

    let mut recv = pin!(CheckedOpWrapper::new(RecvMsg::new(
        fd,
        using_buf_mut_iovec(Cursor::new(vec![0u8; 6])).record_address::<UnixSocketAddr>(),
        RecvMsgFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            recv.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let result = recv.as_mut().take_result()?;
    assert_eq!(*result.addr(), UnixSocketAddr::new(&path).unwrap());
    let cmsgs = result.cmsgs().unwrap().collect::<Vec<_>>();
    assert!(cmsgs.is_empty());
    assert_eq!(result.buffer_ref().as_ref(), b"foobar");

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
