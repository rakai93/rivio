#![cfg(kernel_6_1)]

use std::pin::pin;
use std::task::Waker;
use std::{io::Write, os::unix::net::UnixListener};

use rivio_uring::{
    Result, UnixSocketAddr, Uring,
    memory::{IntoStableRawSlice, provided_buffer::Group},
    op::{
        CheckedMultishotOpWrapper, CheckedOpWrapper, Connect, Op, ProvideBuffers, RecvMsgFlags,
        RecvMsgMultishot, RecvMsgMultishotModifier, Socket, SocketDomain, SocketType, using_group,
    },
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

    let group = Group::new(vec![0u8; 2048].into_stable_raw_slice(), 256, 0);
    let mut provide = pin!(CheckedOpWrapper::new(ProvideBuffers::new(&group, 0..8)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            provide.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    provide.as_mut().take_result()?;

    let mut recv = pin!(CheckedMultishotOpWrapper::new(RecvMsgMultishot::<
        UnixSocketAddr,
        _,
    >::new(
        fd,
        using_group(&group),
        64,
        RecvMsgFlags::default(),
        RecvMsgMultishotModifier::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            recv.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    // Collect all non-empty data messages. The kernel may deliver "foobar" in one
    // or multiple chunks depending on buffer capacity and scheduling.
    let mut received = Vec::new();
    loop {
        let result = recv.as_mut().pop_result()?.expect("expected a message");
        let data = result.buffer_ref().as_ref().to_vec();
        if data.is_empty() {
            break;
        }
        assert_eq!(
            *result.addr(),
            UnixSocketAddr::new(&path).unwrap(),
            "address must match the connected peer"
        );
        // Verify cmsgs() succeeds (no truncation). The kernel may deliver
        // implicit ancillary data (e.g. SO_PASSPIDFD) on Unix stream sockets,
        // so we don't assert the list is empty.
        let _cmsgs = result.cmsgs().unwrap().collect::<Vec<_>>();
        received.extend_from_slice(&data);

        // Poll for more completions if available
        ring.poll()?;
    }
    assert_eq!(
        received, b"foobar",
        "all received data must reassemble to the sent payload"
    );
    assert!(
        recv.as_mut().pop_result()?.is_none(),
        "unexpected message after EOF"
    );

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
