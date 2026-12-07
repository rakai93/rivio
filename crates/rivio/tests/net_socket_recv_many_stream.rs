#![cfg(kernel_6_1)]

use std::{io::Write, os::unix::net::UnixListener};

use error_stack::ResultExt;
use futures_util::TryStreamExt;
use rivio::uring::{
    UnixSocketAddr,
    op::{SocketDomain, SocketType},
};

use rivio::{
    Error, Result,
    executor::Executor,
    memory::io::IoBuffer,
    net::{
        TcpStream,
        socket::{Socket, SocketMethods},
        socket_recv_many_stream::SocketRecvManyStream,
    },
};

#[rivio::test(test = test_log::test)]
async fn test_with_unix_socket() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobar")
            .expect("failed to write into stream");
    });

    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 4);

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    let addr = UnixSocketAddr::new(path).unwrap();
    socket.connect(addr).await?;

    let mut stream = std::pin::pin!(SocketRecvManyStream::new(socket, group));
    let first = stream
        .as_mut()
        .try_next()
        .await?
        .expect("expected more items");
    let second = stream
        .as_mut()
        .try_next()
        .await?
        .expect("expected more items");
    let third = stream.as_mut().try_next().await?;

    assert_eq!(first.as_ref(), b"foob");
    assert_eq!(second.as_ref(), b"ar");
    assert_eq!(third.as_ref().map(IoBuffer::as_ref), None);

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_with_tcp_stream() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobar")
            .expect("failed to write into stream");
    });

    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 4);

    let stream = TcpStream::connect(path).await?;

    let mut stream = std::pin::pin!(SocketRecvManyStream::new(stream, group));
    let first = stream
        .as_mut()
        .try_next()
        .await?
        .expect("expected more items");
    let second = stream
        .as_mut()
        .try_next()
        .await?
        .expect("expected more items");
    let third = stream.as_mut().try_next().await?;

    assert_eq!(first.as_ref(), b"foob");
    assert_eq!(second.as_ref(), b"ar");
    assert_eq!(third.as_ref().map(IoBuffer::as_ref), None);

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
