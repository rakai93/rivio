use std::{io::Write, os::unix::net::UnixListener, pin::pin};

use error_stack::ResultExt;
use futures_util::TryStreamExt;
use rivio::uring::{
    UnixSocketAddr,
    op::{SocketDomain, SocketType},
};

use rivio::{
    Error, Result,
    memory::io::IoBuffer,
    net::{
        TcpStream,
        socket::{Socket, SocketMethods},
        socket_recv_stream::SocketRecvStream,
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

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    let addr = UnixSocketAddr::new(path).unwrap();
    socket.connect(addr).await?;

    let mut stream = pin!(SocketRecvStream::new(socket, 4));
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

    assert_eq!(
        first.as_ref(),
        b"foob",
        "first chunk should be the first 4 bytes"
    );
    assert_eq!(
        second.as_ref(),
        b"ar",
        "second chunk should be the remaining bytes"
    );
    assert_eq!(
        third.as_ref().map(IoBuffer::as_ref),
        None,
        "stream should end after all data is read"
    );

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

    let tcp_stream = TcpStream::connect(path).await?;

    let mut stream = pin!(SocketRecvStream::new(tcp_stream, 4));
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

    assert_eq!(
        first.as_ref(),
        b"foob",
        "first chunk should be the first 4 bytes"
    );
    assert_eq!(
        second.as_ref(),
        b"ar",
        "second chunk should be the remaining bytes"
    );
    assert_eq!(
        third.as_ref().map(IoBuffer::as_ref),
        None,
        "stream should end after all data is read"
    );

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
