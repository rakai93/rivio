use std::{io::Read, os::unix::net::UnixListener, pin::pin};

use error_stack::ResultExt;
use futures_util::SinkExt;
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
        socket_send_sink::SocketSendSink,
    },
};

#[rivio::test(test = test_log::test)]
async fn test_with_unix_socket() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to write into stream");
        bytes
    });

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    let addr = UnixSocketAddr::new(path).unwrap();
    socket.connect(addr).await?;

    let mut sink = pin!(SocketSendSink::new(socket));
    sink.as_mut()
        .send_all(&mut futures_util::stream::iter([
            Ok(IoBuffer::copy_from_slice(b"foob")),
            Ok(IoBuffer::copy_from_slice(b"ar")),
        ]))
        .await?;

    sink.as_mut().close().await?;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foobar", "all sent bytes should be received");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_with_tcp_stream() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to write into stream");
        bytes
    });

    let tcp_stream = TcpStream::connect(path).await?;

    let mut sink = pin!(SocketSendSink::new(tcp_stream));
    sink.as_mut()
        .send_all(&mut futures_util::stream::iter([
            Ok(IoBuffer::copy_from_slice(b"foob")),
            Ok(IoBuffer::copy_from_slice(b"ar")),
        ]))
        .await?;

    sink.as_mut().close().await?;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foobar", "all sent bytes should be received");
    Ok(())
}
