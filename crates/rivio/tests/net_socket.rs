use std::{
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    os::unix::net::{UnixListener, UnixStream},
};

use error_stack::ResultExt;
#[cfg(kernel_5_19)]
use futures_util::{StreamExt, TryStreamExt};
#[cfg(kernel_6_1)]
use rivio::uring::op::using_group;
use rivio::uring::{
    Ipv4SocketAddr, UnixSocketAddr,
    memory::{IntoStableRawSlice, cursor::Cursor},
    op::{
        AcceptFlags, IntoSendMsgKind, RecvFlags, SendFlags, SendMsgFlags, SocketDomain, SocketType,
        using_buf, using_buf_mut,
    },
};

#[cfg(kernel_6_1)]
use rivio::executor::Executor;
use rivio::{
    Error, Result,
    io::{AsyncRead, AsyncWrite},
    net::socket::{Socket, SocketMethods},
};

#[rivio::test(test = test_log::test)]
async fn test_create_error() -> Result<()> {
    let error = Socket::<UnixSocketAddr>::create(SocketDomain::Unix, SocketType::PACKET, 0, 0)
        .await
        .expect_err("expected an error");
    assert!(error.contains::<std::io::Error>());
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_bind_listen_accept_unix() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    assert_eq!(socket.local_addr(), None);
    assert_eq!(socket.peer_addr(), None);

    let addr = UnixSocketAddr::new(&path).unwrap();
    socket.bind(addr).await?;
    assert_eq!(socket.local_addr(), Some(addr));
    socket.listen(1).await?;

    let handle = std::thread::spawn(move || {
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    let connection = socket.accept(AcceptFlags::default()).await?;
    assert!(connection.peer_addr().is_some());
    assert_eq!(connection.local_addr(), Some(addr));

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_bind_listen_accept_ipv4() -> Result<()> {
    let socket = Socket::create(SocketDomain::Inet, SocketType::STREAM, 0, 0).await?;
    assert_eq!(socket.local_addr(), None);
    assert_eq!(socket.peer_addr(), None);

    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 12353);
    socket.bind(addr).await?;
    assert_eq!(socket.local_addr(), Some(addr));
    socket.listen(1).await?;

    let handle = std::thread::spawn(move || {
        let stream = TcpStream::connect(addr).expect("failed to connect");
        stream.local_addr().expect("failed to get local address")
    });
    let connection = socket.accept(AcceptFlags::default()).await?;

    let peer_addr = handle.join().map_err(std::panic::resume_unwind).unwrap();
    let SocketAddr::V4(peer_addr) = peer_addr else {
        panic!("expected IPv4 address");
    };
    assert_eq!(connection.peer_addr(), Some(peer_addr.into()));
    assert_eq!(connection.local_addr(), Some(addr));
    Result::Ok(())
}

#[cfg(kernel_5_19)]
#[rivio::test(test = test_log::test)]
async fn test_bind_listen_accept_many_unix() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    assert_eq!(socket.local_addr(), None);
    assert_eq!(socket.peer_addr(), None);

    let addr = UnixSocketAddr::new(&path).unwrap();
    socket.bind(addr).await?;
    assert_eq!(socket.local_addr(), Some(addr));
    socket.listen(1).await?;

    let path_clone = path.clone();
    let handle1 = std::thread::spawn(move || {
        let _ = UnixStream::connect(path_clone).expect("failed to connect");
    });
    let handle2 = std::thread::spawn(move || {
        let _ = UnixStream::connect(path).expect("failed to connect");
    });

    let accept = socket.accept_many(AcceptFlags::default());
    let connections: Vec<_> = accept.take(2).try_collect().await?;
    assert_eq!(connections.len(), 2);
    assert!(connections[0].peer_addr().is_some());
    assert!(connections[1].peer_addr().is_some());
    assert_eq!(connections[0].local_addr(), Some(addr));
    assert_eq!(connections[1].local_addr(), Some(addr));

    handle1.join().map_err(std::panic::resume_unwind).unwrap();
    handle2.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_connect() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let _listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    let addr = UnixSocketAddr::new(path).unwrap();
    socket.connect(addr).await?;
    assert_eq!(socket.peer_addr(), Some(addr));
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_connect_error() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    let err = socket
        .connect(UnixSocketAddr::new(path).unwrap())
        .await
        .expect_err("expected an error");
    assert!(err.contains::<std::io::Error>());
    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_send() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to read from stream");
        bytes
    });

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    socket.connect(UnixSocketAddr::new(path).unwrap()).await?;

    socket
        .send(using_buf(&b"foo"[..]), SendFlags::default())
        .await?;
    socket.close().await?;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foo");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_recv() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foo")
            .expect("failed to write into stream");
    });

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    socket.connect(UnixSocketAddr::new(path).unwrap()).await?;

    let buffer = Cursor::new(vec![0u8; 3].into_stable_raw_slice());
    let buffer = socket
        .recv(using_buf_mut(buffer), RecvFlags::default())
        .await?;
    assert_eq!(buffer.as_ref(), b"foo");
    socket.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[cfg(kernel_6_1)]
#[rivio::test(test = test_log::test)]
async fn test_recv_many() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobarbaz")
            .expect("failed to write into stream");
    });

    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 3);

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    socket.connect(UnixSocketAddr::new(path).unwrap()).await?;

    let bytes = socket
        .recv_many(using_group(&group), RecvFlags::default())
        .try_fold(vec![], |mut vec, buffer| async move {
            vec.extend_from_slice(buffer.as_ref());
            Ok(vec)
        })
        .await?;
    assert_eq!(bytes, b"foobarbaz");

    socket.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to read from stream");
        bytes
    });

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    socket.connect(UnixSocketAddr::new(path).unwrap()).await?;

    socket.write(0, using_buf(&b"foo"[..])).await?;
    socket.close().await?;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foo");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_read() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foo")
            .expect("failed to write into stream");
    });

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    socket.connect(UnixSocketAddr::new(path).unwrap()).await?;

    let buffer = Cursor::new(vec![0u8; 3].into_stable_raw_slice());
    let buffer = socket.read(0, using_buf_mut(buffer)).await?;
    assert_eq!(buffer.as_ref(), b"foo");
    socket.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[cfg(kernel_6_1)]
#[rivio::test(test = test_log::test)]
async fn test_read_many() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foobarbaz")
            .expect("failed to write into stream");
    });

    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 3);

    let socket = Socket::create(SocketDomain::Unix, SocketType::STREAM, 0, 0).await?;
    socket.connect(UnixSocketAddr::new(path).unwrap()).await?;

    let bytes = socket
        .read_many(0, using_group(&group))
        .try_fold(vec![], |mut vec, buffer| async move {
            vec.extend_from_slice(buffer.as_ref());
            Ok(vec)
        })
        .await?;
    assert_eq!(bytes, b"foobarbaz");

    socket.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_sendmsg_udp() -> Result<()> {
    let receiver = std::net::UdpSocket::bind("127.0.0.1:0").change_context(Error::IO)?;
    let receiver_port = receiver.local_addr().change_context(Error::IO)?.port();
    receiver
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .change_context(Error::IO)?;

    let socket: Socket<Ipv4SocketAddr> =
        Socket::create(SocketDomain::Inet, SocketType::DGRAM, 0, 0).await?;
    let dest = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, receiver_port);
    let (remaining, sent) = socket
        .sendmsg(
            (&b"hello from sendmsg"[..]).to_address(dest),
            SendMsgFlags::default(),
        )
        .await?;
    assert!(remaining.is_empty());
    assert_eq!(sent, 18);
    socket.close().await?;

    let mut buf = [0u8; 64];
    let n = receiver.recv(&mut buf).change_context(Error::IO)?;
    assert_eq!(&buf[..n], b"hello from sendmsg");
    Ok(())
}
