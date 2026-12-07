use std::{
    io::{Read, Write},
    net::{Ipv4Addr, TcpListener},
    os::unix::net::UnixListener,
};

use error_stack::ResultExt;
#[cfg(kernel_6_1)]
use futures_util::TryStreamExt;
#[cfg(kernel_6_1)]
use rivio::uring::op::using_group;
use rivio::uring::{
    Ipv4SocketAddr, UnixSocketAddr,
    memory::{IntoStableRawSlice, cursor::Cursor},
    op::{RecvFlags, SendFlags, using_buf, using_buf_mut},
};
use rstest::rstest;

use rivio::{
    Error, Result,
    executor::Executor,
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, socket::SocketMethods},
};

#[rivio::test(test = test_log::test)]
async fn test_connect_unix() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let _listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let stream = TcpStream::connect(&path).await?;
    assert_eq!(stream.peer_addr(), UnixSocketAddr::new(path).unwrap());
    stream.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_connect_ipv4() -> Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 12354);
    let _listener = TcpListener::bind(addr).change_context(Error::IO)?;

    let stream = TcpStream::connect(addr).await?;
    assert_eq!(stream.peer_addr(), addr);
    stream.close().await
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_send(#[case] promote: bool) -> Result<()> {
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

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut stream = TcpStream::connect(path).await?;
        if promote {
            stream.promote_to_fixed()?;
        }
        stream
            .send(using_buf(&b"foo"[..]), SendFlags::default())
            .await?;
        stream.close().await
    })??;

    let bytes = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(bytes, b"foo");
    Ok(())
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_recv(#[case] promote: bool) -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream
            .write_all(b"foo")
            .expect("failed to write into stream");
    });

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut stream = TcpStream::connect(path).await?;
        if promote {
            stream.promote_to_fixed()?;
        }
        let buffer = Cursor::new(vec![0u8; 3].into_stable_raw_slice());
        let buffer = stream
            .recv(using_buf_mut(buffer), RecvFlags::default())
            .await?;
        assert_eq!(buffer.as_ref(), b"foo");
        stream.close().await
    })??;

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

    let stream = TcpStream::connect(path).await?;

    let bytes = stream
        .recv_many(using_group(&group), RecvFlags::default())
        .try_fold(vec![], |mut vec, buffer| async move {
            vec.extend_from_slice(buffer.as_ref());
            Ok(vec)
        })
        .await?;
    assert_eq!(bytes, b"foobarbaz");

    stream.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_write(#[case] promote: bool) -> Result<()> {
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

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut stream = TcpStream::connect(path).await?;
        if promote {
            stream.promote_to_fixed()?;
        }
        stream.write(0, using_buf(&b"foo"[..])).await?;
        stream.close().await
    })??;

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

    let stream = TcpStream::connect(path).await?;
    let buffer = Cursor::new(vec![0u8; 3].into_stable_raw_slice());
    let buffer = stream.read(0, using_buf_mut(buffer)).await?;
    assert_eq!(buffer.as_ref(), b"foo");
    stream.close().await?;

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

    let stream = TcpStream::connect(path).await?;

    let bytes = stream
        .read_many(0, using_group(&group))
        .try_fold(vec![], |mut vec, buffer| async move {
            vec.extend_from_slice(buffer.as_ref());
            Ok(vec)
        })
        .await?;
    assert_eq!(bytes, b"foobarbaz");

    stream.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
