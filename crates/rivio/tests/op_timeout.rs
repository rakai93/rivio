use std::{
    io::Write,
    os::unix::net::UnixListener,
    time::{Duration, Instant},
};

use error_stack::ResultExt;
use rivio::uring::{
    memory::cursor::Cursor,
    op::{RecvFlags, SendFlags, using_buf, using_buf_mut},
};

use rivio::{
    Error, Result,
    net::{TcpStream, socket::SocketMethods},
    op_chain::ChainableOps,
};

#[rivio::test(test = test_log::test)]
async fn test_recv_timeout_fires_when_no_data() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    // Accept in a thread but never send data — the rivio recv should timeout.
    let handle = std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("failed to accept");
        // Keep the connection alive until the test is done.
        std::thread::sleep(Duration::from_secs(1));
        drop(stream);
    });

    let stream = TcpStream::connect(&path).await?;

    let buffer = Cursor::new(vec![0u8; 64]);
    let timeout = Duration::from_millis(50);
    let now = Instant::now();

    let result = stream
        .recv(using_buf_mut(buffer), RecvFlags::default())
        .timeout(timeout)
        .await;

    assert!(
        now.elapsed() >= timeout,
        "should wait at least the timeout duration"
    );
    let err = result.expect_err("recv should fail with timeout");
    let io_err = err
        .downcast_ref::<std::io::Error>()
        .expect("should be an I/O error");
    assert_eq!(
        io_err.kind(),
        std::io::ErrorKind::TimedOut,
        "error kind should be TimedOut"
    );

    stream.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_recv_completes_before_timeout() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    // Accept and send data immediately.
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        stream.write_all(b"hello").expect("failed to write");
    });

    let stream = TcpStream::connect(&path).await?;

    let buffer = Cursor::new(vec![0u8; 64]);
    let result = stream
        .recv(using_buf_mut(buffer), RecvFlags::default())
        .timeout(Duration::from_secs(5))
        .await?;

    assert_eq!(result.as_ref(), b"hello", "should receive the sent data");
    stream.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_send_with_timeout_succeeds() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("socket");
    let listener = UnixListener::bind(&path).change_context(Error::IO)?;

    let handle = std::thread::spawn(move || {
        let (_stream, _) = listener.accept().expect("failed to accept");
        // Keep connection alive.
        std::thread::sleep(Duration::from_millis(200));
    });

    let stream = TcpStream::connect(&path).await?;

    let (_, bytes_sent) = stream
        .send(using_buf(&b"ping"[..]), SendFlags::default())
        .timeout(Duration::from_secs(5))
        .await?;

    assert_eq!(bytes_sent, 4, "should send all bytes");
    stream.close().await?;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}
