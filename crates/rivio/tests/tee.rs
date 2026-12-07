#![cfg(kernel_5_7)]
//! Integration tests for [`rivio::zerocopy`] tee operations.

use std::io::Read;
use std::os::unix::net::UnixListener;

use error_stack::ResultExt;
use tempfile::{NamedTempFile, tempdir};

use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::pipe::pipe;
use rivio::zerocopy::{splice, splice_all, tee, tee_all};
use rivio::{Error, Result};

/// Writes `data` to a temp file and returns the path handle (keeps file alive).
fn write_temp_file(data: &[u8]) -> NamedTempFile {
    use std::io::Write;
    let mut file = NamedTempFile::new().expect("failed to create temp file");
    file.write_all(data).expect("failed to write temp file");
    file.flush().expect("failed to flush temp file");
    file
}

/// Spawns a thread that accepts one connection and reads all bytes from it.
fn spawn_receiver(listener: UnixListener) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("failed to accept");
        let mut bytes = vec![];
        stream
            .read_to_end(&mut bytes)
            .expect("failed to read from stream");
        bytes
    })
}

#[rivio::test(test = test_log::test)]
async fn test_tee_basic() -> Result<()> {
    // Fill a pipe from a file, tee it to a second pipe, then verify both
    // pipes contain the same data by splicing each to a socket.
    let data = vec![0xAB; 1024];
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let (src_read, src_write) = pipe()?;
    let (tee_read, tee_write) = pipe()?;

    // Splice file content into the source pipe.
    let written = splice_all(&file, 0, &src_write, -1, 1024, Default::default()).await?;
    assert_eq!(written, 1024);

    // Tee data from the source pipe into the destination pipe.
    let teed = tee(&src_read, &tee_write, 1024, Default::default()).await?;
    assert_eq!(teed, 1024);

    // Verify the tee destination has the data.
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let from_tee = splice_all(&tee_read, -1, &stream, -1, 1024, Default::default()).await?;
    assert_eq!(from_tee, 1024);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);

    // Verify the source pipe still has its data (tee is non-destructive).
    let dir2 = tempdir().change_context(Error::IO)?;
    let sock_path2 = dir2.path().join("sock");
    let listener2 = UnixListener::bind(&sock_path2).change_context(Error::IO)?;
    let handle2 = spawn_receiver(listener2);

    let stream2 = TcpStream::connect(&sock_path2).await?;
    let from_src = splice_all(&src_read, -1, &stream2, -1, 1024, Default::default()).await?;
    assert_eq!(from_src, 1024);
    stream2.close().await?;

    let received2 = handle2.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received2, data);

    tee_write.close().await?;
    tee_read.close().await?;
    src_write.close().await?;
    src_read.close().await?;
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_tee_all() -> Result<()> {
    // tee_all should duplicate exactly the requested number of bytes.
    let data = vec![0xCD; 4096];
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let (src_read, src_write) = pipe()?;
    let (tee_read, tee_write) = pipe()?;

    // Fill source pipe.
    splice_all(&file, 0, &src_write, -1, 4096, Default::default()).await?;

    // Duplicate all 4096 bytes (may require retries if kernel does short tees).
    let teed = tee_all(&src_read, &tee_write, 4096, Default::default()).await?;
    assert_eq!(teed, 4096);

    // Verify the duplicated data.
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let from_tee = splice_all(&tee_read, -1, &stream, -1, 4096, Default::default()).await?;
    assert_eq!(from_tee, 4096);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);

    tee_write.close().await?;
    tee_read.close().await?;
    src_write.close().await?;
    src_read.close().await?;
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_tee_fan_out() -> Result<()> {
    // Demonstrate the fan-out pattern: tee source into dest_a,
    // then splice source into dest_b. Both destinations get the same data.
    let data = vec![0x42; 512];
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let (src_read, src_write) = pipe()?;
    let (dest_a_read, dest_a_write) = pipe()?;
    let (dest_b_read, dest_b_write) = pipe()?;

    // Fill source pipe from file.
    splice_all(&file, 0, &src_write, -1, 512, Default::default()).await?;

    // Tee source into dest_a (non-destructive copy).
    let teed_a = tee(&src_read, &dest_a_write, 512, Default::default()).await?;
    assert_eq!(teed_a, 512);

    // Splice source into dest_b (consumes the source pipe data).
    let spliced_b = splice(&src_read, -1, &dest_b_write, -1, 512, Default::default()).await?;
    assert_eq!(spliced_b, 512);

    // Verify dest_a received the data.
    let dir = tempdir().change_context(Error::IO)?;
    let sock_a = dir.path().join("sock_a");
    let listener_a = UnixListener::bind(&sock_a).change_context(Error::IO)?;
    let handle_a = spawn_receiver(listener_a);

    let stream_a = TcpStream::connect(&sock_a).await?;
    splice_all(&dest_a_read, -1, &stream_a, -1, 512, Default::default()).await?;
    stream_a.close().await?;

    let received_a = handle_a.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received_a, data);

    // Verify dest_b received the data.
    let sock_b = dir.path().join("sock_b");
    let listener_b = UnixListener::bind(&sock_b).change_context(Error::IO)?;
    let handle_b = spawn_receiver(listener_b);

    let stream_b = TcpStream::connect(&sock_b).await?;
    splice_all(&dest_b_read, -1, &stream_b, -1, 512, Default::default()).await?;
    stream_b.close().await?;

    let received_b = handle_b.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received_b, data);

    dest_a_write.close().await?;
    dest_a_read.close().await?;
    dest_b_write.close().await?;
    dest_b_read.close().await?;
    src_write.close().await?;
    src_read.close().await?;
    file.close().await
}
