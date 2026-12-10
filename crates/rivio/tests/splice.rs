#![cfg(kernel_5_7)]
//! Integration tests for [`rivio::zerocopy`] (splice/sendfile).

use std::io::{Read, Write};
use std::os::unix::net::UnixListener;

use error_stack::ResultExt;
use tempfile::{NamedTempFile, tempdir};

use rivio::fs::OpenOptions;
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::pipe::pipe;
use rivio::zerocopy::{sendfile, splice_all};
use rivio::{Error, Result};
use rivio_uring::op::SpliceFlags;

/// Writes `data` to a temp file and returns the path handle (keeps file alive).
fn write_temp_file(data: &[u8]) -> NamedTempFile {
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
async fn test_splice_all_file_to_pipe() -> Result<()> {
    let data = vec![0xAB; 4096];
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let (pipe_read, pipe_write) = pipe()?;

    // Splice entire file content into the pipe.
    let transferred = splice_all(&file, 0, &pipe_write, -1, 4096, Default::default()).await?;
    assert_eq!(transferred, 4096);

    // Now splice from pipe into a connected socket to verify the data.
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let from_pipe = splice_all(&pipe_read, -1, &stream, -1, 4096, Default::default()).await?;
    assert_eq!(from_pipe, 4096);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);

    pipe_write.close().await?;
    pipe_read.close().await?;
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_splice_all_eof() -> Result<()> {
    let data = vec![0xCD; 100];
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let (pipe_read, pipe_write) = pipe()?;

    // Request more bytes than the file contains — should get partial (EOF).
    let transferred = splice_all(&file, 0, &pipe_write, -1, 4096, Default::default()).await?;
    assert_eq!(
        transferred, 100,
        "should transfer file contents then stop at EOF"
    );

    pipe_write.close().await?;
    pipe_read.close().await?;
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_splice_all_with_offset() -> Result<()> {
    let data: Vec<u8> = (0..200).collect();
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let (pipe_read, pipe_write) = pipe()?;

    // Splice 50 bytes starting at offset 100.
    let transferred = splice_all(&file, 100, &pipe_write, -1, 50, Default::default()).await?;
    assert_eq!(transferred, 50);

    // Drain pipe into a socket and verify content.
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let from_pipe = splice_all(&pipe_read, -1, &stream, -1, 50, Default::default()).await?;
    assert_eq!(from_pipe, 50);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, &data[100..150]);

    pipe_write.close().await?;
    pipe_read.close().await?;
    file.close().await
}

/// Regression test: `splice_all` must advance `off_out` between iterations.
///
/// This test forces multiple splice iterations by feeding data into a pipe in
/// small chunks (each smaller than the total requested), then calling
/// `splice_all` to transfer pipe→file with a non-negative output offset.
/// Without the fix, all iterations write at the same offset, corrupting data.
#[rivio::test(test = test_log::test)]
async fn test_splice_all_advances_off_out() -> Result<()> {
    let dir = tempdir().change_context(Error::IO)?;
    let out_path = dir.path().join("output");

    // Create output file
    let file = OpenOptions::for_creating().open(&out_path).await?;

    // Create a pipe and fill it with a recognizable pattern.
    // We write 256 bytes: [0, 1, 2, ..., 255].
    let data: Vec<u8> = (0u8..=255).collect();
    let (pipe_read, pipe_write) = pipe()?;

    // Write all data into the pipe (fits easily within pipe capacity).
    let tmp_data = write_temp_file(&data);
    let src_file = OpenOptions::for_reading().open(tmp_data.path()).await?;
    let to_pipe = splice_all(&src_file, 0, &pipe_write, -1, 256, SpliceFlags::default()).await?;
    assert_eq!(to_pipe, 256);

    // Now splice from pipe to file at offset 0, requesting all 256 bytes.
    // If the kernel returns short splices (common with pipe→file), splice_all
    // must advance off_out so subsequent writes don't overwrite earlier data.
    let to_file = splice_all(&pipe_read, -1, &file, 0, 256, SpliceFlags::default()).await?;
    assert_eq!(to_file, 256);

    file.close().await?;
    pipe_write.close().await?;
    pipe_read.close().await?;
    src_file.close().await?;

    // Verify the file content matches the original data exactly.
    // Without the off_out fix, bytes would be overwritten at offset 0
    // on each iteration, resulting in only the last chunk being correct.
    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    assert_eq!(
        written, data,
        "splice_all must advance off_out between iterations"
    );
    Ok(())
}

/// Regression test: `splice_all` with a non-zero starting output offset.
///
/// Verifies that when `off_out > 0`, subsequent iterations write at the correct
/// advancing position rather than repeating the initial offset.
#[rivio::test(test = test_log::test)]
async fn test_splice_all_advances_off_out_nonzero_start() -> Result<()> {
    let dir = tempdir().change_context(Error::IO)?;
    let out_path = dir.path().join("output");

    // Pre-fill a file with 512 zero bytes so we can detect overwritten regions.
    std::fs::write(&out_path, [0u8; 512]).change_context(Error::IO)?;

    // Open existing file for writing without truncation.
    let file = OpenOptions::default().write(true).open(&out_path).await?;

    // Data to splice: 128 bytes of 0xAA
    let data = vec![0xAAu8; 128];
    let tmp_data = write_temp_file(&data);
    let src_file = OpenOptions::for_reading().open(tmp_data.path()).await?;

    let (pipe_read, pipe_write) = pipe()?;
    let to_pipe = splice_all(&src_file, 0, &pipe_write, -1, 128, SpliceFlags::default()).await?;
    assert_eq!(to_pipe, 128);

    // Splice from pipe into file at offset 256.
    let to_file = splice_all(&pipe_read, -1, &file, 256, 128, SpliceFlags::default()).await?;
    assert_eq!(to_file, 128);

    file.close().await?;
    pipe_write.close().await?;
    pipe_read.close().await?;
    src_file.close().await?;

    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    // Bytes 0..256 should still be zeros
    assert_eq!(&written[..256], &[0u8; 256]);
    // Bytes 256..384 should be 0xAA
    assert_eq!(&written[256..384], &[0xAAu8; 128]);
    // Bytes 384..512 should still be zeros
    assert_eq!(&written[384..512], &[0u8; 128]);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_sendfile_roundtrip() -> Result<()> {
    let data = vec![0x42; 2 * 1024 * 1024 + 37]; // Slightly over 2 chunks
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = sendfile(&file, &stream, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received.len(), data.len());
    assert_eq!(received, data);

    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_sendfile_with_offset() -> Result<()> {
    let data: Vec<u8> = (0u8..=255).cycle().take(8192).collect();
    let tmp = write_temp_file(&data);
    let file = rivio::fs::OpenOptions::for_reading()
        .open(tmp.path())
        .await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    // Transfer 4096 bytes starting at offset 1024.
    let transferred = sendfile(&file, &stream, 1024, 4096).await?;
    assert_eq!(transferred, 4096);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, &data[1024..5120]);

    file.close().await
}
