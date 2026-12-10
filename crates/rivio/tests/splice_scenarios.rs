#![cfg(kernel_5_7)]
//! Integration tests exercising splice / sendfile with various file and socket
//! combinations, including direct I/O files.
//!
//! Scenarios covered:
//!
//! 1. **Socket → Normal File** (receive upload via splice)
//! 2. **Socket → DIO File** (receive upload via splice into O_DIRECT file)
//! 3. **Normal File → Socket** (serve file via sendfile)
//! 4. **DIO File → Socket** (serve DIO file via sendfile)
//!
//! For socket-source scenarios, tests emulate TCP segmentation by sending data
//! in multiple oddly-sized chunks from a background thread.

use std::io::{Read, Write};
use std::os::unix::net::UnixListener;

use error_stack::ResultExt;
use tempfile::{NamedTempFile, tempdir};

use rivio::fs::{DioFile, OpenOptions};
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::pipe::pipe;
use rivio::prelude::AsFd;
use rivio::zerocopy::{sendfile, splice, splice_all};
use rivio::{Error, Result};
use rivio_uring::op::SpliceFlags;

/// Generates deterministic test data of the given length with a recognizable
/// pattern so corruption is easy to spot.
fn make_test_data(len: usize) -> Vec<u8> {
    (0u8..=255).cycle().take(len).collect()
}

/// Writes `data` to a temp file via std I/O and returns the handle.
fn write_temp_file(data: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::new().expect("failed to create temp file");
    file.write_all(data).expect("failed to write temp file");
    file.flush().expect("failed to flush temp file");
    file
}

/// Spawns a background thread that accepts one connection, reads all bytes, and
/// returns them.
fn spawn_receiver(listener: UnixListener) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept failed");
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).expect("read failed");
        buf
    })
}

/// Spawns a background thread that accepts one connection and sends `data` in
/// oddly-sized chunks to simulate TCP segmentation.
fn spawn_segmented_sender(
    listener: UnixListener,
    data: Vec<u8>,
    chunk_sizes: Vec<usize>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept failed");
        let mut offset = 0;
        let mut chunk_iter = chunk_sizes.iter().cycle();
        while offset < data.len() {
            let size = (*chunk_iter.next().unwrap()).min(data.len() - offset);
            stream
                .write_all(&data[offset..offset + size])
                .expect("write failed");
            offset += size;
        }
        // Dropping the stream signals EOF.
    })
}

/// Splices data from a socket into a file via a temporary pipe.
///
/// Implements: socket → pipe → file (tracking file offset).
/// Returns the total bytes transferred.
async fn splice_socket_to_file(
    socket: &impl AsFd,
    file: &impl AsFd,
    expected_len: u64,
) -> Result<u64> {
    let (pipe_read, pipe_write) = pipe()?;
    let mut file_offset: i64 = 0;
    let mut total: u64 = 0;

    while total < expected_len {
        let remaining = (expected_len - total).min(u64::from(u32::MAX)) as u32;

        // Socket → pipe: single splice, may return short (TCP segmentation)
        let to_pipe = splice(
            socket,
            -1,
            &pipe_write,
            -1,
            remaining,
            SpliceFlags::default(),
        )
        .await?;
        if to_pipe == 0 {
            break; // EOF from sender
        }

        // Pipe → file: retry until all bytes land
        let to_file = splice_all(
            &pipe_read,
            -1,
            file,
            file_offset,
            to_pipe,
            SpliceFlags::default(),
        )
        .await?;
        debug_assert_eq!(to_pipe, to_file);

        file_offset += i64::from(to_file);
        total += u64::from(to_file);
    }

    pipe_write.close().await?;
    pipe_read.close().await?;
    Ok(total)
}

#[rivio::test(test = test_log::test)]
async fn test_normal_file_to_socket_small() -> Result<()> {
    let data = make_test_data(4096);
    let tmp = write_temp_file(&data);
    let file = OpenOptions::for_reading().open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = sendfile(&file, &stream, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_normal_file_to_socket_large_multi_chunk() -> Result<()> {
    // Larger than SENDFILE_CHUNK_SIZE (1 MiB) to exercise multi-iteration path
    let data = make_test_data(3 * 1024 * 1024 + 7777);
    let tmp = write_temp_file(&data);
    let file = OpenOptions::for_reading().open(tmp.path()).await?;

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
async fn test_normal_file_to_socket_with_offset() -> Result<()> {
    let data = make_test_data(8192);
    let tmp = write_temp_file(&data);
    let file = OpenOptions::for_reading().open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = sendfile(&file, &stream, 2048, 4096).await?;
    assert_eq!(transferred, 4096);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, &data[2048..6144]);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_normal_file_to_socket_exact_chunk_boundary() -> Result<()> {
    // Exactly 1 MiB — one full sendfile chunk, no leftover
    let data = make_test_data(1024 * 1024);
    let tmp = write_temp_file(&data);
    let file = OpenOptions::for_reading().open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = sendfile(&file, &stream, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_dio_file_to_socket_small() -> Result<()> {
    let data = make_test_data(4096);
    let tmp = write_temp_file(&data);
    let file = DioFile::open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = sendfile(&file, &stream, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_dio_file_to_socket_large_multi_chunk() -> Result<()> {
    // Exceeds sendfile chunk size (1 MiB)
    let data = make_test_data(2 * 1024 * 1024 + 999);
    let tmp = write_temp_file(&data);
    let file = DioFile::open(tmp.path()).await?;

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
async fn test_dio_file_to_socket_with_offset() -> Result<()> {
    let data = make_test_data(16384);
    let tmp = write_temp_file(&data);
    let file = DioFile::open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    // Offset 4096 (block-aligned), length 8192
    let transferred = sendfile(&file, &stream, 4096, 8192).await?;
    assert_eq!(transferred, 8192);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, &data[4096..12288]);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_dio_file_to_socket_unaligned_length() -> Result<()> {
    // Length not a multiple of block size
    let data = make_test_data(8192);
    let tmp = write_temp_file(&data);
    let file = DioFile::open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    // Aligned offset, non-block-aligned length
    let transferred = sendfile(&file, &stream, 0, 3000).await?;
    assert_eq!(transferred, 3000);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, &data[0..3000]);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_dio_file_to_socket_exact_chunk_boundary() -> Result<()> {
    // Exactly 1 MiB from a DIO file
    let data = make_test_data(1024 * 1024);
    let tmp = write_temp_file(&data);
    let file = DioFile::open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = sendfile(&file, &stream, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_socket_to_normal_file_single_write() -> Result<()> {
    let data = make_test_data(4096);
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let out_path = dir.path().join("output");

    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let sender = spawn_segmented_sender(listener, data.clone(), vec![4096]);

    let stream = TcpStream::connect(&sock_path).await?;
    let file = OpenOptions::for_creating().open(&out_path).await?;

    let transferred = splice_socket_to_file(&stream, &file, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);

    file.close().await?;
    stream.close().await?;
    sender.join().map_err(std::panic::resume_unwind).unwrap();

    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    assert_eq!(written, data);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_socket_to_normal_file_segmented_small_chunks() -> Result<()> {
    // Simulate heavy TCP segmentation: tiny chunks of 137 bytes
    let data = make_test_data(10_000);
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let out_path = dir.path().join("output");

    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let sender = spawn_segmented_sender(listener, data.clone(), vec![137]);

    let stream = TcpStream::connect(&sock_path).await?;
    let file = OpenOptions::for_creating().open(&out_path).await?;

    let transferred = splice_socket_to_file(&stream, &file, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);

    file.close().await?;
    stream.close().await?;
    sender.join().map_err(std::panic::resume_unwind).unwrap();

    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    assert_eq!(written, data);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_socket_to_normal_file_segmented_varying_chunks() -> Result<()> {
    // Mix of differently-sized writes to simulate real TCP segments
    let data = make_test_data(100_000);
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let out_path = dir.path().join("output");

    let chunk_sizes = vec![1, 13, 1460, 65536, 7, 2048, 999, 32768, 53];
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let sender = spawn_segmented_sender(listener, data.clone(), chunk_sizes);

    let stream = TcpStream::connect(&sock_path).await?;
    let file = OpenOptions::for_creating().open(&out_path).await?;

    let transferred = splice_socket_to_file(&stream, &file, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);

    file.close().await?;
    stream.close().await?;
    sender.join().map_err(std::panic::resume_unwind).unwrap();

    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    assert_eq!(written, data);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_socket_to_normal_file_large() -> Result<()> {
    // Transfer > 1 MiB to exercise multi-iteration
    let data = make_test_data(2 * 1024 * 1024 + 13);
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let out_path = dir.path().join("output");

    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let sender = spawn_segmented_sender(listener, data.clone(), vec![65536, 32000, 1460]);

    let stream = TcpStream::connect(&sock_path).await?;
    let file = OpenOptions::for_creating().open(&out_path).await?;

    let transferred = splice_socket_to_file(&stream, &file, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);

    file.close().await?;
    stream.close().await?;
    sender.join().map_err(std::panic::resume_unwind).unwrap();

    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    assert_eq!(written.len(), data.len());
    assert_eq!(written, data);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_socket_to_normal_file_single_byte_chunks() -> Result<()> {
    // Extreme segmentation: 1 byte at a time (tests short-splice retry logic)
    let data = make_test_data(256);
    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let out_path = dir.path().join("output");

    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let sender = spawn_segmented_sender(listener, data.clone(), vec![1]);

    let stream = TcpStream::connect(&sock_path).await?;
    let file = OpenOptions::for_creating().open(&out_path).await?;

    let transferred = splice_socket_to_file(&stream, &file, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);

    file.close().await?;
    stream.close().await?;
    sender.join().map_err(std::panic::resume_unwind).unwrap();

    let written = std::fs::read(&out_path).change_context(Error::IO)?;
    assert_eq!(written, data);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_sendfile_method_on_socket_normal_file() -> Result<()> {
    let data = make_test_data(8192);
    let tmp = write_temp_file(&data);
    let file = OpenOptions::for_reading().open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = stream.sendfile(&file, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_sendfile_method_on_socket_dio_file() -> Result<()> {
    let data = make_test_data(8192);
    let tmp = write_temp_file(&data);
    let file = DioFile::open(tmp.path()).await?;

    let dir = tempdir().change_context(Error::IO)?;
    let sock_path = dir.path().join("sock");
    let listener = UnixListener::bind(&sock_path).change_context(Error::IO)?;
    let handle = spawn_receiver(listener);

    let stream = TcpStream::connect(&sock_path).await?;
    let transferred = stream.sendfile(&file, 0, data.len() as u64).await?;
    assert_eq!(transferred, data.len() as u64);
    stream.close().await?;

    let received = handle.join().map_err(std::panic::resume_unwind).unwrap();
    assert_eq!(received, data);
    file.close().await
}
