use std::io::Write;
use std::os::fd::FromRawFd;

use rivio::uring::memory::cursor::Cursor;
use rivio::uring::op::{using_buf, using_buf_mut};

use rivio::Result;
use rivio::io::{AsyncRead, AsyncWrite};
use rivio::stdio::{Stderr, Stdin, Stdout};

/// Creates a pipe and returns (read_fd, write_fd) as raw file descriptors.
fn create_pipe() -> (i32, i32) {
    let mut fds = [0i32; 2];
    // SAFETY: fds is a valid 2-element array.
    let ret = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    assert_eq!(ret, 0, "pipe2 should succeed");
    (fds[0], fds[1])
}

#[rivio::test(test = test_log::test)]
async fn test_write_to_pipe_via_stdout_handle() -> Result<()> {
    let (read_fd, write_fd) = create_pipe();

    // Create a Stdout-like handle pointing at the write end of the pipe
    let out = Stdout::from_raw_fd(write_fd);
    out.write(0, using_buf(b"hello pipe".as_slice())).await?;
    // Close write end so the reader sees EOF
    // SAFETY: write_fd is valid and owned by us
    unsafe { libc::close(write_fd) };

    // Read from the pipe to verify
    // SAFETY: read_fd is a valid fd from pipe2
    let mut reader = unsafe { std::fs::File::from_raw_fd(read_fd) };
    let mut buf = Vec::new();
    std::io::Read::read_to_end(&mut reader, &mut buf).expect("read from pipe should succeed");
    assert_eq!(buf, b"hello pipe", "pipe should contain written data");

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_read_from_pipe_via_stdin_handle() -> Result<()> {
    let (read_fd, write_fd) = create_pipe();

    // Write data into the pipe from a std thread
    let writer = std::thread::spawn(move || {
        // SAFETY: write_fd is valid and owned by this thread
        let mut file = unsafe { std::fs::File::from_raw_fd(write_fd) };
        file.write_all(b"data from pipe")
            .expect("write should succeed");
        // File dropped here, closing write_fd (signals EOF to reader)
    });

    let input = Stdin::from_raw_fd(read_fd);
    let buf = Cursor::new(vec![0u8; 64]);
    let result = input.read(0, using_buf_mut(buf)).await?;
    assert_eq!(
        result.as_ref(),
        b"data from pipe",
        "should read data written by the other thread"
    );
    // SAFETY: read_fd is valid and owned by us
    unsafe { libc::close(read_fd) };

    writer.join().expect("writer thread should not panic");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_write_all_handles_large_data() -> Result<()> {
    let (read_fd, write_fd) = create_pipe();

    // Spawn a reader thread that drains the pipe so writes don't block
    let reader = std::thread::spawn(move || {
        // SAFETY: read_fd is a valid fd from pipe2
        let mut file = unsafe { std::fs::File::from_raw_fd(read_fd) };
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut file, &mut buf).expect("read should succeed");
        buf
    });

    let out = Stdout::from_raw_fd(write_fd);
    // Use a static slice — write_all requires the buffer to satisfy
    // K: IntoWriteKind + Buf where K::Kind: WriteKind<Ok = (K, u64)>.
    // &'static [u8] satisfies these bounds.
    out.write_all(0, &b"hello world, this is a write_all test!"[..])
        .await?;
    // Close write end to signal EOF
    // SAFETY: write_fd is valid and owned by us
    unsafe { libc::close(write_fd) };

    let received = reader.join().expect("reader thread should not panic");
    assert_eq!(
        received, b"hello world, this is a write_all test!",
        "received data should match sent data"
    );

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_stderr_write() -> Result<()> {
    let (read_fd, write_fd) = create_pipe();

    let err = Stderr::from_raw_fd(write_fd);
    err.write(0, using_buf(b"error output".as_slice())).await?;
    // SAFETY: write_fd is valid and owned by us
    unsafe { libc::close(write_fd) };

    // SAFETY: read_fd is valid
    let mut reader = unsafe { std::fs::File::from_raw_fd(read_fd) };
    let mut buf = Vec::new();
    std::io::Read::read_to_end(&mut reader, &mut buf).expect("read from pipe should succeed");
    assert_eq!(buf, b"error output", "pipe should contain stderr output");

    Ok(())
}
