use std::io::{Read as _, Seek, SeekFrom, Write as _};
use std::pin::pin;
use std::task::Waker;

use bytes::Buf;
use tempfile::tempfile;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    memory::{IntoStableRawSlice, cursor::Cursor},
    op::{CheckedOpWrapper, Op, Read, Write, using_buf_mut_vectored, using_buf_vectored},
};

#[test_log::test]
fn test_writev_single_chunk() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let data = &b"hello world"[..];
    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        0,
        using_buf_vectored::<1, _>(data)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let (remaining, written) = write.as_mut().take_result()?;
    assert!(!remaining.has_remaining());
    assert_eq!(written, 11);

    let mut content = String::new();
    file.read_to_string(&mut content)?;
    assert_eq!(content, "hello world");
    Ok(())
}

#[test_log::test]
fn test_writev_multi_chunk() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let header = &b"HTTP/1.1 200 OK\r\n\r\n"[..];
    let body = &b"Hello, world!"[..];
    let chained = Buf::chain(header, body);

    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        0,
        using_buf_vectored::<2, _>(chained)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let (remaining, written) = write.as_mut().take_result()?;
    assert!(!remaining.has_remaining());
    assert_eq!(written, 32);

    let mut content = String::new();
    file.read_to_string(&mut content)?;
    assert_eq!(content, "HTTP/1.1 200 OK\r\n\r\nHello, world!");
    Ok(())
}

#[test_log::test]
fn test_writev_at_offset() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"XXXX____YYYY")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let a = &b"abcd"[..];
    let b = &b"efgh"[..];
    let chained = Buf::chain(a, b);

    let mut write = pin!(CheckedOpWrapper::new(Write::new(
        fd,
        4,
        using_buf_vectored::<2, _>(chained)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            write.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let (_, written) = write.as_mut().take_result()?;
    assert_eq!(written, 8);

    file.seek(SeekFrom::Start(0))?;
    let mut content = String::new();
    file.read_to_string(&mut content)?;
    assert_eq!(content, "XXXXabcdefgh");
    Ok(())
}

#[test_log::test]
fn test_readv_single_buffer() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"hello world")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let buffers = [Cursor::new(vec![0u8; 32].into_stable_raw_slice())];

    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        0,
        using_buf_mut_vectored::<1, _>(buffers)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let result = read.as_mut().take_result()?;
    assert_eq!(result[0].as_ref(), b"hello world");
    Ok(())
}

#[test_log::test]
fn test_readv_multi_buffer() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"abcdefghijklmnop")?; // 16 bytes
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    // Two buffers: first gets 8 bytes, second gets 8 bytes
    let buffers = [
        Cursor::new(vec![0u8; 8].into_stable_raw_slice()),
        Cursor::new(vec![0u8; 8].into_stable_raw_slice()),
    ];

    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        0,
        using_buf_mut_vectored::<2, _>(buffers)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let result = read.as_mut().take_result()?;
    assert_eq!(result[0].as_ref(), b"abcdefgh");
    assert_eq!(result[1].as_ref(), b"ijklmnop");
    Ok(())
}

#[test_log::test]
fn test_readv_partial_fill() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"short")?; // 5 bytes, less than first buffer capacity
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let buffers = [
        Cursor::new(vec![0u8; 16].into_stable_raw_slice()),
        Cursor::new(vec![0u8; 16].into_stable_raw_slice()),
    ];

    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        0,
        using_buf_mut_vectored::<2, _>(buffers)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let result = read.as_mut().take_result()?;
    assert_eq!(result[0].as_ref(), b"short");
    assert!(!result[1].has_remaining()); // second buffer untouched
    Ok(())
}

#[test_log::test]
fn test_readv_at_offset() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile()?;
    file.write_all(b"____abcdefgh")?; // 12 bytes, read from offset 4
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let buffers = [
        Cursor::new(vec![0u8; 4].into_stable_raw_slice()),
        Cursor::new(vec![0u8; 4].into_stable_raw_slice()),
    ];

    let mut read = pin!(CheckedOpWrapper::new(Read::new(
        fd,
        4,
        using_buf_mut_vectored::<2, _>(buffers)
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            read.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;

    let result = read.as_mut().take_result()?;
    assert_eq!(result[0].as_ref(), b"abcd");
    assert_eq!(result[1].as_ref(), b"efgh");
    Ok(())
}
