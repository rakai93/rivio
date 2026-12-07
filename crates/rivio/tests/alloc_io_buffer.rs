use std::io::{Read, Write};

use bytes::{Buf, BufMut};
use error_stack::ResultExt;
use rivio::uring::op::using_group;

use rivio::{
    Error, Result,
    executor::Executor,
    fs::File,
    io::{AsyncRead, AsyncWrite},
    memory::io::{IoRequirements, using_io_buffer_read, using_io_buffer_write},
    utils::PowerOfTwo,
};

const SIZE: usize = 16;

#[test_log::test]
fn test_alloc_without_executor() {
    let mut buffer = rivio::alloc_io_buffer(SIZE);
    assert!(!buffer.is_io_memory());

    let chunk = buffer.chunk_mut();
    assert_eq!(chunk.len(), SIZE);
}

#[rivio::test(test = test_log::test)]
async fn test_without_io_memory() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let mut buffer = rivio::alloc_io_buffer(SIZE);
    assert!(!buffer.is_io_memory());

    let chunk = buffer.chunk_mut();
    assert_eq!(chunk.len(), SIZE);

    let file = File::options().read(true).write(true).open(path).await?;
    buffer.put(&b"foo"[..]);
    let (mut buffer, _) = file.write(0, using_io_buffer_write(buffer)).await?;
    buffer.reset();
    let buffer = file.read(0, using_io_buffer_read(buffer)).await?;
    assert_eq!(buffer.as_ref(), b"foo");

    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_without_io_memory_with_requirements() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let requirements = IoRequirements {
        alignment: Some(PowerOfTwo::new(32).unwrap()),
        minimum_write_size: Some(PowerOfTwo::new(SIZE * 2).unwrap()),
    };
    let mut buffer = rivio::alloc_io_buffer_with_requirements(SIZE, requirements);
    assert!(!buffer.is_io_memory());

    let chunk = buffer.chunk_mut();
    assert!(chunk.as_mut_ptr().addr().is_multiple_of(32));
    assert_eq!(chunk.len(), SIZE * 2);

    let file = File::options().read(true).write(true).open(path).await?;
    buffer.put(&b"foo"[..]);
    let (mut buffer, _) = file.write(0, using_io_buffer_write(buffer)).await?;
    file.ftruncate(3).await?;

    buffer.reset();
    let buffer = file.read(0, using_io_buffer_read(buffer)).await?;
    assert_eq!(buffer.as_ref(), b"foo");

    file.close().await
}

#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_with_io_memory() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let mut buffer = rivio::alloc_io_buffer(SIZE);
    assert!(buffer.is_io_memory());

    let chunk = buffer.chunk_mut();
    assert_eq!(chunk.len(), SIZE);

    let file = File::options().read(true).write(true).open(path).await?;
    buffer.put(&b"foo"[..]);
    let (mut buffer, _) = file.write(0, using_io_buffer_write(buffer)).await?;
    buffer.reset();
    let buffer = file.read(0, using_io_buffer_read(buffer)).await?;
    assert_eq!(buffer.as_ref(), b"foo");

    file.close().await
}

#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_with_io_memory_with_requirements() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let requirements = IoRequirements {
        alignment: Some(PowerOfTwo::new(32).unwrap()),
        minimum_write_size: Some(PowerOfTwo::new(SIZE * 2).unwrap()),
    };
    let mut buffer = rivio::alloc_io_buffer_with_requirements(SIZE, requirements);
    assert!(buffer.is_io_memory());

    let chunk = buffer.chunk_mut();
    assert!(chunk.as_mut_ptr().addr().is_multiple_of(32));
    assert_eq!(chunk.len(), SIZE * 2);

    let file = File::options().read(true).write(true).open(path).await?;
    buffer.put(&b"foo"[..]);
    let (mut buffer, _) = file.write(0, using_io_buffer_write(buffer)).await?;
    file.ftruncate(3).await?;

    buffer.reset();
    let buffer = file.read(0, using_io_buffer_read(buffer)).await?;
    assert_eq!(buffer.as_ref(), b"foo");

    file.close().await
}

#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_fallback_to_heap() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let requirements = IoRequirements {
        alignment: Some(PowerOfTwo::new(2048).unwrap()),
        ..Default::default()
    };
    let buffer1 = rivio::alloc_io_buffer_with_requirements(SIZE, requirements);
    assert!(buffer1.is_io_memory());

    let mut buffer2 = rivio::alloc_io_buffer_with_requirements(SIZE, requirements);
    assert!(!buffer2.is_io_memory());

    let chunk = buffer2.chunk_mut();
    assert_eq!(chunk.len(), SIZE);

    let file = File::options().read(true).write(true).open(path).await?;
    buffer2.put(&b"foo"[..]);
    let (mut buffer2, _) = file.write(0, using_io_buffer_write(buffer2)).await?;
    buffer2.reset();
    let buffer2 = file.read(0, using_io_buffer_read(buffer2)).await?;
    assert_eq!(buffer2.as_ref(), b"foo");

    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_clear_without_io_memory() -> Result<()> {
    let mut buffer = rivio::alloc_io_buffer(SIZE);
    assert!(!buffer.has_remaining());
    let chunk = buffer.chunk_mut();
    let first_chunk_addr = chunk.as_mut_ptr().addr();
    assert_eq!(chunk.len(), SIZE);
    buffer.put(&b"foo"[..]);
    assert_eq!(buffer.chunk_mut().len(), SIZE - 3);

    assert!(buffer.has_remaining());
    buffer.reset();
    let chunk = buffer.chunk_mut();
    assert_eq!(chunk.as_mut_ptr().addr(), first_chunk_addr);
    assert_eq!(chunk.len(), SIZE);
    Ok(())
}

#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_clear_with_io_memory() -> Result<()> {
    let mut buffer = rivio::alloc_io_buffer(SIZE);
    assert!(!buffer.has_remaining());
    let chunk = buffer.chunk_mut();
    let first_chunk_addr = chunk.as_mut_ptr().addr();
    assert_eq!(chunk.len(), SIZE);
    buffer.put(&b"foo"[..]);
    assert_eq!(buffer.chunk_mut().len(), SIZE - 3);

    assert!(buffer.has_remaining());
    buffer.reset();
    let chunk = buffer.chunk_mut();
    assert_eq!(chunk.as_mut_ptr().addr(), first_chunk_addr);
    assert_eq!(chunk.len(), SIZE);
    Ok(())
}

#[test_log::test]
fn test_read_provided_write_fixed() -> Result<()> {
    let mut file1 = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file1.write_all(b"foobar").change_context(Error::IO)?;
    file1.flush().change_context(Error::IO)?;
    let (file1, _tempfile1) = file1.into_parts();
    let raw_fd1 = std::os::fd::IntoRawFd::into_raw_fd(file1);

    let mut file2 = tempfile::NamedTempFile::new().change_context(Error::IO)?;

    let executor = Executor::builder().io_memory(4096).build()?;
    executor.block_on(async {
        let group = executor.provided_buffer_groups_mut().alloc_group(64, 64);

        // SAFETY: The file descriptor was created from a file
        let file1 = unsafe { File::from_raw_fd(raw_fd1) };
        let file2 = File::create(file2.path()).await?;

        let buffer = file1.read(0, using_group(&group)).await?;
        assert!(buffer.is_io_memory());
        file2.write(0, using_io_buffer_write(buffer)).await?;
        file2.close().await?;

        Result::Ok(())
    })??;

    let mut buf = vec![];
    file2.read_to_end(&mut buf).change_context(Error::IO)?;
    assert_eq!(buf, b"foobar");

    Ok(())
}
