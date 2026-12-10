use std::io::Write;

use bytes::BufMut;
use error_stack::ResultExt;
use rivio::uring::op::{StatxFlags, StatxMask};

use rivio::{
    Error, Result,
    fs::DioFile,
    io::{AsyncRead, AsyncWrite},
    memory::io::{using_io_buffer_read, using_io_buffer_write},
};

#[rivio::test(test = test_log::test)]
async fn test_open_read() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    let file = DioFile::open(path).await?;
    let buffer = file
        .read(0, using_io_buffer_read(file.alloc_dio_buffer(16)))
        .await?;
    assert_eq!(buffer.as_ref(), b"foo");
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_open_error() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let error = DioFile::open(path).await.expect_err("expected an error");
    assert!(error.contains::<std::io::Error>());
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_create_write() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let file = DioFile::create(&path).await?;
    let mut buffer = file.alloc_dio_buffer(16);
    buffer.put(&b"foo"[..]);
    file.write(0, using_io_buffer_write(buffer)).await?;
    file.ftruncate(3).await?;
    file.close().await?;

    assert!(path.exists());
    let bytes = std::fs::read(path).change_context(Error::IO)?;
    assert_eq!(bytes, b"foo");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_options() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let file = DioFile::options().read(true).open_dio(path).await?;
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_device() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path1 = dir.path().join("file1");
    let path2 = dir.path().join("file2");
    std::fs::write(&path2, b"").change_context(Error::IO)?;

    let file1 = DioFile::create(path1).await?;
    let file2 = DioFile::open(path2).await?;
    assert_eq!(file1.device(), file2.device());
    file1.close().await?;
    file2.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_alloc_dio_buffer() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let file = DioFile::open(path).await?;
    let mut buffer = file.alloc_dio_buffer(16);
    let buffer_slice = buffer.chunk_mut();

    let device = file.device();
    assert_eq!(buffer_slice.len() % device.logical_block_size.get(), 0);
    assert_eq!(
        buffer_slice.as_mut_ptr().addr() % device.logical_block_size.get(),
        0
    );

    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_access_via_file_deref() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    let file = DioFile::open(path).await?;
    let statx = file.statx(StatxFlags::default(), StatxMask::SIZE).await?;
    assert_eq!(statx.size(), 3);
    file.close().await
}
