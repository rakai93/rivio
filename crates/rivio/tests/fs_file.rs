use std::{io::Write, os::unix::fs::MetadataExt};

use bytes::BufMut;
use error_stack::ResultExt;
#[cfg(kernel_6_1)]
use futures_util::TryStreamExt;
#[cfg(kernel_6_1)]
use rivio::uring::op::using_group;
use rivio::uring::op::{
    FallocateMode, FsyncFlags, OpenMode, StatxFlags, StatxMask, using_buf, using_buf_mut,
};
use rstest::rstest;

use rivio::{
    Error, Result,
    executor::Executor,
    fs::{File, OpenFlags, OpenOptions},
    io::{AsyncRead, AsyncWrite},
    memory::io::using_io_buffer_read,
    prelude::Cursor,
};

#[rivio::test(test = test_log::test)]
async fn test_open_options_open() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let options = OpenOptions::for_reading();
    let file = options.open(path).await?;
    let content = file
        .read(0, using_io_buffer_read(file.alloc_io_buffer(8)))
        .await?;
    assert!(content.as_ref().is_empty());
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_open_options_open_dio() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let options = OpenOptions::for_reading();
    let file = options.open_dio(path).await?;
    let content = file
        .read(0, using_io_buffer_read(file.alloc_io_buffer(8)))
        .await?;
    assert!(content.as_ref().is_empty());
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_open_options_create() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let options = OpenOptions::for_creating();
    let file = options.open(&path).await?;
    file.close().await?;

    assert!(path.exists());
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_open_options_create_dio() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let options = OpenOptions::for_creating();
    let file = options.open_dio(&path).await?;
    file.close().await?;

    assert!(path.exists());
    Ok(())
}

#[test_log::test]
fn test_open_options_mode() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let executor = Executor::new()?;
    let expected_mode = OpenMode::DEFAULT | OpenMode::USER_EXECUTE;

    let statx = executor.block_on(async {
        let options = OpenOptions::for_creating().mode(expected_mode);
        let file = options.open(path).await?;
        file.statx(StatxFlags::default(), StatxMask::MODE).await
    })??;

    assert_eq!(statx.mode(), expected_mode);
    Ok(())
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_open_read(#[case] promote: bool) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut file = File::open(path).await?;
        if promote {
            file.promote_to_fixed()?;
        }
        let buffer = file
            .read(0, using_buf_mut(Cursor::new(vec![0u8; 16])))
            .await?;
        assert_eq!(buffer.as_ref(), b"foo");
        file.close().await
    })??;
    Ok(())
}

#[cfg(kernel_6_1)]
#[rivio::test(test = test_log::test)]
async fn test_open_read_many() -> Result<()> {
    let (reader, mut writer) = os_pipe::pipe().change_context(Error::IO)?;
    let reader_raw_fd = std::os::fd::IntoRawFd::into_raw_fd(reader);
    writer.write_all(b"foobarbaz").change_context(Error::IO)?;
    drop(writer);

    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(12, 3);
    rivio::await_group_ready(&group).await;

    // SAFETY: `reader_raw_fd` is a valid file descriptor of the reader end
    let file = unsafe { File::from_raw_fd(reader_raw_fd) };
    let bytes = file
        .read_many(0, using_group(&group))
        .try_fold(vec![], |mut vec, buffer| async move {
            vec.extend_from_slice(buffer.as_ref());
            Ok(vec)
        })
        .await?;
    assert_eq!(bytes, b"foobarbaz");

    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_open_error() -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let error = File::open(path).await.expect_err("expected an error");
    assert!(error.contains::<std::io::Error>());
    Ok(())
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_create_write(#[case] promote: bool) -> Result<()> {
    let dir = tempfile::tempdir().change_context(Error::IO)?;
    let path = dir.path().join("file");

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut file = File::create(&path).await?;
        if promote {
            file.promote_to_fixed()?;
        }
        file.write(0, using_buf(&b"foo"[..])).await?;
        file.close().await
    })??;

    assert!(path.exists());
    let bytes = std::fs::read(path).change_context(Error::IO)?;
    assert_eq!(bytes, b"foo");
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_options() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let file = File::options().read(true).open(path).await?;
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_flags() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let file = File::options()
        .read(true)
        .add_custom_flags(OpenFlags::CLOSE_ON_EXIT)
        .open(path)
        .await?;
    assert_eq!(
        file.flags(),
        OpenFlags::READ_ONLY | OpenFlags::CLOSE_ON_EXIT
    );
    file.close().await
}

#[rivio::test(test = test_log::test)]
async fn test_statx() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    let file = File::open(path).await?;
    let statx = file.statx(StatxFlags::default(), StatxMask::SIZE).await?;
    assert_eq!(statx.size(), 3);
    file.close().await
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_fallocate(#[case] promote: bool) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut file = File::options().write(true).append(true).open(path).await?;
        if promote {
            file.promote_to_fixed()?;
        }
        file.fallocate(FallocateMode::default(), 3, 5).await?;
        file.close().await
    })??;

    let size = file.as_file().metadata().change_context(Error::IO)?.size();
    assert_eq!(size, 8);

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_ftruncate() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foobar").change_context(Error::IO)?;
    let path = file.path();

    let file = File::options().write(true).append(true).open(path).await?;
    file.ftruncate(3).await?;
    file.close().await?;

    let bytes = std::fs::read(path).change_context(Error::IO)?;
    assert_eq!(bytes, b"foo");

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_ftruncate_error() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foobar").change_context(Error::IO)?;
    let path = file.path();

    let file = File::open(path).await?;
    let err = file.ftruncate(3).await.expect_err("expected an error");
    assert!(err.contains::<std::io::Error>());
    file.close().await
}

#[rstest]
#[case::raw(false)]
#[case::fixed(true)]
#[test_log::test]
fn test_fsync(#[case] promote: bool) -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let executor = Executor::new()?;
    executor.block_on(async {
        let mut file = File::create(path).await?;
        if promote {
            file.promote_to_fixed()?;
        }
        file.write(0, using_buf(&b"foo"[..])).await?;
        file.fsync(FsyncFlags::default(), ..).await?;

        let bytes = std::fs::read(path).change_context(Error::IO)?;
        assert_eq!(bytes, b"foo");

        file.close().await
    })??;

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_alloc_io_buffer() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let file = File::open(path).await?;
    let buffer = file.alloc_io_buffer(16);
    assert_eq!(buffer.remaining_mut(), 16);

    file.close().await
}
