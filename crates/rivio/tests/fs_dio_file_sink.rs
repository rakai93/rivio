use std::{io::Write, num::NonZeroUsize};

use bytes::{Buf, BufMut};
use error_stack::ResultExt;
use futures_util::{SinkExt, future::poll_fn};
use rivio::try_join;
use rivio::uring::op::FallocateMode;
use tempfile::tempdir;

use rivio::{
    Error, Result,
    executor::Executor,
    fs::{DioFile, DioFileSink},
    io::AsyncRead,
    memory::io::using_io_buffer_read,
};

// Intentionally use values that are not nice

const DATA_SIZE: usize = 10 * 1028;
const CHUNK_SIZE: usize = 4000;

#[rstest::rstest]
#[case::no_write_behinds(1)]
#[case::with_write_behinds(4)]
#[test_log::test]
fn test_feed_into_sink(#[case] num_write_behinds: usize) -> Result<()> {
    let dir = tempdir().change_context(Error::IO)?;
    let mut input_file = tempfile::NamedTempFile::new_in(dir.path()).change_context(Error::IO)?;
    input_file
        .write_all(&vec![b'a'; DATA_SIZE])
        .change_context(Error::IO)?;
    input_file.flush().change_context(Error::IO)?;
    let input_path = input_file.path();
    let output_path = dir.path().join("output");

    let executor = Executor::new()?;
    executor.block_on(async {
        let (input_file, mut sink) = try_join! {
            DioFile::open(input_path),
            async {
                let output_file = DioFile::create(&output_path).await?;
                Ok(DioFileSink::new(output_file, NonZeroUsize::new(num_write_behinds).unwrap()))
            },
        }?;
        sink.file_ref()
            .fallocate(FallocateMode::default(), 0, DATA_SIZE as u64)
            .await?;

        let mut offset = 0;
        while offset < DATA_SIZE as u64 {
            let buffer = sink.file_ref().alloc_dio_buffer(CHUNK_SIZE);
            let (buffer, ()) = try_join! {
                input_file.read(offset, using_io_buffer_read(buffer)),
                // Do not use SinkExt::send because it always waits
                // until the sink is flushed.
                poll_fn(|cx| sink.poll_ready_unpin(cx))
            }?;
            let buffer_len = buffer.remaining();
            sink.start_send_unpin(buffer)?;
            offset += buffer_len as u64;
        }
        sink.close().await
    })??;

    let bytes = std::fs::read(output_path).change_context(Error::IO)?;
    assert_eq!(bytes, vec![b'a'; DATA_SIZE]);
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_invalid_write() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    let file = DioFile::create(path).await?;
    let mut sink = DioFileSink::new(file, NonZeroUsize::new(1).unwrap());

    let mut buffer = sink.file_ref().alloc_dio_buffer(3);
    buffer.put(&b"foo"[..]);
    sink.send(buffer).await?;

    let mut buffer = sink.file_ref().alloc_dio_buffer(3);
    buffer.put(&b"foo"[..]);
    let err = sink.send(buffer).await.expect_err("expected an error");
    assert_eq!(err.current_context(), &Error::InvalidWrite);

    Result::Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_error() -> Result<()> {
    let file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    let path = file.path();

    // No write permissions
    let file = DioFile::open(path).await?;
    let mut sink = DioFileSink::new(file, NonZeroUsize::new(1).unwrap());

    let mut buffer = sink.file_ref().alloc_dio_buffer(3);
    buffer.put(&b"foo"[..]);
    let err = sink.send(buffer).await.expect_err("expected an error");
    assert!(err.contains::<std::io::Error>());

    Result::Ok(())
}
