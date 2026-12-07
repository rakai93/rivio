use std::{io::Write, num::NonZeroUsize};

use bytes::Buf;
use error_stack::ResultExt;
use futures_util::{StreamExt, TryStreamExt, stream::FusedStream};
use rivio::try_join;
use tempfile::tempdir;

use rivio::{
    Error, Result,
    executor::Executor,
    fs::{DioFile, DioFileStream},
    io::AsyncWrite,
    memory::io::using_io_buffer_write,
};

// Intentionally use values that are not nice

const DATA_SIZE: usize = 10 * 1028;
const CHUNK_SIZE: usize = 4000;

#[rstest::rstest]
#[case::no_read_aheads(1)]
#[case::with_read_aheads(4)]
#[test_log::test]
fn test_consume_stream(#[case] num_read_aheads: usize) -> Result<()> {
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
        let (mut stream, output_file) = try_join! {
            async {
                let input_file = DioFile::open(input_path).await?;
                DioFileStream::new(input_file, CHUNK_SIZE, NonZeroUsize::new(num_read_aheads).unwrap()).await
            },
            DioFile::create(&output_path)
        }?;

        let logical_block_size = stream.file_ref().device().logical_block_size.get();
        let mut len = 0;
        let mut last_terminated = stream.is_terminated();
        while let Some(buffer) = stream.try_next().await? {
            assert!(!last_terminated, "stream was terminated but got more items");

            let last_buffer_seen = len % logical_block_size as u64 != 0;
            let buffer_len = buffer.remaining();
            assert!(
                !(buffer_len % logical_block_size != 0 && last_buffer_seen),
                "stream yielded more than one partially filled buffer"
            );

            output_file.write(len, using_io_buffer_write(buffer)).await?;
            len += buffer_len as u64;
            last_terminated = stream.is_terminated();
        }
        assert!(last_terminated);

        output_file.ftruncate(len).await
    })??;

    let bytes = std::fs::read(output_path).change_context(Error::IO)?;
    assert_eq!(bytes, vec![b'a'; DATA_SIZE]);

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_error() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    // No read permissions
    let file = DioFile::options()
        .write(true)
        .append(true)
        .open_dio(path)
        .await?;
    let mut stream = DioFileStream::new(file, CHUNK_SIZE, NonZeroUsize::new(1).unwrap()).await?;

    let err = stream
        .next()
        .await
        .expect("expected an error item")
        .expect_err("expected an error");
    assert!(err.contains::<std::io::Error>());

    Result::Ok(())
}
