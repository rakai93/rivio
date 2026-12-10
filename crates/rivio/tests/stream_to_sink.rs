use std::num::NonZeroUsize;

use error_stack::ResultExt;
use futures_util::StreamExt;
use rivio::try_join;
use rivio::uring::op::{FallocateMode, StatxFlags, StatxMask};
use rivio::{
    Error, Result,
    fs::{DioFile, DioFileSink, DioFileStream},
};
use tempfile::tempdir;

const MIB: usize = 1024 * 1024;
const CHUNK_SIZE: usize = 2 * MIB;

#[rivio::test(io_memory = 4194304, test = test_log::test)]
async fn test_forward_stream_to_sink() -> Result<()> {
    let tempdir = tempdir().change_context(Error::IO)?;
    let input_path = tempdir.path().join("input");
    let output_path = tempdir.path().join("output");

    let status = std::process::Command::new("sh")
        .args([
            "-c",
            &format!("head -c 1G /dev/urandom > {}", input_path.to_str().unwrap()),
        ])
        .spawn()
        .expect("failed to spawn sh")
        .wait()
        .unwrap();
    assert!(status.success(), "failed to generate a 1G random file");

    let ((stream, file_size), sink) = try_join! {
        async {
            let input = DioFile::open(&input_path).await?;
            let statx = input.statx(StatxFlags::default(), StatxMask::SIZE).await?;
            let stream = DioFileStream::new(input, CHUNK_SIZE, NonZeroUsize::new(16).unwrap()).await?;
            Ok((stream, statx.size()))
        },
        async {
            let output = DioFile::create(&output_path).await?;
            rivio::Result::Ok(DioFileSink::new(output, NonZeroUsize::new(16).unwrap()))
        }
    }?;

    sink.file_ref()
        .fallocate(FallocateMode::default(), 0, file_size)
        .await?;
    stream.forward(sink).await?;

    let status = std::process::Command::new("diff")
        .args([input_path.to_str().unwrap(), output_path.to_str().unwrap()])
        .spawn()
        .expect("failed to spawn diff")
        .wait()
        .unwrap();
    assert!(status.success(), "files differ");

    Ok(())
}
