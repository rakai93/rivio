use std::{num::NonZeroUsize, path::PathBuf, time::Duration};

use clap::Parser;
use futures_util::StreamExt;
use mimalloc::MiMalloc;
use rivio::uring::op::{FallocateMode, FsyncFlags, StatxFlags, StatxMask};
use rivio::{
    executor::ExecutorBuilder,
    fs::{DioFile, DioFileSink, DioFileStream, File, OpenOptions},
    io::{AsyncRead, AsyncWrite},
    memory::io::{IoBuffer, using_io_buffer_read, using_io_buffer_write},
    try_join,
};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Simple re-implementation of ``cp`` using rivio
#[derive(clap::Parser)]
#[command(version, about)]
struct Args {
    /// If given, I/O memory will be pre-allocated and pre-registered with the kernel
    #[arg(long)]
    io_memory: Option<usize>,

    /// Enable SQPOLL mode for io_uring kernel-side submission polling
    #[arg(long, default_value_t = false)]
    sqpoll: bool,

    /// SQPOLL idle timeout in milliseconds (kernel poll thread sleeps after this)
    #[arg(long, default_value_t = 1000)]
    sqpoll_idle: u64,

    /// If set, files are opened in direct I/O mode
    #[arg(long, default_value_t = false)]
    direct_io: bool,

    /// If set, performs multiple concurrent read and write operations in direct I/O mode
    #[arg(long, default_value_t = 1)]
    direct_io_concurrency: usize,

    /// The chunk size to use when copying data
    #[arg(long, default_value_t = 2 * 1024 * 1024)]
    chunk_size: usize,

    /// The input file to read
    input: PathBuf,

    /// The output file to write
    output: PathBuf,
}

fn before(builder: &mut ExecutorBuilder) -> Args {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    if let Some(io_memory) = args.io_memory {
        builder.io_memory(io_memory);
    }
    if args.sqpoll {
        builder.sqpoll(&rivio_uring::Sqpoll::new(Duration::from_millis(
            args.sqpoll_idle,
        )));
    }
    args
}

#[rivio::main(before = before)]
async fn main(args: Args) -> rivio::Result<()> {
    cp(args).await
}

async fn cp(args: Args) -> rivio::Result<()> {
    if args.direct_io {
        let (source, target) = try_join!(
            OpenOptions::for_reading().open_dio(args.input),
            OpenOptions::for_creating().open_dio(args.output),
        )?;
        fallocate(&source, &target).await?;

        if args.direct_io_concurrency > 1 {
            cp_dio_stream_sink(source, target, args.direct_io_concurrency, args.chunk_size).await?;
        } else {
            // TODO: combine alignment of source and target
            let buffer = source.alloc_dio_buffer(args.chunk_size);
            let len = cp_files(&source, &target, buffer).await?;

            // Important for direct I/O: truncate file afterwards
            target.fsync(FsyncFlags::DATA_SYNC, ..).await?;
            target.ftruncate(len).await?;

            try_join!(source.close(), target.close())?;
        };
    } else {
        let (source, target) = try_join!(
            OpenOptions::for_reading().open(args.input),
            OpenOptions::for_creating().open(args.output),
        )?;
        fallocate(&source, &target).await?;
        let buffer = source.alloc_io_buffer(args.chunk_size);
        cp_files(&source, &target, buffer).await?;

        try_join!(source.close(), target.close())?;
    }
    Ok(())
}

async fn fallocate(source: &File, target: &File) -> rivio::Result<()> {
    let statx = source
        .statx(StatxFlags::default(), StatxMask::default())
        .await?;
    target
        .fallocate(FallocateMode::default(), 0, statx.size())
        .await
}

async fn cp_files(source: &File, target: &File, mut buffer: IoBuffer) -> rivio::Result<u64> {
    let mut offset = 0;

    loop {
        buffer = source.read(offset, using_io_buffer_read(buffer)).await?;
        let len = buffer.as_ref().len();
        if len == 0 {
            return Ok(offset);
        }

        (buffer, _) = target.write(offset, using_io_buffer_write(buffer)).await?;
        assert!(buffer.as_ref().is_empty());
        offset += len as u64;
        buffer.reset();
    }
}

async fn cp_dio_stream_sink(
    source: DioFile,
    target: DioFile,
    concurrency: usize,
    chunk_size: usize,
) -> rivio::Result<()> {
    let max_ops = NonZeroUsize::new(concurrency / 2).unwrap();
    let mut stream = DioFileStream::new(source, chunk_size, max_ops).await?;
    let mut sink = DioFileSink::new(target, max_ops);

    (&mut stream).forward(&mut sink).await?;
    stream.into_file().close().await
}
