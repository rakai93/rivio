use std::{num::NonZeroUsize, path::PathBuf, time::Duration};

use clap::{CommandFactory, Parser, error::ErrorKind};
use futures_util::StreamExt;
use mimalloc::MiMalloc;
use rivio::{
    executor::ExecutorBuilder,
    fs::{DioFile, DioFileStream, File},
    io::AsyncRead,
    memory::io::{IoBuffer, using_io_buffer_read},
    stdio,
};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Simple re-implementation of ``cat`` using rivio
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

    /// If set, uses a DioFileStream with concurrent read-ahead (implies --direct-io)
    #[arg(long)]
    stream: bool,

    /// Number of concurrent read-ahead operations when using --stream
    #[arg(long, default_value_t = 4)]
    read_ahead: usize,

    /// The chunk size to use when reading the file(s)
    #[arg(long, default_value_t = 2 * 1024 * 1024)]
    chunk_size: usize,

    /// The input file(s) to read, defaults to stdin
    file: Option<Vec<PathBuf>>,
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
    cat(args).await
}

async fn cat(args: Args) -> rivio::Result<()> {
    let path = match args.file.as_deref() {
        Some([file]) => file.as_path(),
        Some(_) => exit_with_reason(
            ErrorKind::InvalidValue,
            "only a single file is currently supported",
        ),
        None => {
            let input = stdio::stdin();
            let buffer = rivio::alloc_io_buffer(args.chunk_size);
            return cat_reader(&input, buffer).await;
        }
    };

    if args.stream {
        let file = DioFile::open(path).await?;
        let max_read_aheads = NonZeroUsize::new(args.read_ahead)
            .unwrap_or_else(|| exit_with_reason(ErrorKind::InvalidValue, "read-ahead must be > 0"));
        cat_stream(DioFileStream::new(file, args.chunk_size, max_read_aheads).await?).await
    } else if args.direct_io {
        let file = DioFile::open(path).await?;
        let buffer = file.alloc_dio_buffer(args.chunk_size);
        cat_reader(&file, buffer).await?;
        file.close().await
    } else {
        let file = File::open(path).await?;
        let buffer = file.alloc_io_buffer(args.chunk_size);
        cat_reader(&file, buffer).await?;
        file.close().await
    }
}

async fn cat_reader(file: &impl AsyncRead, mut buffer: IoBuffer) -> rivio::Result<()> {
    let mut offset = 0;
    loop {
        buffer = file.read(offset, using_io_buffer_read(buffer)).await?;
        if buffer.as_ref().is_empty() {
            return Ok(());
        }

        let slice = buffer.as_ref();
        print!("{}", String::from_utf8_lossy(slice));
        offset += slice.len() as u64;

        buffer.reset();
    }
}

async fn cat_stream(mut stream: DioFileStream) -> rivio::Result<()> {
    while let Some(result) = stream.next().await {
        let buffer = result?;
        let slice = buffer.as_ref();
        if slice.is_empty() {
            break;
        }
        print!("{}", String::from_utf8_lossy(slice));
    }
    stream.into_file().close().await
}

fn exit_with_reason(kind: ErrorKind, message: &str) -> ! {
    Args::command().error(kind, message).exit();
}
