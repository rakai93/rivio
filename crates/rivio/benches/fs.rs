use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::{
    cell::RefCell,
    hint::black_box,
    io::{Read, Seek, SeekFrom, Write},
    num::NonZeroUsize,
    rc::Rc,
    time::Duration,
};

use bytes::BufMut;
use criterion::{
    Criterion, Throughput, async_executor::AsyncExecutor, criterion_group, criterion_main,
};
use futures_util::{SinkExt, TryStreamExt};
use rand::{RngExt, SeedableRng};
use rivio::uring::op::FsyncFlags;
use rivio::{
    fs::{DioFile, DioFileSink, DioFileStream, File},
    io::{AsyncRead, AsyncWrite},
    memory::io::{using_io_buffer_read, using_io_buffer_write},
};

mod utils;

const FILE_SIZE: usize = 8 * 1024 * 1024;
const BUFFER_SIZE: usize = 64 * 1024;
const READ_AHEADS: usize = 16;
const WRITE_BEHINDS: usize = 16;

fn sequential_read(c: &mut Criterion) {
    let file = utils::create_temp_file("8M");
    let path = file.path();

    let mut group = c.benchmark_group("sequential_read");
    group.throughput(Throughput::Bytes(FILE_SIZE as u64));

    // Buffered I/O

    group.bench_function("buffered_io", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = executor
            .block_on(async { File::open(path).await })
            .expect("failed to open file");

        b.to_async(executor).iter(|| async {
            let mut buffer = file.alloc_io_buffer(BUFFER_SIZE);
            let mut offset = 0;
            loop {
                buffer = file
                    .read(offset, black_box(using_io_buffer_read(buffer)))
                    .await
                    .expect("failed to read");
                let len = black_box(buffer.as_ref()).len();
                if len == 0 {
                    break;
                }
                offset += len as u64;
                buffer.reset();
            }
        });
    });

    // Direct I/O

    group.bench_function("direct_io", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = executor
            .block_on(async { DioFile::open(path).await })
            .expect("failed to open file");

        b.to_async(executor).iter(|| async {
            let mut buffer = file.alloc_dio_buffer(BUFFER_SIZE);
            assert_eq!(buffer.remaining_mut(), BUFFER_SIZE);
            let mut offset = 0;
            loop {
                buffer = file
                    .read(offset, black_box(using_io_buffer_read(buffer)))
                    .await
                    .expect("failed to read");
                let len = black_box(buffer.as_ref()).len();
                if len == 0 {
                    break;
                }
                offset += len as u64;
                buffer.reset();
            }
        });
    });

    // Direct I/O stream with read ahead

    group.bench_function("direct_io_stream", |b| {
        let executor = utils::RivioAsyncExecutor::new();

        b.to_async(executor).iter(|| async {
            let file = DioFile::open(path).await.expect("failed to open file");
            let mut stream =
                DioFileStream::new(file, BUFFER_SIZE, NonZeroUsize::new(READ_AHEADS).unwrap())
                    .await
                    .expect("failed to create stream");
            while let Some(buffer) = stream
                .try_next()
                .await
                .expect("failed to retrieve next item")
            {
                black_box(buffer);
            }
        });
    });

    // Direct I/O stream with read ahead (SQPOLL)

    group.bench_function("direct_io_stream_sqpoll", |b| {
        let executor = utils::RivioAsyncExecutor::new_with_sqpoll();

        b.to_async(executor).iter(|| async {
            let file = DioFile::open(path).await.expect("failed to open file");
            let mut stream =
                DioFileStream::new(file, BUFFER_SIZE, NonZeroUsize::new(READ_AHEADS).unwrap())
                    .await
                    .expect("failed to create stream");
            while let Some(buffer) = stream
                .try_next()
                .await
                .expect("failed to retrieve next item")
            {
                black_box(buffer);
            }
        });
    });

    // Std I/O

    group.bench_function("std_io", |b| {
        let mut file = std::fs::File::open(path).expect("failed to open file");

        b.iter(|| {
            // Ideally this would be done upfront
            file.seek(SeekFrom::Start(0))
                .expect("failed to seek to start");

            let mut buffer = vec![0; BUFFER_SIZE];
            loop {
                let len = file.read(black_box(&mut buffer)).expect("failed to read");
                black_box(&buffer[..len]);
                if len == 0 {
                    break;
                }
            }
        });
    });

    // Tokio

    group.bench_function("tokio", |b| {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let executor = utils::TokioAsyncExecutor::new();
        let file = executor
            .block_on(async { tokio::fs::File::open(path).await })
            .expect("failed to open file");
        let file = RefCell::new(file);

        #[allow(clippy::await_holding_refcell_ref)]
        b.to_async(executor).iter(|| async {
            let mut buffer = vec![0; BUFFER_SIZE];
            let mut file = file.borrow_mut();
            // Ideally this would be done upfront
            file.seek(SeekFrom::Start(0))
                .await
                .expect("failed to seek to start");

            loop {
                let len = file
                    .read(black_box(&mut buffer))
                    .await
                    .expect("failed to read");
                black_box(&buffer[..len]);
                if len == 0 {
                    break;
                }
            }
        });
    });
}

fn sequential_write(c: &mut Criterion) {
    let file = tempfile::NamedTempFile::new().expect("failed to create temporary file");
    let path = file.path();

    let mut group = c.benchmark_group("sequential_write");
    group.throughput(Throughput::Bytes(FILE_SIZE as u64));

    // Buffered I/O

    group.bench_function("buffered_io", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = executor
            .block_on(async { File::create(path).await })
            .expect("failed to open file");

        b.to_async(executor).iter(|| async {
            let mut buffer = file.alloc_io_buffer(BUFFER_SIZE);
            let mut offset = 0;
            let mut written;
            loop {
                buffer.put_bytes(0, BUFFER_SIZE);
                (buffer, written) = file
                    .write(offset, black_box(using_io_buffer_write(buffer)))
                    .await
                    .expect("failed to write");
                assert_eq!(written, BUFFER_SIZE as u64);
                if offset == FILE_SIZE as u64 {
                    break;
                }
                offset += BUFFER_SIZE as u64;
                buffer.reset();
            }
            file.fsync(FsyncFlags::DATA_SYNC, ..)
                .await
                .expect("failed to flush");
        });
    });

    // Direct I/O

    group.bench_function("direct_io", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = executor
            .block_on(async { DioFile::create(path).await })
            .expect("failed to open file");

        b.to_async(executor).iter(|| async {
            let mut buffer = file.alloc_dio_buffer(BUFFER_SIZE);
            assert_eq!(buffer.remaining_mut(), BUFFER_SIZE);
            let mut offset = 0;
            let mut written;
            loop {
                buffer.put_bytes(0, BUFFER_SIZE);
                (buffer, written) = file
                    .write(offset, black_box(using_io_buffer_write(buffer)))
                    .await
                    .expect("failed to write");
                assert_eq!(written, BUFFER_SIZE as u64);
                if offset == FILE_SIZE as u64 {
                    break;
                }
                offset += BUFFER_SIZE as u64;
                buffer.reset();
            }
            file.fsync(FsyncFlags::DATA_SYNC, ..)
                .await
                .expect("failed to flush");
        });
    });

    // Direct I/O sink with write behind

    group.bench_function("direct_io_sink", |b| {
        let executor = utils::RivioAsyncExecutor::new();

        b.to_async(executor).iter(|| async {
            let file = DioFile::create(path).await.expect("failed to create file");
            let num_buffers = FILE_SIZE / BUFFER_SIZE;
            let buffers: Vec<_> = (0..num_buffers)
                .map(|_| {
                    let mut buffer = file.alloc_dio_buffer(BUFFER_SIZE);
                    buffer.put_bytes(0, BUFFER_SIZE);
                    Ok(black_box(buffer))
                })
                .collect();
            let mut sink = DioFileSink::new(file, NonZeroUsize::new(WRITE_BEHINDS).unwrap());
            sink.send_all(&mut futures_util::stream::iter(buffers))
                .await
                .expect("failed to send all buffers");
        });
    });

    // Direct I/O sink with write behind (SQPOLL)

    group.bench_function("direct_io_sink_sqpoll", |b| {
        let executor = utils::RivioAsyncExecutor::new_with_sqpoll();

        b.to_async(executor).iter(|| async {
            let file = DioFile::create(path).await.expect("failed to create file");
            let num_buffers = FILE_SIZE / BUFFER_SIZE;
            let buffers: Vec<_> = (0..num_buffers)
                .map(|_| {
                    let mut buffer = file.alloc_dio_buffer(BUFFER_SIZE);
                    buffer.put_bytes(0, BUFFER_SIZE);
                    Ok(black_box(buffer))
                })
                .collect();
            let mut sink = DioFileSink::new(file, NonZeroUsize::new(WRITE_BEHINDS).unwrap());
            sink.send_all(&mut futures_util::stream::iter(buffers))
                .await
                .expect("failed to send all buffers");
        });
    });

    // Std I/O

    group.bench_function("std_io", |b| {
        let mut file = std::fs::File::create(path).expect("failed to open file");

        b.iter(|| {
            // Ideally this would be done upfront
            file.set_len(0).expect("failed to truncate file");

            let mut buffer = vec![0; BUFFER_SIZE];
            let mut written = 0;
            loop {
                black_box(&mut buffer).fill(0);
                file.write_all(black_box(&buffer)).expect("failed to write");
                written += BUFFER_SIZE;
                if written == FILE_SIZE {
                    break;
                }
            }
            file.flush().expect("failed to flush");
            file.sync_data().expect("failed to flush");
        });
    });

    // Tokio

    group.bench_function("tokio", |b| {
        use tokio::io::AsyncWriteExt;
        let executor = utils::TokioAsyncExecutor::new();
        let file = executor
            .block_on(async { tokio::fs::File::create(path).await })
            .expect("failed to open file");
        let file = RefCell::new(file);

        #[allow(clippy::await_holding_refcell_ref)]
        b.to_async(executor).iter(|| async {
            let mut buffer = vec![0; BUFFER_SIZE];
            let mut file = file.borrow_mut();
            // Ideally this would be done upfront
            file.set_len(0).await.expect("failed to truncate file");

            let mut written = 0;
            loop {
                black_box(&mut buffer).fill(0);
                file.write_all(black_box(&buffer))
                    .await
                    .expect("failed to write");
                written += BUFFER_SIZE;
                if written == FILE_SIZE {
                    break;
                }
            }
            file.flush().await.expect("failed to flush");
            file.sync_data().await.expect("failed to flush");
        });
    });
}

fn random_read(c: &mut Criterion) {
    const NUM_READS: u64 = 256;
    const READ_SIZE: usize = 4096;
    const SEED: u64 = 42;

    let file = utils::create_temp_file("8M");
    let path = file.path();

    // Pre-generate random offsets (page-aligned for fairness).
    let max_offset = (FILE_SIZE - READ_SIZE) / READ_SIZE;
    let offsets: Vec<u64> = {
        let mut rng = rand_chacha::ChaChaRng::seed_from_u64(SEED);
        (0..NUM_READS)
            .map(|_| (rng.random_range(0..=max_offset) * READ_SIZE) as u64)
            .collect()
    };

    let mut group = c.benchmark_group("random_read");
    group.throughput(Throughput::Bytes(NUM_READS * READ_SIZE as u64));

    // rivio (buffered I/O via page cache)

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = executor
            .block_on(async { File::open(path).await })
            .expect("failed to open file");

        b.to_async(executor).iter(|| async {
            for &offset in &offsets {
                let mut buffer = file.alloc_io_buffer(READ_SIZE);
                buffer = file
                    .read(offset, black_box(using_io_buffer_read(buffer)))
                    .await
                    .expect("failed to read");
                black_box(buffer.as_ref());
            }
        });
    });

    // Std I/O

    group.bench_function("std_io", |b| {
        let mut file = std::fs::File::open(path).expect("failed to open file");

        b.iter(|| {
            let mut buffer = vec![0; READ_SIZE];
            for &offset in &offsets {
                file.seek(SeekFrom::Start(offset)).expect("failed to seek");
                file.read_exact(black_box(&mut buffer))
                    .expect("failed to read");
                black_box(&buffer);
            }
        });
    });

    // Tokio

    group.bench_function("tokio", |b| {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let executor = utils::TokioAsyncExecutor::new();
        let file = executor
            .block_on(async { tokio::fs::File::open(path).await })
            .expect("failed to open file");
        let file = RefCell::new(file);

        #[allow(clippy::await_holding_refcell_ref)]
        b.to_async(executor).iter(|| async {
            let mut buffer = vec![0; READ_SIZE];
            let mut file = file.borrow_mut();
            for &offset in &offsets {
                file.seek(SeekFrom::Start(offset))
                    .await
                    .expect("failed to seek");
                file.read_exact(black_box(&mut buffer))
                    .await
                    .expect("failed to read");
                black_box(&buffer);
            }
        });
    });
}

fn concurrent_read(c: &mut Criterion) {
    const CONCURRENCY: usize = 16;
    const READS_PER_TASK: usize = 16;
    const READ_SIZE: usize = 4096;
    const TOTAL_READS: u64 = (CONCURRENCY * READS_PER_TASK) as u64;
    const SEED: u64 = 99;

    let file = utils::create_temp_file("8M");
    let path = file.path();

    // Pre-generate random offsets for each concurrent task.
    let max_offset = (FILE_SIZE - READ_SIZE) / READ_SIZE;
    let all_offsets: Vec<Vec<u64>> = {
        let mut rng = rand_chacha::ChaChaRng::seed_from_u64(SEED);
        (0..CONCURRENCY)
            .map(|_| {
                (0..READS_PER_TASK)
                    .map(|_| (rng.random_range(0..=max_offset) * READ_SIZE) as u64)
                    .collect()
            })
            .collect()
    };

    let mut group = c.benchmark_group("concurrent_read");
    group.throughput(Throughput::Bytes(TOTAL_READS * READ_SIZE as u64));

    // rivio: spawn CONCURRENCY tasks each doing READS_PER_TASK buffered reads

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = Rc::new(
            executor
                .block_on(async { File::open(path).await })
                .expect("failed to open file"),
        );

        b.to_async(executor).iter(|| async {
            let handles: Vec<_> = all_offsets
                .iter()
                .map(|offsets| {
                    let file = file.clone();
                    let offsets = offsets.clone();
                    rivio::spawn(async move {
                        for offset in offsets {
                            let mut buffer = file.alloc_io_buffer(READ_SIZE);
                            buffer = file
                                .read(offset, black_box(using_io_buffer_read(buffer)))
                                .await
                                .expect("failed to read");
                            black_box(buffer.as_ref());
                        }
                    })
                })
                .collect();
            rivio::join_vec(handles).await;
        });
    });

    // tokio: spawn_local CONCURRENCY tasks

    group.bench_function("tokio", |b| {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let executor = utils::TokioAsyncExecutor::new();

        b.to_async(executor).iter(|| async {
            let handles: Vec<_> = all_offsets
                .iter()
                .map(|offsets| {
                    let offsets = offsets.clone();
                    let path = path.to_path_buf();
                    tokio::task::spawn_local(async move {
                        let mut file = tokio::fs::File::open(&path)
                            .await
                            .expect("failed to open file");
                        let mut buffer = vec![0; READ_SIZE];
                        for offset in offsets {
                            file.seek(SeekFrom::Start(offset))
                                .await
                                .expect("failed to seek");
                            file.read_exact(black_box(&mut buffer))
                                .await
                                .expect("failed to read");
                            black_box(&buffer);
                        }
                    })
                })
                .collect();
            rivio::try_join_vec(handles).await.expect("task failed");
        });
    });
}

fn concurrent_random_read(c: &mut Criterion) {
    const CONCURRENCY: usize = 64;
    const READS_PER_TASK: usize = 64;
    const READ_SIZE: usize = 4096;
    const TOTAL_READS: u64 = (CONCURRENCY * READS_PER_TASK) as u64;
    const SEED: u64 = 7;

    let file = utils::create_temp_file("8M");
    let path = file.path();

    // Pre-generate random offsets for each concurrent task.
    let max_offset = (FILE_SIZE - READ_SIZE) / READ_SIZE;
    let all_offsets: Vec<Vec<u64>> = {
        let mut rng = rand_chacha::ChaChaRng::seed_from_u64(SEED);
        (0..CONCURRENCY)
            .map(|_| {
                (0..READS_PER_TASK)
                    .map(|_| (rng.random_range(0..=max_offset) * READ_SIZE) as u64)
                    .collect()
            })
            .collect()
    };

    let mut group = c.benchmark_group("concurrent_random_read");
    group.throughput(Throughput::Bytes(TOTAL_READS * READ_SIZE as u64));

    // rivio

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let file = Rc::new(
            executor
                .block_on(async { File::open(path).await })
                .expect("failed to open file"),
        );

        b.to_async(executor).iter(|| async {
            let handles: Vec<_> = all_offsets
                .iter()
                .map(|offsets| {
                    let file = file.clone();
                    let offsets = offsets.clone();
                    rivio::spawn(async move {
                        for offset in offsets {
                            let mut buffer = file.alloc_io_buffer(READ_SIZE);
                            buffer = file
                                .read(offset, black_box(using_io_buffer_read(buffer)))
                                .await
                                .expect("failed to read");
                            black_box(buffer.as_ref());
                        }
                    })
                })
                .collect();
            rivio::join_vec(handles).await;
        });
    });

    // rivio (SQPOLL)

    group.bench_function("rivio_sqpoll", |b| {
        let executor = utils::RivioAsyncExecutor::new_with_sqpoll();
        let file = Rc::new(
            executor
                .block_on(async { File::open(path).await })
                .expect("failed to open file"),
        );

        b.to_async(executor).iter(|| async {
            let handles: Vec<_> = all_offsets
                .iter()
                .map(|offsets| {
                    let file = file.clone();
                    let offsets = offsets.clone();
                    rivio::spawn(async move {
                        for offset in offsets {
                            let mut buffer = file.alloc_io_buffer(READ_SIZE);
                            buffer = file
                                .read(offset, black_box(using_io_buffer_read(buffer)))
                                .await
                                .expect("failed to read");
                            black_box(buffer.as_ref());
                        }
                    })
                })
                .collect();
            rivio::join_vec(handles).await;
        });
    });

    // tokio

    group.bench_function("tokio", |b| {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let executor = utils::TokioAsyncExecutor::new();

        b.to_async(executor).iter(|| async {
            let handles: Vec<_> = all_offsets
                .iter()
                .map(|offsets| {
                    let offsets = offsets.clone();
                    let path = path.to_path_buf();
                    tokio::task::spawn_local(async move {
                        let mut file = tokio::fs::File::open(&path)
                            .await
                            .expect("failed to open file");
                        let mut buffer = vec![0; READ_SIZE];
                        for offset in offsets {
                            file.seek(SeekFrom::Start(offset))
                                .await
                                .expect("failed to seek");
                            file.read_exact(black_box(&mut buffer))
                                .await
                                .expect("failed to read");
                            black_box(&buffer);
                        }
                    })
                })
                .collect();
            rivio::try_join_vec(handles).await.expect("task failed");
        });
    });
}

criterion_group!(
    name = fs;
    // Since I/O times are hard to measure precisely, use an extended measurement time
    config = Criterion::default().measurement_time(Duration::from_secs(15));
    targets = sequential_read, sequential_write, random_read, concurrent_read, concurrent_random_read
);
criterion_main!(fs);
