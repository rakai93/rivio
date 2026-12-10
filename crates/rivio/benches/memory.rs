use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::hint::black_box;

use bytes::BufMut;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

mod utils;

const NUM_ALLOCS: u64 = 1000;

fn io_buffer_alloc(c: &mut Criterion) {
    for size in [4096, 65536] {
        let mut group = c.benchmark_group(format!("io_buffer_alloc/{size}"));
        group.throughput(Throughput::Elements(NUM_ALLOCS));

        group.bench_function("registered", |b| {
            let executor = utils::RivioAsyncExecutor::new();
            b.to_async(executor).iter(|| async {
                for _ in 0..NUM_ALLOCS {
                    let buf = rivio::alloc_io_buffer(black_box(size));
                    black_box(&buf);
                }
            });
        });

        group.bench_function("heap", |b| {
            let executor = utils::RivioAsyncExecutor::new_without_io_memory();
            b.to_async(executor).iter(|| async {
                for _ in 0..NUM_ALLOCS {
                    let buf = rivio::alloc_io_buffer(black_box(size));
                    black_box(&buf);
                }
            });
        });

        group.bench_function("vec_baseline", |b| {
            b.iter(|| {
                for _ in 0..NUM_ALLOCS {
                    let buf = vec![0u8; black_box(size)];
                    black_box(&buf);
                }
            });
        });

        group.finish();
    }
}

fn io_buffer_reuse(c: &mut Criterion) {
    const BUFFER_SIZE: usize = 65536;

    let mut group = c.benchmark_group("io_buffer_reuse");
    group.throughput(Throughput::Elements(NUM_ALLOCS));

    group.bench_function("fresh_alloc", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_ALLOCS {
                let mut buf = rivio::alloc_io_buffer(BUFFER_SIZE);
                buf.put_bytes(0, BUFFER_SIZE);
                black_box(&buf);
            }
        });
    });

    group.bench_function("reuse_reset", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let mut buf = rivio::alloc_io_buffer(BUFFER_SIZE);
            for _ in 0..NUM_ALLOCS {
                buf.put_bytes(0, BUFFER_SIZE);
                black_box(&buf);
                buf.reset();
            }
        });
    });
}

criterion_group!(memory, io_buffer_alloc, io_buffer_reuse);
criterion_main!(memory);
