use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::{hint::black_box, time::Duration};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rivio::time::Timer;

mod utils;

const NUM_TIMERS: u64 = 100;

fn timer_overhead(c: &mut Criterion) {
    let mut group = c.benchmark_group("timer_overhead");
    group.throughput(Throughput::Elements(NUM_TIMERS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_TIMERS {
                Timer::new(black_box(Duration::ZERO))
                    .await
                    .expect("timer failed");
            }
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_TIMERS {
                tokio::time::sleep(black_box(Duration::ZERO)).await;
            }
        });
    });
}

fn timer_short(c: &mut Criterion) {
    const NUM_SHORT_TIMERS: u64 = 10;
    let duration = Duration::from_millis(1);

    let mut group = c.benchmark_group("timer_short");
    group.throughput(Throughput::Elements(NUM_SHORT_TIMERS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_SHORT_TIMERS {
                Timer::new(black_box(duration)).await.expect("timer failed");
            }
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_SHORT_TIMERS {
                tokio::time::sleep(black_box(duration)).await;
            }
        });
    });
}

criterion_group!(
    name = timer;
    config = Criterion::default().measurement_time(Duration::from_secs(10));
    targets = timer_overhead, timer_short
);
criterion_main!(timer);
