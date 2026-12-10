use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};

mod utils;

const NUM_MESSAGES: u64 = 10000;
const BOUNDED_CAPACITY: usize = 64;
const NUM_SENDERS: u64 = 4;

fn oneshot_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("oneshot_throughput");
    group.throughput(Throughput::Elements(NUM_MESSAGES));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_MESSAGES {
                let (tx, rx) = rivio::channel::oneshot::channel();
                tx.send(black_box(1u64)).unwrap();
                black_box(rx.await.unwrap());
            }
        });
    });

    group.bench_function("local-sync", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_MESSAGES {
                let (tx, rx) = local_sync::oneshot::channel();
                tx.send(black_box(1u64)).unwrap();
                black_box(rx.await.unwrap());
            }
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            for _ in 0..NUM_MESSAGES {
                let (tx, rx) = tokio::sync::oneshot::channel();
                tx.send(black_box(1u64)).unwrap();
                black_box(rx.await.unwrap());
            }
        });
    });

    group.finish();
}

fn mpsc_bounded_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpsc_bounded_throughput");
    group.throughput(Throughput::Elements(NUM_MESSAGES));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, rx) = rivio::channel::mpsc::channel(BOUNDED_CAPACITY);
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            let mut producers = Vec::with_capacity(NUM_SENDERS as usize);
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                producers.push(rivio::spawn(async move {
                    for i in 0..msgs_per_sender {
                        tx.send(black_box(i)).await.unwrap();
                    }
                }));
            }
            drop(tx);
            let consumer = rivio::spawn(async move {
                for _ in 0..NUM_MESSAGES {
                    black_box(rx.recv().await.unwrap());
                }
            });
            for p in producers {
                p.await;
            }
            consumer.await;
        });
    });

    group.bench_function("local-sync", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = local_sync::mpsc::bounded::channel(BOUNDED_CAPACITY);
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            let mut producers = Vec::with_capacity(NUM_SENDERS as usize);
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                producers.push(rivio::spawn(async move {
                    for i in 0..msgs_per_sender {
                        tx.send(black_box(i)).await.unwrap();
                    }
                }));
            }
            drop(tx);
            let consumer = rivio::spawn(async move {
                for _ in 0..NUM_MESSAGES {
                    black_box(rx.recv().await.unwrap());
                }
            });
            for p in producers {
                p.await;
            }
            consumer.await;
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = tokio::sync::mpsc::channel(BOUNDED_CAPACITY);
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            let mut producers = Vec::with_capacity(NUM_SENDERS as usize);
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                producers.push(tokio::task::spawn_local(async move {
                    for i in 0..msgs_per_sender {
                        tx.send(black_box(i)).await.unwrap();
                    }
                }));
            }
            drop(tx);
            let consumer = tokio::task::spawn_local(async move {
                for _ in 0..NUM_MESSAGES {
                    black_box(rx.recv().await.unwrap());
                }
            });
            for p in producers {
                p.await.unwrap();
            }
            consumer.await.unwrap();
        });
    });

    group.finish();
}

fn mpsc_unbounded_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpsc_unbounded_throughput");
    group.throughput(Throughput::Elements(NUM_MESSAGES));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, rx) = rivio::channel::mpsc::unbounded();
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                for i in 0..msgs_per_sender {
                    tx.try_send(black_box(i)).unwrap();
                }
            }
            drop(tx);
            for _ in 0..NUM_MESSAGES {
                black_box(rx.recv().await.unwrap());
            }
        });
    });

    group.bench_function("local-sync", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = local_sync::mpsc::unbounded::channel();
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                for i in 0..msgs_per_sender {
                    tx.send(black_box(i)).unwrap();
                }
            }
            drop(tx);
            for _ in 0..NUM_MESSAGES {
                black_box(rx.recv().await.unwrap());
            }
        });
    });

    group.bench_function("local-channel", |b| {
        use futures_util::StreamExt;
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = local_channel::mpsc::channel();
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                for i in 0..msgs_per_sender {
                    tx.send(black_box(i)).unwrap();
                }
            }
            drop(tx);
            for _ in 0..NUM_MESSAGES {
                black_box(rx.next().await.unwrap());
            }
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let msgs_per_sender = NUM_MESSAGES / NUM_SENDERS;
            for _ in 0..NUM_SENDERS {
                let tx = tx.clone();
                for i in 0..msgs_per_sender {
                    tx.send(black_box(i)).unwrap();
                }
            }
            drop(tx);
            for _ in 0..NUM_MESSAGES {
                black_box(rx.recv().await.unwrap());
            }
        });
    });

    group.finish();
}

fn mpsc_bounded_backpressure(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpsc_bounded_backpressure");
    group.throughput(Throughput::Elements(NUM_MESSAGES));

    const SMALL_CAP: usize = 4;

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, rx) = rivio::channel::mpsc::channel(SMALL_CAP);
            let producer = rivio::spawn(async move {
                for i in 0..NUM_MESSAGES {
                    tx.send(black_box(i)).await.unwrap();
                }
            });
            let consumer = rivio::spawn(async move {
                for _ in 0..NUM_MESSAGES {
                    black_box(rx.recv().await.unwrap());
                }
            });
            producer.await;
            consumer.await;
        });
    });

    group.bench_function("local-sync", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = local_sync::mpsc::bounded::channel(SMALL_CAP);
            let producer = rivio::spawn(async move {
                for i in 0..NUM_MESSAGES {
                    tx.send(black_box(i)).await.unwrap();
                }
            });
            let consumer = rivio::spawn(async move {
                for _ in 0..NUM_MESSAGES {
                    black_box(rx.recv().await.unwrap());
                }
            });
            producer.await;
            consumer.await;
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let (tx, mut rx) = tokio::sync::mpsc::channel(SMALL_CAP);
            let producer = tokio::task::spawn_local(async move {
                for i in 0..NUM_MESSAGES {
                    tx.send(black_box(i)).await.unwrap();
                }
            });
            let consumer = tokio::task::spawn_local(async move {
                for _ in 0..NUM_MESSAGES {
                    black_box(rx.recv().await.unwrap());
                }
            });
            producer.await.unwrap();
            consumer.await.unwrap();
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    oneshot_throughput,
    mpsc_bounded_throughput,
    mpsc_unbounded_throughput,
    mpsc_bounded_backpressure,
);
criterion_main!(benches);
