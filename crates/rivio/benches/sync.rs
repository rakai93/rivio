use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::hint::black_box;
use std::rc::Rc;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use futures_intrusive::sync::LocalManualResetEvent as FiEvent;
use futures_intrusive::sync::LocalMutex as FiMutex;
use futures_intrusive::sync::LocalSemaphore as FiSemaphore;

mod utils;

fn semaphore_uncontended(c: &mut Criterion) {
    const NUM_ITERATIONS: u64 = 10_000;

    let mut group = c.benchmark_group("semaphore_uncontended");
    group.throughput(Throughput::Elements(NUM_ITERATIONS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let sem = rivio::sync::Semaphore::new(1);
            for _ in 0..NUM_ITERATIONS {
                let _guard = sem.acquire().await;
                black_box(&_guard);
            }
        });
    });

    group.bench_function("futures-intrusive", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let sem = FiSemaphore::new(false, 1);
            for _ in 0..NUM_ITERATIONS {
                let _guard = sem.acquire(1).await;
                black_box(&_guard);
            }
        });
    });

    group.bench_function("local-sync", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let sem = local_sync::semaphore::Semaphore::new(1);
            for _ in 0..NUM_ITERATIONS {
                let _guard = sem.acquire().await.unwrap();
                black_box(&_guard);
            }
        });
    });

    group.finish();
}

fn semaphore_contended(c: &mut Criterion) {
    const NUM_TASKS: u64 = 100;
    const PERMITS: usize = 10;

    let mut group = c.benchmark_group("semaphore_contended");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(rivio::sync::Semaphore::new(PERMITS)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(sem, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let sem = sem.clone();
                    handles.push(rivio::spawn(async move {
                        let _guard = sem.acquire().await;
                        black_box(&_guard);
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("futures-intrusive", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(FiSemaphore::new(false, PERMITS)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(sem, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let sem = sem.clone();
                    handles.push(rivio::spawn(async move {
                        let _guard = sem.acquire(1).await;
                        black_box(&_guard);
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("local-sync", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(local_sync::semaphore::Semaphore::new(PERMITS)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(sem, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let sem = sem.clone();
                    handles.push(rivio::spawn(async move {
                        let _guard = sem.acquire().await.unwrap();
                        black_box(&_guard);
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn mutex_uncontended(c: &mut Criterion) {
    const NUM_ITERATIONS: u64 = 10_000;

    let mut group = c.benchmark_group("mutex_uncontended");
    group.throughput(Throughput::Elements(NUM_ITERATIONS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let mutex = rivio::sync::Mutex::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let mut guard = mutex.lock().await;
                *guard += 1;
            }
        });
    });

    group.bench_function("futures-intrusive", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let mutex = FiMutex::new(0u64, false);
            for _ in 0..NUM_ITERATIONS {
                let mut guard = mutex.lock().await;
                *guard += 1;
            }
        });
    });

    group.finish();
}

fn mutex_contended(c: &mut Criterion) {
    const NUM_TASKS: u64 = 100;

    let mut group = c.benchmark_group("mutex_contended");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(rivio::sync::Mutex::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(mutex, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let mutex = mutex.clone();
                    handles.push(rivio::spawn(async move {
                        let mut guard = mutex.lock().await;
                        *guard += 1;
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("futures-intrusive", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(FiMutex::new(0u64, false)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(mutex, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let mutex = mutex.clone();
                    handles.push(rivio::spawn(async move {
                        let mut guard = mutex.lock().await;
                        *guard += 1;
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn notify_single(c: &mut Criterion) {
    const NUM_ITERATIONS: u64 = 10_000;

    let mut group = c.benchmark_group("notify_single");
    group.throughput(Throughput::Elements(NUM_ITERATIONS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let notify = Rc::new(rivio::sync::Notify::new());
            for _ in 0..NUM_ITERATIONS {
                notify.notify_one();
                notify.notified().await;
            }
        });
    });

    group.bench_function("futures-intrusive", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let event = FiEvent::new(false);
            for _ in 0..NUM_ITERATIONS {
                event.set();
                event.wait().await;
                event.reset();
            }
        });
    });

    group.finish();
}

fn rwlock_uncontended_read(c: &mut Criterion) {
    const NUM_ITERATIONS: u64 = 10_000;

    let mut group = c.benchmark_group("rwlock_uncontended_read");
    group.throughput(Throughput::Elements(NUM_ITERATIONS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let lock = rivio::sync::RwLock::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let guard = lock.read().await;
                black_box(&*guard);
            }
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let lock = tokio::sync::RwLock::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let guard = lock.read().await;
                black_box(&*guard);
            }
        });
    });

    group.bench_function("async-lock", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let lock = async_lock::RwLock::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let guard = lock.read().await;
                black_box(&*guard);
            }
        });
    });

    group.finish();
}

fn rwlock_uncontended_write(c: &mut Criterion) {
    const NUM_ITERATIONS: u64 = 10_000;

    let mut group = c.benchmark_group("rwlock_uncontended_write");
    group.throughput(Throughput::Elements(NUM_ITERATIONS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let lock = rivio::sync::RwLock::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let mut guard = lock.write().await;
                *guard += 1;
            }
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let lock = tokio::sync::RwLock::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let mut guard = lock.write().await;
                *guard += 1;
            }
        });
    });

    group.bench_function("async-lock", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let lock = async_lock::RwLock::new(0u64);
            for _ in 0..NUM_ITERATIONS {
                let mut guard = lock.write().await;
                *guard += 1;
            }
        });
    });

    group.finish();
}

fn rwlock_contended_readers(c: &mut Criterion) {
    const NUM_TASKS: u64 = 100;

    let mut group = c.benchmark_group("rwlock_contended_readers");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(rivio::sync::RwLock::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(lock, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let guard = lock.read_owned().await;
                        black_box(&*guard);
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("tokio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(tokio::sync::RwLock::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(lock, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let guard = lock.read().await;
                        black_box(&*guard);
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("async-lock", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(async_lock::RwLock::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(lock, mut handles)| async move {
                for _ in 0..NUM_TASKS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let guard = lock.read().await;
                        black_box(&*guard);
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn rwlock_read_heavy(c: &mut Criterion) {
    const NUM_READERS: u64 = 90;
    const NUM_WRITERS: u64 = 10;
    const NUM_TASKS: u64 = NUM_READERS + NUM_WRITERS;

    let mut group = c.benchmark_group("rwlock_read_heavy");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(rivio::sync::RwLock::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(lock, mut handles)| async move {
                for _ in 0..NUM_READERS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let guard = lock.read_owned().await;
                        black_box(&*guard);
                    }));
                }
                for _ in 0..NUM_WRITERS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let mut guard = lock.write_owned().await;
                        *guard += 1;
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("tokio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(tokio::sync::RwLock::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(lock, mut handles)| async move {
                for _ in 0..NUM_READERS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let guard = lock.read().await;
                        black_box(&*guard);
                    }));
                }
                for _ in 0..NUM_WRITERS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let mut guard = lock.write().await;
                        *guard += 1;
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.bench_function("async-lock", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter_batched(
            || {
                (
                    Rc::new(async_lock::RwLock::new(0u64)),
                    Vec::with_capacity(NUM_TASKS as usize),
                )
            },
            |(lock, mut handles)| async move {
                for _ in 0..NUM_READERS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let guard = lock.read().await;
                        black_box(&*guard);
                    }));
                }
                for _ in 0..NUM_WRITERS {
                    let lock = lock.clone();
                    handles.push(rivio::spawn(async move {
                        let mut guard = lock.write().await;
                        *guard += 1;
                    }));
                }
                for handle in handles {
                    handle.await;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

criterion_group!(
    benches,
    semaphore_uncontended,
    semaphore_contended,
    mutex_uncontended,
    mutex_contended,
    notify_single,
    rwlock_uncontended_read,
    rwlock_uncontended_write,
    rwlock_contended_readers,
    rwlock_read_heavy,
);
criterion_main!(benches);
