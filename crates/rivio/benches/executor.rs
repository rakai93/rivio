use mimalloc::MiMalloc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

use std::{
    cell::RefCell,
    hint::black_box,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
    time::Instant,
};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rand::{
    SeedableRng,
    seq::{IteratorRandom, SliceRandom},
};
use rivio::executor::TaskQueueConfig;

mod utils;

struct PendingNTimes(u64);

impl Future for PendingNTimes {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.0.checked_sub(1) {
            Some(remaining) => {
                self.0 = remaining;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            None => Poll::Ready(()),
        }
    }
}

fn single_task_pending(c: &mut Criterion) {
    const NUM_ITERATIONS: u64 = 1000;

    let mut group = c.benchmark_group("single_task_pending");
    group.throughput(Throughput::Elements(NUM_ITERATIONS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor)
            .iter(|| PendingNTimes(black_box(NUM_ITERATIONS)));
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor)
            .iter(|| PendingNTimes(black_box(NUM_ITERATIONS)));
    });
}

fn many_tasks_pending(c: &mut Criterion) {
    const NUM_TASKS: u64 = 10000;

    let mut group = c.benchmark_group("many_tasks_pending");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(PendingNTimes(black_box(1))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| tokio::task::spawn_local(PendingNTimes(black_box(1))))
                .collect::<Vec<_>>();
            rivio::try_join_vec(handles).await.unwrap()
        });
    });
}

fn random_task_ready(c: &mut Criterion) {
    const NUM_TASKS: u64 = 1000;
    const SEED: u64 = 1337;
    let num_pendings = (0..NUM_TASKS).collect::<Vec<_>>().into_boxed_slice();

    let mut group = c.benchmark_group("random_task_ready");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let rng = RefCell::new(rand_chacha::ChaChaRng::seed_from_u64(SEED));
        b.to_async(executor).iter(|| async {
            let mut num_pendings = num_pendings.clone();
            num_pendings.shuffle(&mut rng.borrow_mut());
            let handles = num_pendings
                .into_iter()
                .map(|n| rivio::spawn(PendingNTimes(black_box(n))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        let rng = RefCell::new(rand_chacha::ChaChaRng::seed_from_u64(SEED));
        b.to_async(executor).iter(|| async {
            let mut num_pendings = num_pendings.clone();
            num_pendings.shuffle(&mut rng.borrow_mut());
            let handles = num_pendings
                .into_iter()
                .map(|n| tokio::task::spawn_local(PendingNTimes(black_box(n))))
                .collect::<Vec<_>>();
            rivio::try_join_vec(handles).await.unwrap()
        });
    });
}

#[derive(Debug, Clone)]
enum TaskState {
    Initial,
    Waiting(Waker),
    Done,
}

fn random_task_wakeup(c: &mut Criterion) {
    fn task(
        n: usize,
        states: Rc<RefCell<Box<[TaskState]>>>,
        rng: Rc<RefCell<impl rand::Rng>>,
    ) -> impl Future<Output = ()> {
        futures_util::future::poll_fn(move |cx| {
            let mut states = states.borrow_mut();
            let mut rng = rng.borrow_mut();
            match &states[n] {
                TaskState::Initial => {
                    states[n] = TaskState::Waiting(cx.waker().clone());
                    if !states
                        .iter()
                        .any(|state| matches!(state, TaskState::Initial))
                    {
                        wakeup_random(&states, &mut rng);
                    }
                    Poll::Pending
                }
                TaskState::Waiting(_) => {
                    states[n] = TaskState::Done;
                    wakeup_random(&states, &mut rng);
                    Poll::Ready(())
                }
                TaskState::Done => panic!("Task polled after completion"),
            }
        })
    }

    fn wakeup_random(states: &[TaskState], rng: &mut impl rand::Rng) {
        let waker = states
            .iter()
            .filter_map(|state| {
                if let TaskState::Waiting(waker) = state {
                    Some(waker)
                } else {
                    None
                }
            })
            .choose(rng);
        if let Some(waker) = waker {
            waker.wake_by_ref();
        }
    }

    fn reset_states(states: Rc<RefCell<Box<[TaskState]>>>) {
        let mut states = states.borrow_mut();
        states.fill(TaskState::Initial);
    }

    const NUM_TASKS: u64 = 1000;
    const SEED: u64 = 1337;
    let states = Rc::new(RefCell::new(
        vec![TaskState::Initial; NUM_TASKS as usize].into_boxed_slice(),
    ));

    let mut group = c.benchmark_group("random_task_wakeup");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        let rng = Rc::new(RefCell::new(rand_chacha::ChaChaRng::seed_from_u64(SEED)));
        b.to_async(executor).iter(|| async {
            reset_states(states.clone());
            let handles = (0..NUM_TASKS)
                .map(|n| rivio::spawn(task(black_box(n as usize), states.clone(), rng.clone())))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });

    group.bench_function("tokio", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        let rng = Rc::new(RefCell::new(rand_chacha::ChaChaRng::seed_from_u64(SEED)));
        b.to_async(executor).iter(|| async {
            reset_states(states.clone());
            let handles = (0..NUM_TASKS)
                .map(|n| {
                    tokio::task::spawn_local(task(
                        black_box(n as usize),
                        states.clone(),
                        rng.clone(),
                    ))
                })
                .collect::<Vec<_>>();
            rivio::try_join_vec(handles).await.unwrap()
        });
    });
}

fn many_tasks_few_ready(c: &mut Criterion) {
    /// A future that waits to be woken by an external signal (simulating idle I/O tasks).
    /// On each poll it stores its waker. When woken externally, the next poll completes.
    fn idle_task(slot: usize, wakers: Rc<RefCell<Vec<Option<Waker>>>>) -> impl Future<Output = ()> {
        let mut done = false;
        futures_util::future::poll_fn(move |cx| {
            if done {
                return Poll::Ready(());
            }
            let mut w = wakers.borrow_mut();
            if w[slot].is_some() {
                // We were woken — complete
                done = true;
                w[slot] = None;
                Poll::Ready(())
            } else {
                w[slot] = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    }

    const NUM_TASKS: u64 = 1_000;
    const NUM_READY_PER_CYCLE: usize = 100;
    const SEED: u64 = 42;

    let mut group = c.benchmark_group("many_tasks_few_ready");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("rivio", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let wakers: Rc<RefCell<Vec<Option<Waker>>>> =
                Rc::new(RefCell::new(vec![None; NUM_TASKS as usize]));
            let rng = Rc::new(RefCell::new(rand_chacha::ChaChaRng::seed_from_u64(SEED)));

            let handles = (0..NUM_TASKS as usize)
                .map(|i| rivio::spawn(idle_task(i, wakers.clone())))
                .collect::<Vec<_>>();

            // Let all tasks register their wakers
            rivio::yield_now().await;

            // Wake tasks in batches of NUM_READY_PER_CYCLE until all are done
            let mut remaining: Vec<usize> = (0..NUM_TASKS as usize).collect();
            while !remaining.is_empty() {
                let batch_size = remaining.len().min(NUM_READY_PER_CYCLE);
                remaining.shuffle(&mut *rng.borrow_mut());
                let to_wake: Vec<usize> = remaining.drain(..batch_size).collect();

                {
                    let w = wakers.borrow();
                    for &idx in &to_wake {
                        if let Some(waker) = &w[idx] {
                            waker.wake_by_ref();
                        }
                    }
                }
                rivio::yield_now().await;
            }

            rivio::join_vec(handles).await;
        });
    });
}

fn task_starvation(c: &mut Criterion) {
    /// A task that processes `total_items` by doing work in bursts of `burst_size`
    /// items per poll before yielding control back to the executor.
    ///
    /// This simulates a task draining a buffered multishot stream: each item
    /// represents one CQE result consumed from a pre-filled buffer.
    fn bursty_task(total_items: u64, burst_size: u64) -> impl Future<Output = ()> {
        let mut processed = 0u64;
        futures_util::future::poll_fn(move |cx| {
            let batch_end = (processed + burst_size).min(total_items);
            while processed < batch_end {
                black_box(processed);
                processed += 1;
            }
            if processed >= total_items {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
    }

    /// Like `bursty_task` but consumes the cooperative preemption budget on each
    /// item, yielding automatically when exhausted. This simulates a real I/O
    /// workload where each item is an OpFuture/OpStream result.
    fn budget_aware_task(total_items: u64) -> impl Future<Output = ()> {
        let mut processed = 0u64;
        futures_util::future::poll_fn(move |cx| {
            while processed < total_items {
                if !rivio::budget::consume() {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                black_box(processed);
                processed += 1;
            }
            Poll::Ready(())
        })
    }

    const NUM_TASKS: u64 = 10;
    const ITEMS_PER_TASK: u64 = 10_000;

    let mut group = c.benchmark_group("task_starvation");
    group.throughput(Throughput::Elements(NUM_TASKS * ITEMS_PER_TASK));

    // No yielding: each task processes all items in a single poll.
    // In rivio this means one task runs uninterrupted until done.
    group.bench_function("rivio/no_yield", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(bursty_task(ITEMS_PER_TASK, ITEMS_PER_TASK)))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await;
        });
    });

    // Yield every 128 items (same granularity as tokio's default coop budget).
    group.bench_function("rivio/yield_every_128", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(bursty_task(ITEMS_PER_TASK, 128)))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await;
        });
    });

    // Yield every 256 items (more relaxed budget).
    group.bench_function("rivio/yield_every_256", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(bursty_task(ITEMS_PER_TASK, 256)))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await;
        });
    });

    // Budget-aware: each task consumes the cooperative preemption budget,
    // yielding automatically when the budget is exhausted. This simulates
    // real I/O workloads where OpFuture/OpStream enforce the budget.
    group.bench_function("rivio/budget_enforced", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(budget_aware_task(ITEMS_PER_TASK)))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await;
        });
    });

    // Tokio comparison: tokio's coop budget will force yields automatically,
    // so even the "no_yield" variant actually yields after ~128 ops.
    group.bench_function("tokio/no_yield", |b| {
        let executor = utils::TokioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| tokio::task::spawn_local(bursty_task(ITEMS_PER_TASK, ITEMS_PER_TASK)))
                .collect::<Vec<_>>();
            rivio::try_join_vec(handles).await.unwrap();
        });
    });
}

fn scheduling_fairness(c: &mut Criterion) {
    /// A task that does `work_cycles` iterations of busy work per poll, then yields.
    /// Repeats for `num_polls` polls before completing.
    fn greedy_task(work_cycles: u64, num_polls: u64) -> impl Future<Output = ()> {
        let mut remaining_polls = num_polls;
        futures_util::future::poll_fn(move |cx| {
            for i in 0..work_cycles {
                black_box(i);
            }
            remaining_polls -= 1;
            if remaining_polls == 0 {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
    }

    /// A greedy task that consumes the cooperative preemption budget on each
    /// iteration, simulating an I/O-heavy task draining a multishot stream.
    /// The budget forces it to yield after 128 iterations per poll, preventing
    /// starvation of latency-sensitive tasks.
    fn budget_greedy_task(total_ops: u64) -> impl Future<Output = ()> {
        let mut completed = 0u64;
        futures_util::future::poll_fn(move |cx| {
            while completed < total_ops {
                if !rivio::budget::consume() {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                black_box(completed);
                completed += 1;
            }
            Poll::Ready(())
        })
    }

    /// A latency-sensitive task that measures scheduling delay.
    /// Records the time between being woken and actually being polled.
    fn latency_task(
        slot: usize,
        wakers: Rc<RefCell<Vec<Option<Waker>>>>,
        wake_times: Rc<RefCell<Vec<Option<Instant>>>>,
        latencies: Rc<RefCell<Vec<u64>>>,
    ) -> impl Future<Output = ()> {
        let mut polls_remaining = 10u32;
        futures_util::future::poll_fn(move |cx| {
            let poll_time = Instant::now();

            // Record latency if we have a wake time
            if let Some(wake_time) = wake_times.borrow_mut()[slot].take() {
                let latency_ns = poll_time.saturating_duration_since(wake_time).as_nanos() as u64;
                latencies.borrow_mut().push(latency_ns);
            }

            polls_remaining -= 1;
            if polls_remaining == 0 {
                return Poll::Ready(());
            }

            // Store waker for external waking
            wakers.borrow_mut()[slot] = Some(cx.waker().clone());
            Poll::Pending
        })
    }

    const NUM_LATENCY_TASKS: usize = 5;
    // The greedy task does 10,000 iterations per poll for 100 polls
    const GREEDY_WORK_CYCLES: u64 = 10_000;
    const GREEDY_NUM_POLLS: u64 = 100;

    let mut group = c.benchmark_group("scheduling_fairness");

    group.bench_function("with_greedy_task", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let wakers: Rc<RefCell<Vec<Option<Waker>>>> =
                Rc::new(RefCell::new(vec![None; NUM_LATENCY_TASKS]));
            let wake_times: Rc<RefCell<Vec<Option<Instant>>>> =
                Rc::new(RefCell::new(vec![None; NUM_LATENCY_TASKS]));
            let latencies: Rc<RefCell<Vec<u64>>> = Rc::new(RefCell::new(Vec::new()));

            // Spawn latency-sensitive tasks
            let latency_handles = (0..NUM_LATENCY_TASKS)
                .map(|i| {
                    rivio::spawn(latency_task(
                        i,
                        wakers.clone(),
                        wake_times.clone(),
                        latencies.clone(),
                    ))
                })
                .collect::<Vec<_>>();

            // Spawn the greedy task
            let greedy_handle = rivio::spawn(greedy_task(GREEDY_WORK_CYCLES, GREEDY_NUM_POLLS));

            // Let all tasks register their wakers
            rivio::yield_now().await;

            // Periodically wake the latency tasks and record timestamps
            for _ in 0..10 {
                let now = Instant::now();
                {
                    let w = wakers.borrow();
                    let mut wt = wake_times.borrow_mut();
                    for i in 0..NUM_LATENCY_TASKS {
                        if let Some(waker) = &w[i] {
                            wt[i] = Some(now);
                            waker.wake_by_ref();
                        }
                    }
                }
                rivio::yield_now().await;
            }

            greedy_handle.await;
            rivio::join_vec(latency_handles).await;
            black_box(&*latencies.borrow());
        });
    });

    // Budget-enforced greedy task: simulates an I/O-heavy task that consumes
    // the preemption budget and yields automatically. Latency tasks should
    // see much lower scheduling delay compared to `with_greedy_task`.
    group.bench_function("with_budget_greedy_task", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let wakers: Rc<RefCell<Vec<Option<Waker>>>> =
                Rc::new(RefCell::new(vec![None; NUM_LATENCY_TASKS]));
            let wake_times: Rc<RefCell<Vec<Option<Instant>>>> =
                Rc::new(RefCell::new(vec![None; NUM_LATENCY_TASKS]));
            let latencies: Rc<RefCell<Vec<u64>>> = Rc::new(RefCell::new(Vec::new()));

            let latency_handles = (0..NUM_LATENCY_TASKS)
                .map(|i| {
                    rivio::spawn(latency_task(
                        i,
                        wakers.clone(),
                        wake_times.clone(),
                        latencies.clone(),
                    ))
                })
                .collect::<Vec<_>>();

            // Spawn a greedy task that consumes budget (total = GREEDY_WORK_CYCLES * GREEDY_NUM_POLLS)
            let greedy_handle =
                rivio::spawn(budget_greedy_task(GREEDY_WORK_CYCLES * GREEDY_NUM_POLLS));

            rivio::yield_now().await;

            for _ in 0..10 {
                let now = Instant::now();
                {
                    let w = wakers.borrow();
                    let mut wt = wake_times.borrow_mut();
                    for i in 0..NUM_LATENCY_TASKS {
                        if let Some(waker) = &w[i] {
                            wt[i] = Some(now);
                            waker.wake_by_ref();
                        }
                    }
                }
                rivio::yield_now().await;
            }

            greedy_handle.await;
            rivio::join_vec(latency_handles).await;
            black_box(&*latencies.borrow());
        });
    });

    group.bench_function("without_greedy_task", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let wakers: Rc<RefCell<Vec<Option<Waker>>>> =
                Rc::new(RefCell::new(vec![None; NUM_LATENCY_TASKS]));
            let wake_times: Rc<RefCell<Vec<Option<Instant>>>> =
                Rc::new(RefCell::new(vec![None; NUM_LATENCY_TASKS]));
            let latencies: Rc<RefCell<Vec<u64>>> = Rc::new(RefCell::new(Vec::new()));

            let latency_handles = (0..NUM_LATENCY_TASKS)
                .map(|i| {
                    rivio::spawn(latency_task(
                        i,
                        wakers.clone(),
                        wake_times.clone(),
                        latencies.clone(),
                    ))
                })
                .collect::<Vec<_>>();

            // Let all tasks register their wakers
            rivio::yield_now().await;

            for _ in 0..10 {
                let now = Instant::now();
                {
                    let w = wakers.borrow();
                    let mut wt = wake_times.borrow_mut();
                    for i in 0..NUM_LATENCY_TASKS {
                        if let Some(waker) = &w[i] {
                            wt[i] = Some(now);
                            waker.wake_by_ref();
                        }
                    }
                }
                rivio::yield_now().await;
            }

            rivio::join_vec(latency_handles).await;
            black_box(&*latencies.borrow());
        });
    });
}

criterion_group!(
    executor,
    single_task_pending,
    many_tasks_pending,
    random_task_ready,
    random_task_wakeup,
    many_tasks_few_ready,
    task_starvation,
    scheduling_fairness,
    task_queue_overhead,
    latency_sensitive_priority,
);
criterion_main!(executor);

/// Measures overhead of task queues vs the flat scheduler path.
///
/// Compares:
/// - `flat`: all tasks spawned via `rivio::spawn()` (no queues configured)
/// - `single_queue`: one queue configured, tasks spawned via `queue.spawn()`
/// - `two_queues`: two queues with different shares, tasks split between them
///
/// The overhead should be <5% for the single-queue case (branch prediction).
fn task_queue_overhead(c: &mut Criterion) {
    const NUM_TASKS: u64 = 1000;

    let mut group = c.benchmark_group("task_queue_overhead");
    group.throughput(Throughput::Elements(NUM_TASKS));

    // Baseline: flat path, no queues configured
    group.bench_function("flat_no_queues", |b| {
        let executor = utils::RivioAsyncExecutor::new();
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(PendingNTimes(black_box(10))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });

    // Single queue: group scheduler activated but only one group
    group.bench_function("single_queue", |b| {
        let executor =
            utils::RivioAsyncExecutor::new_with_queue(TaskQueueConfig::new("serving").shares(1000));
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(PendingNTimes(black_box(10))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });

    // Two queues with different shares: measures vruntime selection overhead
    group.bench_function("two_queues_split", |b| {
        let executor = utils::RivioAsyncExecutor::new_with_queues(vec![
            TaskQueueConfig::new("serving").shares(1000),
            TaskQueueConfig::new("background").shares(100),
        ]);
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(PendingNTimes(black_box(10))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });
}

/// Measures overhead of latency-sensitive priority in group selection.
///
/// Compares:
/// - `no_latency_flag`: two queues, neither latency-sensitive
/// - `with_latency_flag`: two queues, one marked latency-sensitive
///
/// The priority check adds a single boolean comparison per group — overhead
/// should be negligible (<2%).
fn latency_sensitive_priority(c: &mut Criterion) {
    const NUM_TASKS: u64 = 1000;

    let mut group = c.benchmark_group("latency_sensitive_priority");
    group.throughput(Throughput::Elements(NUM_TASKS));

    group.bench_function("no_latency_flag", |b| {
        let executor = utils::RivioAsyncExecutor::new_with_queues(vec![
            TaskQueueConfig::new("serving").shares(500),
            TaskQueueConfig::new("background").shares(1000),
        ]);
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(PendingNTimes(black_box(10))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });

    group.bench_function("with_latency_flag", |b| {
        let executor = utils::RivioAsyncExecutor::new_with_queues(vec![
            TaskQueueConfig::new("serving")
                .shares(500)
                .latency_sensitive(true),
            TaskQueueConfig::new("background").shares(1000),
        ]);
        b.to_async(executor).iter(|| async {
            let handles = (0..NUM_TASKS)
                .map(|_| rivio::spawn(PendingNTimes(black_box(10))))
                .collect::<Vec<_>>();
            rivio::join_vec(handles).await
        });
    });
}
