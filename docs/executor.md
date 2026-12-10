# Executor & Tasks

The thread-local event loop that drives async I/O and task execution.

## What Is an Executor?

An executor is the engine that drives asynchronous code. In synchronous Rust,
code runs top-to-bottom. Async Rust produces futures — inert descriptions of
work that only make progress when someone polls them. The executor is that
"someone."

Think of it as an event loop: it polls futures, submits I/O requests to the
kernel, waits for completions, and wakes up futures whose I/O finished. This
cycle repeats until all work is done.

In rivio, each thread creates its own executor. There is no shared global
runtime.

## Creating an Executor

The simplest way is `Executor::new()`, which uses sensible defaults:

```rust
use rivio::prelude::*;

let executor = Executor::new().unwrap();
```

For more control, use the builder pattern to configure I/O memory, ring size,
and behavior flags:

```rust
use rivio::prelude::*;

let executor = Executor::builder()
    .io_memory(2 * 1024 * 1024)  // 2 MiB pre-registered I/O memory
    .build()
    .unwrap();
```

### Builder Options

| Option | Description |
|--------|-------------|
| `io_memory(bytes)` | Pre-allocate and register I/O memory with the kernel |
| `preemption_budget(n)` | Max I/O operations per task poll before forced yield (default: 128) |
| `with_uring_builder(f)` | Customize the underlying `io_uring` ring (e.g., entry count) |
| `flags(ExecutorFlags)` | Set executor behavior flags |

## Running Async Code with block_on

`block_on` is the bridge between synchronous and asynchronous worlds. It takes
a future and runs it to completion, blocking the current thread until done:

```rust
use rivio::prelude::*;

let executor = Executor::new().unwrap();
let result = executor.block_on(async { 42 }).unwrap();
assert_eq!(result, 42);
```

The return type is `rivio::Result<T>` — it wraps the future's output in a
`Result` because the executor's internal machinery (ring submission, memory
registration) can fail independently of the user's future.

## Spawning Tasks

Tasks are independent units of async work running concurrently within a single
thread. Spawn them with `rivio::spawn()`:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let handle = rivio::spawn(async { 1 + 1 });
    assert_eq!(handle.await, 2);
}
```

You can spawn many tasks that run concurrently:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let a = rivio::spawn(async { 10 });
    let b = rivio::spawn(async { 20 });
    let c = rivio::spawn(async { 30 });

    assert_eq!(a.await + b.await + c.await, 60);
}
```

### TaskHandle

`TaskHandle<T>` is a future that resolves to `T` when the spawned task completes.
Dropping a `TaskHandle` **cancels** the task — its future will be dropped on the
next executor poll cycle. To keep a task running without holding its handle, call
`.detach()`:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let handle = rivio::spawn(async { /* long-running work */ });
    handle.detach(); // task continues running in the background
}
```

Calling `.cancel()` is equivalent to dropping the handle, but makes the intent
explicit:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let handle = rivio::spawn(async { /* some work */ });
    handle.cancel(); // task will be cleaned up
}
```

### TaskSet

[`TaskSet<T>`] manages a group of spawned tasks and collects their results in
completion order. It implements [`Stream`], so results are consumed via
[`StreamExt::next`]. Dropping the set cancels all remaining tasks:

```rust
use rivio::prelude::*;
use rivio::task_set::TaskSet;
use futures_util::StreamExt;

#[rivio::main]
async fn main() {
    let mut set = TaskSet::new();

    set.spawn(async { 1 });
    set.spawn(async { 2 });
    set.spawn(async { 3 });

    // Collect results as they finish (not necessarily in spawn order)
    let mut results = Vec::new();
    while let Some(val) = set.next().await {
        results.push(val);
    }

    assert_eq!(results.len(), 3);
}
```

Use `cancel_all()` to stop remaining tasks while keeping already-completed
results available, or `try_next()` to poll for results without waiting.

## Cooperative Yielding

`yield_now()` returns control to the executor, allowing other tasks to run:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let task = rivio::spawn(async { 99 });

    // Yield to let the spawned task run
    rivio::yield_now().await;

    assert_eq!(task.await, 99);
}
```

Use this in compute-heavy async code to avoid starving I/O completions and
other tasks.

## Cooperative Preemption Budget

While `yield_now()` relies on developers to insert yield points manually, the
**preemption budget** enforces fairness automatically for I/O operations.

### The Problem

A task that drains a buffered multishot stream (e.g., `accept_multishot` or
`recv_multishot`) can consume hundreds of ready results in a single poll cycle
without ever hitting an `.await` point. This monopolizes the executor and causes
other tasks to experience scheduling delays of 40x or more.

### How It Works

Each time a task is polled, the executor sets a budget counter (default: 128).
Every I/O operation (`OpFuture` or `OpStream`) that returns a ready result
decrements the counter. When the budget reaches zero:

1. The operation returns `Poll::Pending` instead of the ready result
2. The task's waker is called immediately, re-scheduling it for the next cycle
3. Other ready tasks get a chance to run

The result is not lost — it will be delivered on the next poll of the same
operation. No data is dropped or reordered.

The budget only applies to I/O operations. Pure computation, channel receives,
and other non-I/O futures are unaffected.

### Configuration

The default budget of 128 operations matches tokio's default and provides a good
balance between fairness and throughput. Customize it via the builder:

```rust
use rivio::prelude::*;

let executor = Executor::builder()
    .preemption_budget(256)  // Allow 256 I/O ops per task poll
    .build()
    .unwrap();
```

### Opting Out with `unconstrained()`

For latency-critical paths where yielding mid-stream would add unacceptable
overhead, wrap the future in `unconstrained()`:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    // This future will complete all I/O operations without budget
    // enforcement, regardless of how many results are ready.
    let result = rivio::unconstrained(async {
        // ... process entire batch atomically ...
        42
    }).await;

    assert_eq!(result, 42);
}
```

Use `unconstrained()` sparingly — it defeats starvation prevention for the
wrapped future.

## Background Tasks

Sometimes you need a task that runs for the lifetime of the executor — cache
eviction, periodic metrics flushing, heartbeat timers — but should not prevent
`block_on` from returning once the actual work is done.

`spawn_background` creates such a task:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    // This task runs alongside foreground work but won't keep the executor alive.
    let handle = rivio::spawn_background(async {
        loop {
            rivio::time::Timer::new(std::time::Duration::from_secs(60)).await.unwrap();
            // periodic cleanup ...
        }
    });
    handle.detach();

    // When this (foreground) code finishes, block_on returns.
    // The background task is automatically cancelled.
    do_real_work().await;
}

async fn do_real_work() { /* ... */ }
```

Background tasks behave like regular tasks in every other regard:
- They are polled each executor cycle and can perform I/O normally.
- The returned `TaskHandle` can be awaited, detached, or cancelled.
- If a foreground task awaits a background task's handle, the foreground task
  blocks until the background task completes (normal join semantics).

When all foreground tasks complete, any remaining background tasks are cancelled
and their futures are dropped before `block_on` returns.

## Task Queues (Weighted Fair Scheduling)

By default, all tasks share a single flat readiness bitmap and are polled in
arbitrary order. Task queues allow you to group tasks and assign scheduling
weights, giving higher-priority groups lower scheduling latency.

### Creating task queues

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let executor = Executor::current().unwrap();

    let serving = executor.create_task_queue(
        TaskQueueConfig::new("serving").shares(1000)
    );
    let background = executor.create_task_queue(
        TaskQueueConfig::new("background").shares(100)
    );

    serving.spawn(handle_requests()).detach();
    background.spawn(compaction_loop()).detach();
}

async fn handle_requests() { /* ... */ }
async fn compaction_loop() { /* ... */ }
```

### How scheduling works

When at least one task queue is configured, the executor activates a group
scheduler that uses **drain-all with count-based vruntime**:

1. Each group has its own readiness bitmap.
2. The scheduler selects the group with the lowest virtual runtime (vruntime).
3. It drains all ready tasks from that group's bitmap.
4. After draining, vruntime increases: `vruntime += drained_count × 1000 / shares`.
5. The next group with the lowest vruntime is selected, and so on.

Groups with higher shares accumulate vruntime more slowly, so they are selected
first more often. This provides **ordering-based fairness**: high-share groups
have lower scheduling latency (they get polled first when both groups have ready
tasks).

### Zero overhead when unused

When no task queues are created, the executor uses its original flat bitmap path
with zero additional overhead. The group scheduler is stored in an
`Option<GroupScheduler>` that is `None` by default — a branch-predicted check
that costs less than 1 nanosecond.

### Default group

Tasks spawned via `rivio::spawn()` or `executor.spawn()` go into a default
group with shares=1000. This means existing code works unchanged when queues
are added — the default group participates in fair scheduling alongside
user-created queues.

### Per-queue preemption budget

Each queue can override the executor-wide preemption budget:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let executor = Executor::current().unwrap();
    let limited = executor.create_task_queue(
        TaskQueueConfig::new("limited")
            .shares(500)
            .preemption_budget(64)
    );
}
```

Tasks in this queue yield after 64 I/O operations per poll instead of the
default 128.

### Latency-sensitive priority

By default, groups are polled in vruntime order — higher shares mean lower
scheduling latency. However, some workloads need guaranteed low scheduling delay
regardless of their share weight (e.g. health checks with minimal CPU needs).

Marking a queue as latency-sensitive ensures it is always drained before
non-sensitive queues, regardless of vruntime:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let executor = Executor::current().unwrap();

    let serving = executor.create_task_queue(
        TaskQueueConfig::new("serving")
            .shares(500)
            .latency_sensitive(true)
    );
    let background = executor.create_task_queue(
        TaskQueueConfig::new("background").shares(1000)
    );

    serving.spawn(handle_requests()).detach();
    background.spawn(compaction_loop()).detach();
}

async fn handle_requests() { /* ... */ }
async fn compaction_loop() { /* ... */ }
```

Key behaviors:

- **Shares control CPU proportion**, latency-sensitive controls **scheduling delay**.
  A group with low shares but `latency_sensitive(true)` gets polled first but
  still accumulates vruntime faster (less total CPU time).
- **Multiple latency-sensitive groups** are ordered by vruntime among themselves.
- **No starvation**: non-sensitive groups make progress once all latency-sensitive
  groups are drained. Worst-case delay is bounded by the sum of latency-sensitive
  groups' preemption budgets.

## Blocking Work

Some operations are inherently blocking and cannot be made async: CPU-bound
computation, legacy library calls, or filesystem operations not supported by
io_uring. `spawn_blocking` offloads such work to a dedicated thread and returns
a future that resolves when the work completes.

### `spawn_blocking` — Simple Offloading

Each call spawns a fresh thread. No thread pool is maintained — this is
appropriate for infrequent blocking operations:

```rust
use rivio::prelude::*;

#[rivio::main]
async fn main() {
    let hash = rivio::spawn_blocking(|| {
        // CPU-bound work that would stall the executor
        (0..1_000_000u64).sum::<u64>()
    }).await;

    assert_eq!(hash, Ok(499_999_500_000));
}
```

### `blocking_handle` — Custom Thread Pool Integration

For high-frequency offloading, use `blocking_handle` with a user-managed thread
pool (e.g., rayon). It returns a future/completer pair — the completer can be
sent to any thread:

```rust
use rivio::prelude::*;
use rivio::blocking::blocking_handle;

#[rivio::main]
async fn main() {
    let (handle, completer) = blocking_handle::<u64>();

    // Could be rayon::spawn, threadpool::execute, etc.
    std::thread::spawn(move || {
        let result = expensive_computation();
        completer.complete(result);
    });

    let result = handle.await;
    assert_eq!(result, Ok(42));
}

fn expensive_computation() -> u64 { 42 }
```

### When to Use Each API

| Scenario | API |
|----------|-----|
| Infrequent blocking call | `spawn_blocking` |
| Already have a thread pool (rayon, threadpool) | `blocking_handle` |
| Bridging C library callbacks | `blocking_handle` |
| CPU-bound work that happens rarely | `spawn_blocking` |
| High-throughput work offloading | `blocking_handle` + rayon |

**Warning:** `spawn_blocking` spawns a thread per call. If you find yourself
calling it in a hot loop, switch to `blocking_handle` with a shared thread pool.

## The block_on Loop (Internals)

Understanding the internal loop helps when debugging or reasoning about task
scheduling. Each iteration of `block_on` does:

```text
1. Poll the root future
   +-- If Ready --> return result

2. Poll all ready tasks from the TaskList
   +-- Tasks that complete are removed

3. Re-provide buffers to kernel (for multishot operations)

4. Submit pending SQEs and poll for CQEs (Uring::poll)
   +-- Each CQE triggers Op::complete() --> wakers fire --> tasks become ready

5. If no progress was made --> Uring::poll_wait (blocks until CQE arrives)

6. Goto 1
```

Key insight: the executor only blocks (step 5) when there is nothing to do.
As long as tasks are ready or CQEs arrive, it spins without sleeping.

## ExecutorFlags

Flags control executor behavior:

| Flag | Effect |
|------|--------|
| `AWAIT_IO` | (Default) Wait for all in-flight operations to complete before `block_on` returns. This enables graceful shutdown. |
| `NO_PROBE` | Skip the initial kernel capability probe. Useful when you know your kernel supports all needed operations. |

## Multi-Threaded Patterns

For high-throughput servers, run one executor per OS thread. Each thread is
fully independent — no shared state, no contention:

```rust
use rivio::prelude::*;

// Each thread gets its own executor and io_uring ring
let handles: Vec<_> = (0..2)
    .map(|i| {
        std::thread::spawn(move || {
            let executor = Executor::new().unwrap();
            executor.block_on(async move {
                // Each thread does its own work independently
                i * 10
            }).unwrap()
        })
    })
    .collect();

let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
assert_eq!(results.len(), 2);
```

In production, distribute work across threads using `SO_REUSEPORT` (kernel
load-balances incoming connections) or application-level partitioning.

## ExecutorPool

For multi-threaded deployments, `ExecutorPool` encapsulates the thread-per-core
pattern with proper configuration, thread naming, and CPU affinity:

```rust
use rivio::executor::ExecutorPool;

ExecutorPool::builder()
    .num_threads(4)
    .before(|builder| {
        builder.io_memory(65536);
    })
    .thread_name("worker")
    .pin_to_cores(true)
    .run(|thread_id| async move {
        // Each thread runs independently with its own executor
        println!("Thread {thread_id} running");
    })
    .unwrap();
```

### Builder Options

| Option | Default | Description |
|--------|---------|-------------|
| `num_threads(n)` | Available CPUs | Number of worker threads |
| `before(hook)` | None | Hook called per-thread with `&mut ExecutorBuilder` |
| `thread_name(prefix)` | `"rivio-worker"` | Thread name prefix (`"{prefix}-{index}"`) |
| `pin_to_cores(bool)` | `false` | Pin thread *i* to CPU core *i* via `sched_setaffinity` |
| `shared_sqpoll(config)` | None | Share a single SQPOLL kernel thread across all rings |

### Lifecycle

`run()` blocks the calling thread until all threads complete. If any thread
panics or its executor encounters an error, `run` returns all errors collected
into a single `Report<[Error]>`.

For graceful shutdown, use [`rivio::signal::shutdown()`] which awaits
`SIGINT` or `SIGTERM` asynchronously via `io_uring`. Because each thread
runs its own executor, each thread creates its own signal listener:

```rust,no_run
use rivio::executor::ExecutorPool;
use rivio::signal;
use futures_util::FutureExt;

ExecutorPool::builder()
    .num_threads(2)
    .run(|_| async {
        // Run work until a shutdown signal arrives
        rivio::select_biased! {
            _ = signal::shutdown().fuse() => {
                println!("Received shutdown signal");
            }
            // _ = serve_requests().fuse() => {}
        }
    })
    .unwrap();
```

### CPU Pinning

When `pin_to_cores(true)` is set, each thread is bound to the CPU core
matching its index. If a core is unavailable (e.g., index exceeds the
number of online cores), a warning is logged and the thread continues
unpinned. This is useful for latency-sensitive workloads where cache
locality matters.

### `#[rivio::pool]` Macro

For the common case where every thread runs the same async entry point,
the `#[rivio::pool]` attribute macro eliminates the builder boilerplate:

```rust,no_run
#[rivio::pool(num_threads = 4, pin_to_cores)]
async fn main(thread_index: usize) {
    println!("Thread {thread_index} running");
}
```

This is equivalent to manually constructing an `ExecutorPoolBuilder` and
calling `.run()`. All builder options are available as
macro attributes:

| Attribute | Description | Default |
|-----------|-------------|---------|
| `num_threads = N` | Number of worker threads | `available_parallelism()` |
| `thread_name = "prefix"` | Thread name prefix | `"rivio-worker"` |
| `pin_to_cores` | Enable CPU core pinning | `false` |
| `before = path` | Function called per-thread with `&mut ExecutorBuilder` | None |
| `shared_sqpoll = expr` | Enable shared SQPOLL with given config | None |

A `before` hook configures each executor before it starts. It runs inside
each spawned thread with a fresh `ExecutorBuilder`:

```rust,no_run
use rivio::executor::ExecutorBuilder;

fn setup(builder: &mut ExecutorBuilder) {
    builder.io_memory(65536);
    builder.preemption_budget(64);
}

#[rivio::pool(num_threads = 8, pin_to_cores, before = setup)]
async fn main(thread_index: usize) {
    println!("Thread {thread_index} running");
}
```

A `before_pool` hook allows pool-level configuration. The hook receives
`&mut ExecutorPoolBuilder` and its return value is cloned to each thread:

```rust,no_run
use rivio::executor::ExecutorPoolBuilder;

#[derive(Clone)]
struct ServerConfig {
    port_base: u16,
}

fn setup(builder: &mut ExecutorPoolBuilder) -> ServerConfig {
    builder.pin_to_cores(true);
    ServerConfig { port_base: 8080 }
}

#[rivio::pool(num_threads = 8, before_pool = setup)]
async fn main(thread_index: usize, config: ServerConfig) {
    let port = config.port_base + thread_index as u16;
    println!("Thread {thread_index} listening on port {port}");
}
```

## Related Topics

- [Architecture](architecture.md) — thread-per-core design philosophy
- [Async Bridge](async-bridge.md) — how OpFuture/OpStream interact with the executor loop
- [Memory Management](memory.md) — configuring I/O memory via the builder

## External References

- [io_uring_submit_and_get_events](https://man.archlinux.org/man/io_uring_submit_and_get_events.3)
- [Rust async book — Executors](https://rust-lang.github.io/async-book/02_execution/04_executor.html)
- [Intrusive collections crate](https://docs.rs/intrusive-collections/)
