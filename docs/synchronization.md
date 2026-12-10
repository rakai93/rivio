# Synchronization Primitives

Async-aware locks, semaphores, and signaling for single-threaded task coordination.

## Why Thread-Local Synchronization?

In async code, multiple tasks share a single thread and yield at `.await` points.
Standard library locks (`std::sync::Mutex`) cannot be used across `.await` because
they block the entire thread — starving all other tasks. Async runtimes need locks
that **yield** the current task while waiting, allowing others to make progress.

rivio's synchronization primitives are purpose-built for its thread-per-core
model:

- **`!Send` and `!Sync`** — they live on a single thread and never need atomic
  operations. This eliminates the overhead of `AtomicUsize` counters and
  cache-line bouncing that multi-threaded locks require.
- **Zero-cost when uncontended** — acquiring an available lock is a simple cell
  check with no synchronization overhead.
- **FIFO fairness** — waiters are always served in the order they arrived, making
  latency predictable.

## Overview

| Primitive | Purpose |
|-----------|---------|
| [`Mutex<T>`](#mutex--protecting-shared-state) | Exclusive access to shared state across `.await` points |
| [`Latch`](#latch--one-shot-broadcast-signal) | One-shot broadcast signal — once triggered, stays triggered forever |
| [`Notify`](#notify--signaling-between-tasks) | Signal one or all waiting tasks |
| [`Semaphore`](#semaphore--limiting-concurrency) | Limit the number of concurrent operations |
| [`RwLock<T>`](#rwlock--concurrent-readers-exclusive-writers) | Multiple readers or one exclusive writer |
| [`OnceCell<T>`](#oncecell--async-lazy-initialization) | Initialize a value exactly once, asynchronously |
| [`Barrier`](#barrier--synchronizing-n-tasks) | Wait until N tasks arrive before any proceed |

## Mutex — Protecting Shared State

Use `Mutex` when multiple tasks need exclusive access to shared data. Unlike
`std::sync::Mutex`, it can be held across `.await` points without blocking the
thread:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::Mutex;

#[rivio::main]
async fn main() {
    let data = Rc::new(Mutex::new(Vec::new()));

    let data2 = data.clone();
    rivio::spawn(async move {
        let mut guard = data2.lock().await;
        guard.push("from task");
    }).detach();

    let mut guard = data.lock().await;
    guard.push("from main");
    drop(guard);

    // After both tasks run, data contains both entries
    assert_eq!(data.lock().await.len(), 2);
}
```

`try_lock()` provides a non-blocking fast path when you want to avoid waiting:

```rust
use rivio::sync::Mutex;

let mutex = Mutex::new(42);
if let Some(guard) = mutex.try_lock() {
    println!("got it: {}", *guard);
}
```

### Owned Guards

When a guard must outlive the borrow of the mutex (for example, when returned
from a function or stored in a struct), use `lock_owned()` with an `Rc<Mutex<T>>`:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::{Mutex, OwnedMutexGuard};

#[rivio::main]
async fn main() {
    let mutex = Rc::new(Mutex::new(0));
    let guard: OwnedMutexGuard<i32> = mutex.clone().lock_owned().await;
    // guard holds an Rc to the mutex — no lifetime constraints
    assert_eq!(*guard, 0);
}
```

### Priority Locking

When a latency-sensitive task must not be starved by bulk work holding the same
lock, use `lock_prioritized()`. Prioritized waiters are woken **before** normal
`lock()` waiters when the lock becomes available:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::Mutex;

#[rivio::main]
async fn main() {
    let mutex = Rc::new(Mutex::new(Vec::new()));

    // Spawn several "bulk" tasks that acquire with normal priority.
    for i in 0..4 {
        let m = mutex.clone();
        rivio::spawn(async move {
            let mut guard = m.lock().await;
            guard.push(format!("bulk-{i}"));
        }).detach();
    }

    // This task jumps ahead of any queued bulk waiters.
    let mut guard = mutex.lock_prioritized().await;
    guard.push("priority".into());
}
```

Among multiple prioritized waiters, the most recently registered one is served
first (LIFO within the priority tier). Normal `lock()` waiters remain FIFO among
themselves.

An owned variant, `lock_prioritized_owned()`, is also available for cases where
the guard must be `'static`.

## Latch — One-Shot Broadcast Signal

A `Latch` is a one-shot coordination primitive: once triggered it stays triggered
forever. All current waiters are woken, and all future calls to `triggered()`
resolve immediately. Unlike `Notify`, which is re-armable and forgets past signals,
a `Latch` permanently remembers that it fired.

Wrap in `Rc<Latch>` for shared ownership across tasks — same pattern as `Mutex`,
`Semaphore`, and all other rivio sync primitives.

### Use Cases

- **Graceful shutdown**: create an `Rc<Latch>`, share it with each spawned
  connection handler, and trigger it when a shutdown signal arrives.
  Every handler sees the trigger and begins draining.
- **Initialization gates**: tasks wait on a `Latch` until a one-time setup step
  completes. Late-arriving tasks proceed immediately.
- **Feature flags / one-time events**: signal that a state transition has occurred
  (leader elected, config loaded, etc.) so all observers can react.

### Example: Coordinated Shutdown

```rust
use std::rc::Rc;

use rivio::prelude::*;
use rivio::sync::Latch;

#[rivio::main]
async fn main() {
    let shutdown = Rc::new(Latch::new());

    // Spawn workers that each watch for the shutdown signal.
    let mut handles = Vec::new();
    for i in 0..3 {
        let signal = shutdown.clone();
        handles.push(rivio::spawn(async move {
            signal.triggered().await;
            i
        }));
    }

    // Trigger shutdown — all workers wake and return.
    shutdown.trigger();

    let results: Vec<_> = rivio::join_vec(handles).await;
    assert_eq!(results.len(), 3);
}
```

### Late Subscribers

A key property of `Latch` is that subscribers created after the trigger still
resolve immediately:

```rust
use rivio::prelude::*;
use rivio::sync::Latch;

#[rivio::main]
async fn main() {
    let latch = Latch::new();
    latch.trigger();

    // This future was created AFTER the trigger — it resolves on first poll.
    latch.triggered().await;
}
```

### Owned Futures

`triggered_owned()` consumes an `Rc<Latch>` and returns a `'static` future.
Use it when the future must be moved into a spawned task:

```rust
use std::rc::Rc;

use rivio::prelude::*;
use rivio::sync::Latch;

#[rivio::main]
async fn main() {
    let latch = Rc::new(Latch::new());

    // triggered_owned() consumes the Rc clone — the future is 'static.
    let fut = latch.clone().triggered_owned();
    let handle = rivio::spawn(async move {
        fut.await;
        "done"
    });

    latch.trigger();
    assert_eq!(handle.await, "done");
}
```

| Method | Receiver | Lifetime | Use when |
|--------|----------|----------|----------|
| `triggered()` | `&self` | Borrows the `Latch` | Future stays in current scope (e.g., `select!` arm) |
| `triggered_owned()` | `Rc<Self>` | `'static` | Future is moved into a spawned task or stored in a struct |

### Differences from Notify

| | `Notify` | `Latch` |
|---|----------|---------|
| Re-triggerable | Yes (`notify_one` / `notify_all` can be called repeatedly) | No — `trigger()` after the first is a no-op |
| Remembers signals | `notify_one` stores one pending; `notify_all` stores nothing | Always — once triggered, stays triggered |
| Late subscribers | Must register before the signal fires | Resolve immediately if already triggered |
| Shared ownership | `Rc<Notify>` | `Rc<Latch>` |
| Use case | Repeated event signaling | One-time coordination (shutdown, init gates) |

## Notify — Signaling Between Tasks

`Notify` enables one task to signal another without sharing data. It works like
a condition variable without requiring a mutex:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::Notify;

#[rivio::main]
async fn main() {
    let notify = Rc::new(Notify::new());
    let notify2 = notify.clone();

    let handle = rivio::spawn(async move {
        // Wait until signaled
        notify2.notified().await;
        "woke up"
    });

    // Signal the waiting task
    notify.notify_one();
    assert_eq!(handle.await, "woke up");
}
```

### notify_one vs notify_all

- **`notify_one()`** wakes exactly one waiting task in FIFO order. If no task is
  currently waiting, the notification is stored and consumed by the next call to
  `notified().await` — no signal is lost.
- **`notify_all()`** wakes all currently waiting tasks. Unlike `notify_one`, it
  does **not** store a pending notification — if no task is waiting, the call has
  no effect.

This makes `Notify` well-suited for producer/consumer patterns where a producer
signals that work is available.

## Semaphore — Limiting Concurrency

`Semaphore` controls how many tasks can access a resource simultaneously. This is
useful for connection pools, rate limiting, or capping parallel operations:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::Semaphore;

#[rivio::main]
async fn main() {
    // Allow at most 3 concurrent operations
    let sem = Rc::new(Semaphore::new(3));

    let mut handles = Vec::new();
    for i in 0..5 {
        let sem = sem.clone();
        handles.push(rivio::spawn(async move {
            let _permit = sem.acquire_owned().await;
            // At most 3 tasks reach here concurrently
            i
        }));
    }

    for handle in handles {
        handle.await;
    }
}
```

### Dynamic Capacity

`add_permits(n)` grows the semaphore at runtime — useful for scaling a resource
pool without recreating the semaphore:

```rust
use rivio::sync::Semaphore;

let sem = Semaphore::new(2);
assert_eq!(sem.available_permits(), 2);

sem.add_permits(3);
assert_eq!(sem.available_permits(), 5);
```

### Priority Acquisition

When a latency-sensitive task must not be starved by bulk work sharing the same
semaphore, use `acquire_prioritized()`. Prioritized waiters are woken **before**
normal `acquire()` waiters when a permit becomes available:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::Semaphore;

#[rivio::main]
async fn main() {
    let sem = Rc::new(Semaphore::new(3));

    // Spawn several "bulk" tasks that acquire with normal priority.
    for i in 0..4 {
        let s = sem.clone();
        rivio::spawn(async move {
            let _permit = s.acquire().await;
        }).detach();
    }

    // This task jumps ahead of any queued bulk waiters.
    let _permit = sem.acquire_prioritized().await;
}
```

Among multiple prioritized waiters, the most recently registered one is served
first (LIFO within the priority tier). Normal `acquire()` waiters remain FIFO
among themselves.

An owned variant, `acquire_prioritized_owned()`, is also available for cases
where the guard must be `'static`.

## RwLock — Concurrent Readers, Exclusive Writers

`RwLock` allows multiple tasks to read shared data concurrently, but grants
exclusive access for writes. Use it when reads are frequent and writes are rare:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::RwLock;

#[rivio::main]
async fn main() {
    let lock = Rc::new(RwLock::new(vec![1, 2, 3]));

    // Multiple readers can access concurrently
    let r1 = lock.read().await;
    let r2 = lock.read().await;
    assert_eq!(&*r1, &[1, 2, 3]);
    assert_eq!(&*r2, &[1, 2, 3]);
    drop(r1);
    drop(r2);

    // Writers get exclusive access
    let mut w = lock.write().await;
    w.push(4);
    assert_eq!(&*w, &[1, 2, 3, 4]);
}
```

### Write-Preferring Policy

rivio's `RwLock` is **write-preferring**: when a writer is waiting, new readers
queue behind it rather than acquiring immediately. This prevents writer starvation
in read-heavy workloads.

Consequence: `try_read()` returns `None` if a writer is waiting, even when no
writer currently holds the lock. This ensures writers make progress.

## OnceCell — Async Lazy Initialization

`OnceCell` initializes a value exactly once, even when multiple tasks race to
initialize it. Only one initializer runs — others wait for it to complete:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::OnceCell;

#[rivio::main]
async fn main() {
    let config = Rc::new(OnceCell::new());
    let config2 = config.clone();

    // Both tasks try to initialize — only one runs the closure
    let h1 = rivio::spawn(async move {
        config2.get_or_init(|| async { load_config().await }).await
    });

    let value = config.get_or_init(|| async { load_config().await }).await;
    assert_eq!(*value, 42);
}

async fn load_config() -> i32 {
    42
}
```

### Fallible Initialization with Retry

`get_or_try_init` supports initialization that can fail. On failure, the cell
remains uninitialized and a subsequent call can retry:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::OnceCell;

#[rivio::main]
async fn main() {
    let cell: OnceCell<String> = OnceCell::new();

    // First attempt fails
    let result = cell.get_or_try_init(|| async {
        Err("not ready")
    }).await;
    assert!(result.is_err());
    assert!(cell.get().is_none()); // Still empty — can retry

    // Second attempt succeeds
    let value = cell.get_or_try_init(|| async {
        Ok(String::from("ready"))
    }).await.unwrap();
    assert_eq!(value, "ready");
}
```

## Barrier — Synchronizing N Tasks

A `Barrier` is a rendezvous point: all N tasks must arrive before any can proceed.
This is useful for phased computations where all workers must complete one stage
before starting the next:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::sync::Barrier;

#[rivio::main]
async fn main() {
    let barrier = Rc::new(Barrier::new(3));
    let mut handles = Vec::new();

    for i in 0..3 {
        let barrier = barrier.clone();
        handles.push(rivio::spawn(async move {
            // Phase 1: each task does its work
            let phase1_result = i * 10;

            // Wait for all tasks to finish phase 1
            let wait_result = barrier.wait().await;

            // Phase 2: all tasks proceed together
            (phase1_result, wait_result.is_leader())
        }));
    }

    let results: Vec<_> = rivio::join_vec(handles).await;
    // Exactly one task is the leader
    assert_eq!(results.iter().filter(|(_, leader)| *leader).count(), 1);
}
```

### Leader Election

Exactly one task per barrier generation is designated the **leader** — the last
task to arrive. Use `BarrierWaitResult::is_leader()` to run one-time setup between
phases (resetting shared state, logging progress, etc.).

### Cyclic Reuse

The barrier resets automatically after all tasks pass through. It can be reused
for multiple phases without creating new instances.

## Common Guarantees

All synchronization primitives in rivio share these properties:

**FIFO ordering** — Waiters are always served in the order they called
`lock()` / `acquire()` / `notified()`. The first task to wait is the first to be
woken. This makes latency predictable and prevents starvation.

**Cancellation safety** — Dropping an acquire future (e.g., because a `select!`
branch won) never loses a permit, notification, or lock grant. Resources are
always returned to the pool for the next waiter.

**FusedFuture** — All acquire futures implement `FusedFuture`, making them safe
to use with `select!` and `select_biased!`:

```rust
use std::rc::Rc;
use std::time::Duration;
use rivio::prelude::*;
use rivio::sync::Mutex;
use rivio::time::Timer;

#[rivio::main]
async fn main() {
    let mutex = Rc::new(Mutex::new(0));

    // No .fuse() needed — both futures implement FusedFuture natively
    rivio::select_biased! {
        guard = mutex.lock() => {
            // Acquired the lock
            assert_eq!(*guard, 0);
        }
        _ = Timer::new(Duration::from_secs(5)) => {
            // Timed out waiting for the lock
        }
    }
}
```

## Owned vs Borrowed Guards

Each lock type offers two guard variants:

| Variant | Lifetime | Requires | Use when |
|---------|----------|----------|----------|
| `MutexGuard<'a, T>` | Borrows the lock | `&Mutex<T>` | Guard does not outlive the local scope |
| `OwnedMutexGuard<T>` | Owns an `Rc` | `Rc<Mutex<T>>` | Guard is stored in a struct, returned from a function, or moved into a spawned task |

The same pattern applies to `SemaphoreGuard` / `OwnedSemaphoreGuard` and
`RwLockReadGuard` / `OwnedRwLockReadGuard` / `RwLockWriteGuard` /
`OwnedRwLockWriteGuard`.

**Rule of thumb**: use borrowed guards by default. Switch to owned guards when
the compiler complains about lifetimes — typically when crossing a `spawn`
boundary or storing the guard in a longer-lived data structure.

## Differences from tokio

| Aspect | rivio | tokio |
|--------|--------|-------|
| Thread safety | `!Send`, `!Sync` — single-thread only | `Send + Sync` — works across threads |
| Overhead | Zero atomics, cell-based | Atomic operations on every acquire/release |
| Waiter ordering | Strict FIFO | Randomized (to avoid contention patterns) |
| RwLock policy | Write-preferring | Fair (readers and writers treated equally) |
| OnceCell failure | Retryable — cell resets on error | Not retryable — error is final |
| Barrier | Cyclic with leader election | Separate `tokio::sync::Barrier` with similar semantics |

**When to choose rivio's primitives**: always, when running on a rivio executor.
They are optimized for the single-threaded model and have lower overhead. Use
`std::sync` or `tokio::sync` only for state shared between executor threads (rare
in thread-per-core designs).

## Cross-Thread Synchronization

rivio's built-in primitives are `!Send` and designed for same-thread coordination.
When you need to synchronize state or signal across executor threads, you can use
cross-thread implementations from the standard library or external crates. These
rely on atomic operations and OS futexes, making them more expensive, but they work
across thread boundaries:

- [`std::sync::Mutex`](https://doc.rust-lang.org/std/sync/struct.Mutex.html) and
  [`std::sync::RwLock`](https://doc.rust-lang.org/std/sync/struct.RwLock.html) —
  blocking locks (do not hold across `.await` points)
- [`tokio::sync::Mutex`](https://docs.rs/tokio/latest/tokio/sync/struct.Mutex.html)
  — async mutex that is `Send + Sync` and safe across `.await` points
- [`parking_lot`](https://docs.rs/parking_lot) — faster drop-in replacements for
  `std::sync` locks with smaller footprint
- [`arc-swap`](https://docs.rs/arc-swap) — lock-free atomic swaps of `Arc` values,
  ideal for read-heavy shared configuration

Use these when state must be shared between executor threads. In most thread-per-core
designs this is rare — prefer same-thread primitives wherever possible.

## Related Topics

- [Channels](channels.md) — MPSC, oneshot, broadcast, watch for task-to-task communication
- [Concurrency Combinators](concurrency.md) — composing futures with select/join
- [Executor & Tasks](executor.md) — spawning tasks and task lifecycle
- [Architecture](architecture.md) — thread-per-core design philosophy
