# Channels

Async primitives for task-to-task communication within a single thread.

## Why Async Channels?

Tasks running on a rivio executor need to exchange data. While synchronization
primitives like `Mutex` protect shared state, channels provide a dedicated
communication path — one task sends, another receives, with clear ownership
transfer and no shared mutable state.

rivio's channels are optimized for the thread-per-core model:

- **`!Send` and `!Sync`** — designed for same-thread communication with zero
  atomic operations. No `Arc`, no `T: Send` bounds, no cache-line contention.
- **Zero-cost when uncontended** — sending to a channel with available capacity
  is a simple buffer push with no synchronization overhead.
- **Integrated with futures** — receivers implement `Stream`, senders implement
  `Sink`, and all async operations implement `FusedFuture`.

## Overview

| Channel | Producers | Consumers | Semantics |
|---------|-----------|-----------|-----------|
| [`mpsc`](#mpsc--work-queues-and-pipelines) | Many | One | Bounded or unbounded FIFO queue |
| [`oneshot`](#oneshot--single-value-communication) | One | One | Single value, consumed once |
| [`broadcast`](#broadcast--publish-to-all-subscribers) | Many | Many | Bounded ring buffer, all receivers see every message |
| [`watch`](#watch--latest-value-observation) | One | Many | Retains only the latest value |

## MPSC — Work Queues and Pipelines

Use `mpsc` when multiple producer tasks feed work into a single consumer. The
bounded variant provides backpressure — senders wait when the channel is full,
preventing unbounded memory growth:

```rust
use std::rc::Rc;
use rivio::prelude::*;
use rivio::channel::mpsc;

#[rivio::main]
async fn main() {
    // Bounded channel: at most 4 items buffered
    let (tx, rx) = mpsc::channel(4);

    // Spawn producers
    for i in 0..3 {
        let tx = tx.clone();
        rivio::spawn(async move {
            tx.send(i * 10).await.unwrap();
        }).detach();
    }
    drop(tx); // Close the original sender

    // Consume all messages
    let mut results = Vec::new();
    while let Ok(value) = rx.recv().await {
        results.push(value);
    }
    assert_eq!(results.len(), 3);
}
```

### Bounded vs Unbounded

- **`mpsc::channel(capacity)`** — bounded channel. `send().await` waits when the
  buffer is full. Use this when you want backpressure to slow down producers.
- **`mpsc::unbounded()`** — unbounded channel. `try_send()` always succeeds
  (buffer grows as needed). Use this for fire-and-forget patterns where blocking
  producers is unacceptable.

### Non-Blocking Operations

`try_send` and `try_recv` return immediately without waiting:

```rust
use rivio::channel::mpsc;

let (tx, rx) = mpsc::channel::<i32>(2);

tx.try_send(1).unwrap();
tx.try_send(2).unwrap();
assert!(tx.try_send(3).is_err()); // Full

assert_eq!(rx.try_recv().unwrap(), 1);
assert_eq!(rx.try_recv().unwrap(), 2);
```

### Stream and Sink Integration

`Receiver` implements `Stream` and `Sender` implements `Sink`, allowing
integration with the `futures` ecosystem:

```rust
use rivio::prelude::*;
use rivio::channel::mpsc;
use futures_util::{StreamExt, SinkExt};

#[rivio::main]
async fn main() {
    let (mut tx, rx) = mpsc::channel(8);

    // Use Sink interface
    tx.send(42).await.unwrap();
    drop(tx);

    // Use Stream interface
    let values: Vec<_> = rx.collect().await;
    assert_eq!(values, vec![42]);
}
```

## Oneshot — Single-Value Communication

Use `oneshot` for request-response patterns where one task needs exactly one
result from another. The sender consumes itself on send — it cannot be reused:

```rust
use rivio::prelude::*;
use rivio::channel::oneshot;

#[rivio::main]
async fn main() {
    let (tx, rx) = oneshot::channel();

    rivio::spawn(async move {
        // Compute a result and send it back
        let result = expensive_computation().await;
        tx.send(result).unwrap();
    }).detach();

    // Wait for the result
    let value = rx.await.unwrap();
    assert_eq!(value, 42);
}

async fn expensive_computation() -> i32 {
    42
}
```

The sender is not cloneable — only one task can send a value. If the sender is
dropped without sending, the receiver resolves with `RecvError`.

### Non-Blocking Check

```rust
use rivio::channel::oneshot;

let (tx, rx) = oneshot::channel::<i32>();
assert!(rx.try_recv().is_err()); // Nothing sent yet

tx.send(99).unwrap();
assert_eq!(rx.try_recv().unwrap(), 99);
```

## Broadcast — Publish to All Subscribers

Use `broadcast` when every receiver must see every message. The channel uses a
bounded ring buffer — when it fills up, the oldest message is dropped and slow
receivers are notified they missed messages:

```rust
use rivio::prelude::*;
use rivio::channel::broadcast;

#[rivio::main]
async fn main() {
    let (tx, mut rx1) = broadcast::channel(16);
    let mut rx2 = tx.subscribe();

    tx.send("shutdown").unwrap();

    // Both receivers see the message
    assert_eq!(rx1.recv().await.unwrap(), "shutdown");
    assert_eq!(rx2.recv().await.unwrap(), "shutdown");
}
```

### Key Semantics

- **`T: Clone` required** — each receiver gets its own clone of the value.
- **New subscribers start fresh** — `subscribe()` creates a receiver that only
  sees messages sent *after* it was created, not buffered history.
- **Non-blocking sends** — `send()` never waits. If the buffer is full, the
  oldest message is silently dropped.

### Lagging Receivers

When a receiver falls behind and its next message has been overwritten, `recv()`
returns a `Lagged(n)` error indicating how many messages were missed. The
receiver's cursor advances to the oldest available message:

```rust
use rivio::prelude::*;
use rivio::channel::broadcast;
use rivio::channel::BroadcastRecvError;

#[rivio::main]
async fn main() {
    let (tx, mut rx) = broadcast::channel(2); // Small buffer

    // Send more messages than the buffer can hold
    tx.send(1).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap(); // Overwrites message 1

    // Receiver missed message 1
    match rx.recv().await {
        Err(BroadcastRecvError::Lagged(n)) => assert_eq!(n, 1),
        other => panic!("expected Lagged, got {:?}", other),
    }

    // Subsequent reads succeed from the oldest available
    assert_eq!(rx.recv().await.unwrap(), 2);
    assert_eq!(rx.recv().await.unwrap(), 3);
}
```

## Watch — Latest-Value Observation

Use `watch` when receivers only care about the *most recent* value, not the full
history. Intermediate updates are skipped — ideal for configuration, status flags,
or progress reporting:

```rust
use rivio::prelude::*;
use rivio::channel::watch;

#[rivio::main]
async fn main() {
    let (tx, mut rx) = watch::channel("disconnected");

    rivio::spawn(async move {
        tx.send("connecting").unwrap();
        tx.send("connected").unwrap();
    }).detach();

    // Wait for a change, then read the latest value
    rx.changed().await.unwrap();
    let status = rx.get_and_update();
    // May be "connecting" or "connected" — intermediate values can be skipped
    assert!(status == "connecting" || status == "connected");
}
```

### Reading the Current Value

```rust
use rivio::channel::watch;

let (tx, mut rx) = watch::channel(0);

// borrow() returns a reference without marking as seen
assert_eq!(*rx.borrow(), 0);
assert!(!rx.has_changed()); // No change since creation

tx.send(42).unwrap();
assert!(rx.has_changed()); // Value updated

// borrow_and_update() returns a reference AND marks as seen
assert_eq!(*rx.borrow_and_update(), 42);
assert!(!rx.has_changed()); // Acknowledged
```

### Modifying In Place

`send_modify` updates the value without needing to construct a new one. Unlike
`send()`, it does not fail when no receivers exist — useful for unconditional
state updates:

```rust
use rivio::channel::watch;

let (tx, mut rx) = watch::channel(vec![1, 2, 3]);

tx.send_modify(|v| v.push(4));
assert_eq!(*rx.borrow(), vec![1, 2, 3, 4]);
```

### Borrow Safety

**Important**: `borrow()` and `borrow_and_update()` return a `Ref` that holds an
immutable borrow of the internal value. Do **not** hold this reference across an
`.await` point — if another task calls `send()` while the borrow is held, the
program will panic.

Use `get()` or `get_and_update()` (which clone the value) when you need to work
with the value across `.await` points:

```rust
use rivio::prelude::*;
use rivio::channel::watch;

#[rivio::main]
async fn main() {
    let (tx, mut rx) = watch::channel(String::from("initial"));

    // Safe: get() clones and releases the borrow immediately
    let value = rx.get();
    some_async_work(&value).await;

    // UNSAFE pattern (would panic if sender updates concurrently):
    // let borrowed = rx.borrow();
    // some_async_work(&borrowed).await; // DON'T DO THIS
}

async fn some_async_work(s: &str) {}
```

## Common Guarantees

All channel types in rivio share these properties:

**Closure detection** — When all senders are dropped, receivers get a clear error
(`RecvError` or stream termination). When all receivers are dropped, senders get
`SendError` with the unsent value returned for recovery.

**Cancellation safety** — Dropping a send or receive future mid-operation never
loses a message or corrupts channel state. You can safely use channels in
`select!` branches.

**FusedFuture and FusedStream** — All async operations implement `FusedFuture`.
MPSC and broadcast receivers implement `FusedStream`. This makes them safe to use
directly in `select!` and `select_biased!` without `.fuse()`.

**Error recovery** — `SendError<T>` and `TrySendError<T>` return the unsent value,
allowing the caller to retry or handle the failure without losing data.

## Differences from tokio

| Aspect | rivio | tokio |
|--------|--------|-------|
| Thread safety | `!Send`, `!Sync` — single-thread only | `Send + Sync` — works across threads |
| Overhead | Zero atomics, cell-based | Atomic operations on every send/recv |
| `T: Send` bound | Not required | Required for all channel values |
| MPSC `Sender` | Implements `Sink` | Does not implement `Sink` |
| Broadcast lag | Returns `Lagged(n)` error | Returns `Lagged(n)` error (same) |
| Watch `send_modify` | Never fails (no receivers OK) | Never fails (same) |
| Watch borrow | Panics if held across `.await` during send | Uses `RwLock` (blocks sender) |

**When to choose rivio's channels**: always, when communicating between tasks on
the same rivio executor thread. They have lower overhead and don't require
`T: Send`. Use `tokio::sync` channels only when communicating across executor
threads (rare in thread-per-core designs).

## Cross-Thread Channels

rivio's built-in channels are `!Send` and designed for same-thread communication.
When you need to pass messages between executor threads, you can use cross-thread
channel implementations from the broader ecosystem. These use atomic operations and
require `T: Send`, making them more expensive, but they enable communication across
thread boundaries:

- [`crossbeam-channel`](https://docs.rs/crossbeam-channel) — bounded and unbounded
  MPMC channels with excellent performance
- [`flume`](https://docs.rs/flume) — fast MPMC channel with both sync and async
  interfaces
- [`tokio::sync::mpsc`](https://docs.rs/tokio/latest/tokio/sync/mpsc/) — async MPSC
  channel that works across threads (`Send + Sync`)
- [`kanal`](https://docs.rs/kanal) — high-performance channel with sync and async
  APIs

Use these when tasks on different executor threads must communicate directly. In
most thread-per-core designs this is rare — prefer same-thread channels wherever
possible.

## Related Topics

- [Synchronization](synchronization.md) — Mutex, Semaphore, and other sync primitives
- [Concurrency Combinators](concurrency.md) — composing futures with select/join
- [Executor & Tasks](executor.md) — spawning tasks and task lifecycle
- [Architecture](architecture.md) — thread-per-core design philosophy
