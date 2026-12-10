# Timers & Signals

Kernel-level timers and signalfd-based signal handling.

## What Are Kernel-Level Timers?

Most async runtimes implement timers in userspace: they maintain a timer wheel
or priority queue and check for expired deadlines on each iteration of the event
loop. This works but adds overhead — especially when thousands of timers are
active.

rivio takes a different approach: timers are `io_uring` operations. When you
create a timer, a `IORING_OP_TIMEOUT` SQE is submitted to the kernel. The kernel
manages the deadline internally and produces a CQE when the timeout expires.
This means:

- No userspace timer wheel or polling
- The kernel wakes the executor only when the timer fires
- Timer resolution is limited only by kernel scheduling granularity

## Timer — Sleeping for a Duration

`Timer` is a future that resolves after a given duration. The free function
`sleep` is an alias:

```rust
use std::time::Duration;
use rivio::prelude::*;
use rivio::time::{Timer, sleep};

#[rivio::main]
async fn main() {
    let before = std::time::Instant::now();
    Timer::new(Duration::from_millis(50)).await.unwrap();
    // At least 50ms should have elapsed
    assert!(before.elapsed() >= Duration::from_millis(50));

    // sleep() is equivalent to Timer::new()
    sleep(Duration::from_millis(50)).await.unwrap();
}
```

`Timer::new()` must be called inside an executor context — it panics otherwise,
because it needs access to the io_uring ring to submit the timeout operation.

### Resetting a Timer

A pinned `Timer` can be reset to a new duration without reallocation. This is
useful in read loops where you want to restart an idle timeout after each
successful receive:

```rust,no_run
use std::pin::pin;
use std::time::Duration;
use rivio::prelude::*;
use rivio::time::Timer;

#[rivio::main]
async fn main() {
    let mut timer = pin!(Timer::new(Duration::from_secs(30)));
    // After some event, reset to a new duration:
    timer.as_mut().reset(Duration::from_secs(30));
}
```

## Interval — Periodic Ticks

`Interval` is a stream that fires at a fixed period. Each call to `tick()`
waits for the next tick. The free function `interval()` is a convenience
constructor:

```rust,no_run
use std::pin::pin;
use std::time::Duration;
use rivio::prelude::*;
use rivio::time::interval;

#[rivio::main]
async fn main() {
    let mut ticker = pin!(interval(Duration::from_secs(1)));
    loop {
        ticker.as_mut().tick().await.unwrap();
        // runs once per second
    }
}
```

`Interval` implements `Stream<Item = Result<()>>` and `FusedStream`, so it
integrates with `select!`, `select_biased!`, and other stream combinators.

On kernel 6.0+, the interval uses multishot timeout — a single SQE delivers
all ticks without resubmission. On older kernels, a single-shot timeout is
re-armed after each tick automatically.

## Per-Operation Timeouts

For applying deadlines to specific I/O operations (e.g., "this recv must
complete within 5 seconds"), use the `.timeout()` combinator from the
[Chainable](async-bridge.md) trait:

```rust
use std::time::Duration;
use rivio::prelude::*;
use rivio::op_future::NopFuture;

#[rivio::main]
async fn main() {
    let ex = Executor::current().unwrap();
    // NopFuture completes instantly — well within the 5-second deadline
    NopFuture::new(ex, ())
        .timeout(Duration::from_secs(5))
        .await
        .unwrap();
}
```

This uses `IORING_OP_LINK_TIMEOUT` — the timeout and target operation are linked
in the kernel. If the target completes first, the timeout is cancelled. If the
timeout fires first, the target is cancelled and an `ErrorKind::TimedOut` error
is returned.

## Future Timeouts

For applying a deadline to any async computation (not just a single I/O
operation), use `timeout()`:

```rust
use std::time::Duration;
use rivio::prelude::*;
use rivio::time::{timeout, TimedOut};

#[rivio::main]
async fn main() {
    match timeout(Duration::from_secs(5), do_work()).await {
        Ok(result) => println!("completed: {result:?}"),
        Err(TimedOut) => println!("timed out!"),
    }
}

async fn do_work() -> u32 { 42 }
```

Unlike per-operation timeouts (which use linked SQEs in the kernel),
`timeout()` works at the future level: it polls the inner future and a
`Timer` on each wakeup, biased toward the inner future. Use it when:

- The work spans multiple I/O operations or non-I/O logic
- You want a clean `Result<T, TimedOut>` return type
- The inner future is not a single `Chainable` operation

For single I/O operations, prefer `.timeout(duration)` which is zero-cost
at the kernel level.

## What Is Signal Handling?

Unix signals are asynchronous notifications delivered to a process. Common ones
include:

- `SIGINT` (Ctrl+C) — interrupt from terminal
- `SIGTERM` — termination request (e.g., from systemd during shutdown)
- `SIGUSR1`/`SIGUSR2` — user-defined signals

Traditional signal handling uses unsafe C-style signal handlers that interrupt
the program at arbitrary points. This is error-prone and incompatible with
async Rust.

## rivio's Signal Architecture

rivio handles signals safely by combining two Linux mechanisms:

1. **`sigprocmask`** — blocks the signal so it is not delivered via the default
   handler (which would terminate the process).
2. **`signalfd`** — creates a file descriptor that receives blocked signals as
   readable data.

The signal delivery then integrates naturally with io_uring:

```text
Signal arrives (blocked) → delivered to signalfd → io_uring read completes → future resolves
```

No unsafe signal handlers, no self-pipe trick — signals become regular async
events processed through the same io_uring completion flow as everything else.

## ctrl_c and shutdown — Convenience Functions

The simplest API for graceful shutdown:

```rust
use rivio::prelude::*;
use rivio::signal;

#[rivio::main]
async fn main() {
    // signal::ctrl_c() waits for SIGINT
    // signal::shutdown() waits for SIGINT or SIGTERM
    //
    // In a real program you would select between your server loop and the signal:
    // rivio::select_biased! {
    //     () = serve().fuse() => {},
    //     _ = signal::shutdown().fuse() => {},
    // }

    // For this example, we just demonstrate Signal creation:
    let sig = signal::Signal::new(signal::SignalKind::interrupt()).unwrap();
    // sig.recv().await would block until SIGINT arrives
    drop(sig);
}
```

## Signal — Listening for a Specific Signal

For fine-grained control, create a `Signal` instance directly:

```rust
use rivio::prelude::*;
use rivio::signal::{Signal, SignalKind};

#[rivio::main]
async fn main() {
    // Listen for SIGTERM
    let sig = Signal::new(SignalKind::terminate()).unwrap();
    // In production you would: sig.recv().await?;
    // Here we just verify creation works and drop it.
    drop(sig);
}
```

### SignalKind

| Constructor | Signal |
|-------------|--------|
| `SignalKind::interrupt()` | SIGINT (Ctrl+C) |
| `SignalKind::terminate()` | SIGTERM |

## Signal Blocking Semantics

**Important**: Creating a `Signal` (or calling `ctrl_c()`/`shutdown()`)
permanently blocks the signal in the current thread via `sigprocmask`. The block
persists even after the `Signal` is dropped. This means:

- The default signal disposition (process termination) no longer applies
- The signal is consumed exclusively by the signalfd
- Other threads are unaffected (signal masks are per-thread)

## Graceful Server Shutdown Pattern

The standard pattern combines signal handling with a server loop using
`select_biased!`:

```rust
use rivio::prelude::*;
use rivio::{select_biased, signal};
use futures_util::FutureExt;

#[rivio::main]
async fn main() {
    // Simulating a server that "runs" for a short time
    let server_future = async { 42 };

    // Race the server against a shutdown signal
    select_biased! {
        value = server_future.fuse() => {
            assert_eq!(value, 42);
        }
        _ = signal::shutdown().fuse() => {
            // Signal arrived first — perform cleanup
        }
    }
}
```

When the shutdown signal arrives, `select_biased!` drops the server future, cancelling
all in-flight operations (which the executor awaits due to the `AWAIT_IO` flag).

## Related Topics

- [Async Bridge](async-bridge.md) — OpTimeout and per-operation deadlines
- [Executor & Tasks](executor.md) — how the executor processes timer completions
- [Networking](networking.md) — per-operation timeouts on recv/send
- [Kernel Version Support](kernel-support.md) — multishot timeout requires kernel 6.0+

## External References

- [IORING_OP_TIMEOUT](https://man.archlinux.org/man/io_uring_prep_timeout.3)
- [IORING_OP_LINK_TIMEOUT](https://man.archlinux.org/man/io_uring_prep_link_timeout.3)
- [signalfd(2)](https://man7.org/linux/man-pages/man2/signalfd.2.html)
- [sigprocmask(2)](https://man7.org/linux/man-pages/man2/sigprocmask.2.html)
