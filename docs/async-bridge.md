# Async Bridge

Connecting io_uring's completion-based model to Rust's poll-based futures.

## The Gap: Completion vs. Poll

io_uring and Rust async work in fundamentally different ways:

- **io_uring** is completion-based: you submit an operation, and some time later
  a completion event arrives telling you it finished.
- **Rust futures** are poll-based: the executor repeatedly calls `poll()` on a
  future until it returns `Ready`.

The async bridge layer reconciles these two models. It stores a waker inside
each in-flight operation, and when the completion event arrives, it wakes the
task so the executor polls the future again -- this time finding the result
ready.

## FutureAwareOp -- Adding Waker Storage to Operations

`FutureAwareOp<O>` wraps a `CheckedOpWrapper<O>` and adds waker tracking:

- Maintains a list of wakers (tasks waiting for this operation)
- When the CQE arrives (via `Op::complete()`), all stored wakers are notified
- The woken tasks then poll the future again and find the result available

This is the internal glue that connects the rivio-uring callback system to
Rust's waker mechanism. You do not interact with it directly -- it is used
internally by `OpFuture` and `OpStream`.

## OpFuture -- Single-Shot Operations as Futures

`OpFuture<O>` wraps a single io_uring operation as a standard Rust `Future`.
It handles the entire lifecycle automatically:

1. **First poll**: enqueues the operation with the executor (writes SQE to ring)
2. **Subsequent polls**: checks if the CQE has arrived; returns `Pending` if not
3. **CQE arrives**: waker fires, next poll finds `Completed`, returns `Ready`

Here is the simplest possible example using `NopFuture`, which wraps a no-op
io_uring operation and resolves to a given value:

```rust
use rivio::prelude::*;
use rivio::op_future::NopFuture;

#[rivio::main]
async fn main() {
    let ex = Executor::current().unwrap();
    let result = NopFuture::new(ex, 42).await.unwrap();
    assert_eq!(result, 42);
}
```

The flow is:
- `#[rivio::main]` creates an executor with a real io_uring ring and calls `block_on`
- `NopFuture::new(ex, 42)` creates an `OpFuture` around a kernel no-op
- On first `.await` poll, the NOP SQE is submitted to the ring
- The executor loops (submitting and draining CQEs) until the CQE arrives
- The future resolves with the value `42`

## Cancellation Semantics

If an `OpFuture` is dropped while the operation is still in-flight (state =
`Submitted`), it automatically submits a cancellation request
(`IORING_OP_ASYNC_CANCEL`) to the kernel. The kernel will attempt to cancel
the pending operation and deliver a CQE with `-ECANCELED`.

This means you can safely use `select!`, timeouts, or early returns without
leaking kernel resources. The cancellation is best-effort -- the operation may
have already completed by the time the cancel request is processed.

## OpStream -- Multishot Operations as Streams

Some io_uring operations produce multiple completions from a single submission
(e.g., `accept_multishot`, `recv_multishot`). `OpStream<O>` exposes these as
a Rust `Stream`:

1. First `poll_next`: enqueues the multishot operation
2. Each CQE with the `MORE` flag: yields one item, stream remains open
3. Final CQE without `MORE`: yields last item, stream terminates
4. Drop while in-flight: submits a cancel request (same as `OpFuture`)

This is used by `accept_many()`, `recv_many()`, and similar APIs that need
to handle a stream of incoming connections or messages.

## OpChain -- Linked Operations for Atomic Kernel Execution

io_uring supports linked operations: a sequence of SQEs where each starts only
after the previous one completes. The kernel handles this entirely -- no
additional userspace roundtrips are needed between operations.

`OpChain<L, R>` submits two (or more) operations as a linked batch on the
first poll. If the first operation fails, subsequent ones receive `-ECANCELED`
from the kernel automatically.

```rust
use rivio::prelude::*;
use rivio::op_future::NopFuture;

#[rivio::main]
async fn main() {
    let ex = Executor::current().unwrap();
    let (r1, r2) = NopFuture::new(ex.clone(), 1)
        .chain(NopFuture::new(ex, 2))
        .await
        .unwrap();
    assert_eq!((r1, r2), (1, 2));
}
```

Chains nest naturally via repeated `.chain()` calls. The result type nests
as left-associated tuples:

```rust
use rivio::prelude::*;
use rivio::op_future::NopFuture;

#[rivio::main]
async fn main() {
    let ex = Executor::current().unwrap();
    let ((r1, r2), r3) = NopFuture::new(ex.clone(), 1)
        .chain(NopFuture::new(ex.clone(), 2))
        .chain(NopFuture::new(ex, 3))
        .await
        .unwrap();
    assert_eq!((r1, r2, r3), (1, 2, 3));
}
```

Under the hood, the first `.chain()` produces `OpChain<NopFuture, NopFuture>`,
and the second `.chain()` produces `OpChain<OpChain<NopFuture, NopFuture>, NopFuture>`.
All three SQEs are submitted together with `IOSQE_IO_LINK` flags on the first
poll.

## OpTimeout -- Kernel-Level Per-Operation Deadlines

`OpTimeout<F>` attaches a kernel-level timeout to any single operation. It
links a `LINK_TIMEOUT` SQE after the target operation:

```text
SQE1 (target op, with IOSQE_IO_LINK flag) -> SQE2 (LinkTimeout)
```

Two outcomes are possible:
- Target completes first: timeout is automatically cancelled, result returned
- Timeout fires first: target is cancelled, `ErrorKind::TimedOut` returned

This is entirely kernel-level -- no userspace timer threads or polling overhead.

```rust
use std::time::Duration;
use rivio::prelude::*;
use rivio::op_future::NopFuture;

#[rivio::main]
async fn main() {
    let ex = Executor::current().unwrap();
    NopFuture::new(ex, ())
        .timeout(Duration::from_secs(5))
        .await
        .unwrap();
}
```

In this example, the NOP completes nearly instantly (well within 5 seconds),
so the timeout is cancelled and the result is returned normally.

## The Chainable Trait

All single-operation rivio futures implement the `Chainable` trait, which
provides the `.chain()` and `.timeout()` combinators:

```rust,no_run
use std::future::Future;
use std::time::Duration;
use rivio::prelude::*;
use rivio::op_chain::{Chainable, OpChain, OpPtrs};
use rivio::op_timeout::OpTimeout;

// The Chainable trait is defined in rivio::op_chain and provides:
fn show_trait_signature() {
    fn example<T: Chainable>(_op: T) {
        // .collect_op_ptrs(&self, out: &mut OpPtrs)
        // .executor(&self) -> &Executor
        // .chain(other) -> OpChain<Self, F>
        // .timeout(duration) -> OpTimeout<Self>
    }
}

fn main() {}
```

Key points:
- `.chain()` produces an `OpChain` that itself implements `Chainable`,
  enabling arbitrary nesting
- `.timeout()` is a terminal combinator -- `OpTimeout` does not implement
  `Chainable` because a linked timeout only guards the immediately preceding
  operation, not an entire chain
- Compound futures that internally perform multiple operations (like
  `TcpStream::connect`) do not implement `Chainable`

## Related Topics

- [io_uring Operations](io-uring-operations.md) -- the underlying operation lifecycle
- [Executor & Tasks](executor.md) -- how the executor drives these futures
- [Networking](networking.md) -- multishot streams in practice
- [Timers & Signals](timers-signals.md) -- standalone timer usage

## External References

- [io_uring linked operations (IOSQE_IO_LINK)](https://man.archlinux.org/man/io_uring_enter.2)
- [io_uring link timeout](https://man.archlinux.org/man/io_uring_prep_link_timeout.3)
- [Rust Future trait](https://doc.rust-lang.org/std/future/trait.Future.html)
- [Rust Stream trait (futures-util)](https://docs.rs/futures-util/latest/futures_util/stream/trait.Stream.html)
