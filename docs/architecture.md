# Architecture

Thread-per-core async runtime design with zero cross-thread synchronisation.

## What Is Asynchronous I/O?

Synchronous I/O blocks the calling thread until the operation completes. If a
program handles thousands of concurrent connections, it needs thousands of
threads, each mostly idle while waiting for the kernel. That wastes memory and
creates scheduling overhead.

Asynchronous I/O solves this by letting a single thread manage many operations
at once. Instead of blocking, the program says "start this read" and goes on to
do other work. When the kernel finishes the read, the program gets notified and
processes the result.

## The Problem with Traditional Async (epoll)

The standard Linux approach uses `epoll` — a **readiness-based** model:

1. Register interest in a file descriptor.
2. The kernel says "this socket is readable now."
3. The application issues a `read()` system call.
4. The kernel copies data from its buffer to userspace.

Every I/O operation still requires at least one system call. For high-throughput
services doing millions of operations per second, system calls become the
bottleneck: each one requires a context switch between user mode and kernel mode.

## io_uring's Approach

`io_uring` (Linux 5.1+) introduces a **completion-based** model using two shared
memory ring buffers:

- **Submission Queue (SQ)**: the application writes operation descriptors (SQEs).
- **Completion Queue (CQ)**: the kernel writes results (CQEs).

Because both rings live in memory shared between user and kernel space, the hot
path requires **zero system calls**. The application writes an SQE, the kernel
picks it up, executes the operation, and writes the result as a CQE — all through
shared memory.

This eliminates the per-operation syscall overhead and enables true batching:
submit 100 operations at once, harvest 100 completions at once.

## Thread-Per-Core vs Work-Stealing

Most async runtimes (like tokio) use a **work-stealing** scheduler: a pool of
worker threads shares a global task queue. When one thread is idle, it steals
tasks from another. This requires:

- Atomic operations on task state
- `Arc` for shared ownership
- `Send + Sync` bounds on all futures
- Cache invalidation when tasks move between CPU cores

The **thread-per-core** model takes the opposite approach: each thread is
completely independent. No shared state means:

- No atomics, no locks
- `Rc` instead of `Arc`
- No `Send`/`Sync` requirements
- Perfect cache locality — a task always runs on the same core

The tradeoff: load balancing must happen at the application layer (e.g., by
distributing connections across threads via `SO_REUSEPORT`).

## rivio's Design Choices

### !Send and !Sync

All major types (Executor, files, sockets, buffers) are `!Send` and `!Sync`.
They cannot be moved or shared between threads. This is enforced at compile
time — Rust's type system prevents accidental cross-thread use.

```rust
use rivio::prelude::*;

// Executor uses Rc internally, making it cheaply clonable but thread-local.
let executor = Executor::new().unwrap();
let clone = executor.clone(); // Rc-based, near-zero cost
```

### Rc Over Arc

With types pinned to a single thread, `Rc` replaces `Arc` throughout. Reference
counting increments and decrements are plain adds — no atomic compare-and-swap
instructions.

### Ownership-Passing Buffers

Because the kernel holds pointers to buffers while an operation is in flight,
rivio requires callers to **transfer ownership** of buffers into I/O operations.
The buffer is returned only after the kernel signals completion. This eliminates
use-after-free risks without runtime borrow checking.

### No Global State

There is no global runtime. Each thread must explicitly create its `Executor`
and call `block_on`. Free functions like `rivio::spawn()` access the
thread-local executor via `Executor::current()`.

## Layer Architecture

```text
+-----------------------------------------------+
|  rivio-http / rivio-ktls / rivio-service   |  Application protocols
|  rivio-rayon / rivio-dns / rivio-codec     |  Companion crates
+-----------------------------------------------+
|  rivio                                       |  Runtime: executor, tasks, I/O
|  +----------+----------+--------+-----------+ |
|  | OpFuture | OpStream | OpChain| OpTimeout | |  Async bridge
|  +----------+----------+--------+-----------+ |
|  | Executor | TaskList | Notifier | FdTable | |  Core scheduler
|  +----------+----------+----------+---------+ |
+-----------------------------------------------+
|  rivio-uring                                   |  Kernel abstraction
|  +------------+--------------+-------------+  |
|  | Op / OpRef | CheckedOp    | Uring       |  |
|  +------------+--------------+-------------+  |
+-----------------------------------------------+
|  liburing (C)                                 |  Ring management
+-----------------------------------------------+
|  io_uring (kernel)                            |  Async I/O execution
+-----------------------------------------------+
```

Each layer has a single responsibility:

- **rivio-uring** provides a safe Rust API over io_uring's raw interface.
- **rivio** adds the executor, task scheduler, and Rust `Future` integration.
- **rivio-http/rivio-ktls/rivio-service** implement protocols and middleware on top of the runtime.
- **rivio-codec/rivio-dns/rivio-rayon** provide domain-specific companions.

## Cross-Thread Communication

While almost all work is thread-local, some scenarios require waking an executor
from another thread (e.g., signalling that a shared computation completed).

The `Notifier` system handles this:

1. Each executor creates an `eventfd` and issues a perpetual `io_uring` read on
   it.
2. A `NotifierHandle` (which is `Send + Sync`) can be handed to other threads.
3. Writing to the eventfd causes the in-flight read to complete, waking the
   executor's poll loop.

This is the **only** cross-thread primitive in the runtime.

## Fixed File Descriptor Table

rivio maintains an `FdTable` that maps logical file descriptor slots to
kernel-registered fixed file descriptors. Operations using fixed FDs skip the
`fdget/fdput` path in the kernel, reducing overhead for high-frequency I/O.

The table uses **generational indices**: each slot has a generation counter that
increments on close. Stale references (from a previous generation) are detected
immediately, preventing use-after-close bugs.

## Comparison with Other Runtimes

| Property | tokio | glommio | rivio |
|----------|-------|---------|--------|
| Architecture | work-stealing | thread-per-core | thread-per-core |
| I/O backend | epoll (+ io_uring opt) | io_uring | io_uring |
| Types | `Send + Sync` | `!Send` | `!Send + !Sync` |
| Buffer ownership | borrowed | owned | owned |
| Task migration | yes | no | no |
| Fixed file descriptors | no | yes | yes |
| kTLS offload | no | no | yes |

## Related Topics

- [Executor & Tasks](executor.md) — how the executor drives the event loop
- [io_uring Operations](io-uring-operations.md) — how operations flow to the kernel
- [Async Bridge](async-bridge.md) — connecting io_uring completions to Rust futures

## External References

- [io_uring kernel documentation](https://www.kernel.org/doc/html/latest/userspace-api/io_uring.html)
- [Lord of the io_uring (tutorial)](https://unixism.net/loti/)
- [Seastar architecture (thread-per-core inspiration)](http://seastar.io/shared-nothing/)
- [LWN: An introduction to io_uring](https://lwn.net/Articles/776703/)
- [liburing repository](https://github.com/axboe/liburing)
