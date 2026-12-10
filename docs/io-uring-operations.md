# io_uring Operations

Safe operation lifecycle management in the rivio-uring crate.

## What is io_uring?

io_uring is a Linux kernel interface for asynchronous I/O introduced in kernel
5.1 (2019). It solves a fundamental performance problem: traditional async I/O
(epoll + read/write) requires a syscall on every I/O request. Syscalls are
expensive because they switch between userspace and kernel mode.

io_uring avoids this cost by using two shared-memory ring buffers:

- **Submission Queue (SQ)** -- userspace writes I/O requests here
- **Completion Queue (CQ)** -- the kernel writes results here

Because both sides read and write to shared memory, the hot path requires no
syscalls at all. Userspace pushes submission queue entries (SQEs), the kernel
consumes them, executes the I/O, and pushes completion queue entries (CQEs)
back. A single `io_uring_enter` syscall can submit a batch of requests and
wait for completions simultaneously.

## SQE and CQE

A **Submission Queue Entry (SQE)** describes one I/O request. It contains:

- An opcode (what to do: read, write, accept, etc.)
- A file descriptor (which resource to operate on)
- A buffer address and length (where to read/write data)
- An offset (position in the file)
- User data (an opaque value returned in the CQE for correlation)

A **Completion Queue Entry (CQE)** carries the result of one I/O request:

- User data (matches the SQE that produced this completion)
- A result value (bytes transferred on success, negative errno on failure)
- Flags (e.g. `MORE` for multishot operations, `BUFFER` for provided buffers)

## The Op Trait

Every io_uring operation in rivio-uring is a type that implements the `Op` trait.
The trait has two core methods:

- `prepare(sqe)` -- fills the SQE fields for this specific operation
- `complete(cqe)` -- processes the CQE result once the kernel responds

In practice, most operations implement the higher-level `CheckedOp` trait
instead, which splits completion into error checking and result extraction:

- `prepare(sqe)` -- same as above, fills the SQE
- `check_io_error(cqe)` -- tests whether the CQE indicates failure
- `complete_ok(cqe)` -- extracts the success value (e.g., a filled buffer)

## CheckedOpWrapper -- State Machine

`CheckedOpWrapper` wraps any `CheckedOp` and tracks its lifecycle through
four states:

```text
    +-----+   enqueue    +-----------+   CQE arrives   +-----------+   take_result   +-------------+
    | New | -----------> | Submitted | --------------> | Completed | --------------> | ResultTaken |
    +-----+              +-----------+                 +-----------+                 +-------------+
```

- **New** -- the operation exists but has not been submitted
- **Submitted** -- the SQE has been written to the ring; the kernel owns the buffer
- **Completed** -- the CQE arrived; the result is stored inside the wrapper
- **ResultTaken** -- the caller retrieved the result

This state machine prevents misuse: you cannot retrieve results before
completion, and you cannot submit an operation twice without an explicit reset.

Here is a minimal example showing the state transitions with a no-op:

```rust
use std::pin::pin;
use std::task::Waker;
use rivio::uring::{prelude::*, op::Nop};

let mut uring = Uring::new().unwrap();

let mut op = pin!(CheckedOpWrapper::new(Nop));
assert_eq!(op.state(), CheckedOpState::New);

let waker = Waker::noop();
// SAFETY: op is pinned on the stack until poll completes.
unsafe { uring.enqueue(op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op, &waker).unwrap() };
assert_eq!(op.state(), CheckedOpState::Submitted);

uring.poll().unwrap();
assert_eq!(op.state(), CheckedOpState::Completed);

let _result: () = op.as_mut().take_result().unwrap();
```

## OpRef -- Pointer Stability via Reference Counting

io_uring stores a pointer to the operation as "user data" inside the SQE. When
the CQE arrives, the kernel returns that same pointer so we can find the
matching operation. This means the operation must not move in memory while in
flight.

`OpRef` solves this with two properties:

- **Pinned** -- the operation is heap-allocated behind an `Rc<RefCell<...>>`,
  so its address is stable for its entire lifetime.
- **Reference counted** -- both the caller and the ring hold a reference.
  Dropping the caller's handle does not free the memory while the ring still
  references it.

`TypedOpRef<T>` preserves the concrete operation type (for result extraction).
`OpRef` (untyped) is the type actually submitted to the ring, since the ring
works with heterogeneous operations via `dyn Op`.

```rust
use rivio::uring::{prelude::*, op::Nop};

// CheckedOpWrapper wraps the operation and tracks its lifecycle
let op = CheckedOpWrapper::new(Nop);

// The operation starts in the New state
assert_eq!(op.state(), CheckedOpState::New);
```

## The Full Operation Lifecycle

Putting it all together, here is the complete flow for a read operation:

```text
1. Create:    let op = Read::new(fd, offset, buffer);
2. Wrap:      let wrapped = CheckedOpWrapper::new_typed_ref(op);
3. Enqueue:   uring.enqueue(wrapped.clone_untyped())?;
                  -> Op::prepare(&mut sqe) fills the SQE
                  -> pointer stored as user_data
4. Submit:    uring.poll()?;
                  -> io_uring_submit_and_get_events
5. Complete:  (kernel executes I/O, places CQE)
                  -> uring drains CQEs
                  -> Op::complete(cqe) called on matching op
6. Retrieve:  let buffer = wrapped.take_result()?;
```

Here is that flow demonstrated with a real file read:

```rust
use std::io::Write;
use std::pin::pin;
use std::task::Waker;
use rivio::uring::{prelude::*, fd::Fd, op::Read};

// Create a temporary file with known content
let mut file = tempfile::tempfile().unwrap();
file.write_all(b"hello from io_uring").unwrap();
let fd = Fd::from_into_raw_fd(file);

let mut uring = Uring::new().unwrap();

// Step 1+2: Create a read operation with a buffer, wrap it
let buffer = Cursor::new(vec![0u8; 64].into_stable_raw_slice());
let mut op = pin!(CheckedOpWrapper::new(Read::new(fd, 0, using_buf_mut(buffer))));

// Step 3: Enqueue
let waker = Waker::noop();
// SAFETY: op is pinned on the stack until poll_wait completes.
unsafe { uring.enqueue(op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op, &waker).unwrap() };

// Step 4+5: Submit and wait for completion
uring.poll_wait().unwrap();

// Step 6: Retrieve the filled buffer
assert_eq!(op.state(), CheckedOpState::Completed);
let buffer = op.as_mut().take_result().unwrap();
assert_eq!(buffer.as_ref(), b"hello from io_uring");
```

## Multishot Operations

Most operations produce exactly one CQE per SQE. However, some operations --
like `accept_multishot` or `recv_multishot` -- produce **multiple** CQEs from
a single SQE. Each CQE carries the `MORE` flag to indicate that additional
completions are expected.

These operations use `CheckedMultishotOpWrapper`, which:

1. Stays in the `Submitted` state as long as CQEs arrive with the `MORE` flag
2. Queues each result internally
3. Only transitions to `Completed` when the final CQE arrives (no `MORE` flag)
4. Exposes results via `pop_result()` instead of `take_result()`

This is how accept_multishot works: one submission handles all incoming
connections, and each accepted connection appears as a separate CQE.

## Safety Model

io_uring requires that buffers passed to the kernel remain valid and unchanged
until the corresponding CQE has been processed. A dangling buffer pointer would
cause the kernel to read or write into freed memory -- a critical safety
violation.

rivio-uring enforces correctness through ownership transfer:

1. Operations **take ownership** of their buffers at construction. You cannot
   accidentally mutate or free a buffer while the kernel uses it.
2. The buffer is stored inside the pinned wrapper. Since the wrapper is
   heap-allocated and reference-counted, its address is stable.
3. The buffer is only returned to the caller via `take_result()` after the CQE
   is processed. Ownership flows back to the caller.
4. All unsafe code is confined to FFI boundaries, and each `unsafe` block
   carries a `// SAFETY:` comment explaining the invariant relied upon.

## Kernel Probe

Not all io_uring opcodes are available on every kernel version. Operations are
added across kernel releases, and submitting an unsupported opcode results in
a runtime error.

The `Probe` API queries the kernel for supported operations:

```rust
use rivio::uring::prelude::*;
use rivio::uring::probe::{Probe, UringOperation};

let mut uring = Uring::new().unwrap();
let mut probe = uring.probe().unwrap();

// Check if a specific operation is supported
let nop_supported = probe.opcode_supported(UringOperation::Nop);
assert!(nop_supported, "Nop should be supported on all kernels with io_uring");
```

Probe results are cached after the first query, so repeated checks are cheap.
Operations can also be forcibly marked unsupported via `unsupport_opcode()`,
which is useful for testing fallback behavior or working around known kernel
bugs.

## SQPOLL Mode

SQPOLL mode (`IORING_SETUP_SQPOLL`) dedicates a kernel thread to continuously
poll the submission queue.  Userspace writes SQEs to shared memory and the
kernel thread picks them up without needing `io_uring_enter` for submission.

### Zero-syscall steady state

Under sustained load where I/O operations are always in flight:

1. **Submission**: SQEs are written to the SQ ring (shared memory).
   `io_uring_submit` flushes the tail pointer so the kernel thread can see
   them.  Because the thread is active, no syscall is performed.
2. **Completion**: `io_uring_peek_batch_cqe` reads CQEs directly from shared
   memory -- no syscall.
3. **Executor loop**: tasks are always ready (CQEs keep waking futures), so
   the executor stays in the non-blocking `poll()` path and never blocks.

The entire I/O cycle is pure shared-memory reads and writes.  **Zero syscalls
on the hot path.**

Syscalls reappear only when:

- The kernel thread goes idle (needs `IORING_ENTER_SQ_WAKEUP` to wake it).
- All tasks drain and no CQEs are pending (executor blocks in `poll_wait()`
  which needs `IORING_ENTER_GETEVENTS`).

### Configuration

```rust
use std::time::Duration;
use rivio::prelude::*;
use rivio::uring::Sqpoll;

let executor = Executor::builder()
    .sqpoll(&Sqpoll::new(Duration::from_millis(1000)).cpu(3))
    .build()
    .expect("SQPOLL ring creation failed");
```

- **idle timeout** (mandatory): how long the kernel thread stays active after
  running out of work.  Higher values reduce wakeup overhead at the cost of
  CPU time.  Typical range: 100ms--1000ms.
- **cpu** (optional): pins the kernel thread to a specific core.  Useful for
  NUMA-aware deployments.

### Trade-offs

| Scenario | Recommendation |
|----------|---------------|
| Millions of ops/sec, constant I/O pressure | SQPOLL |
| Latency-sensitive, every syscall counts | SQPOLL |
| Idle or bursty workloads | Standard mode |
| Many rings per machine | Standard mode (each SQPOLL ring spawns a thread) |

### Privilege requirements

- **Without CPU affinity**: unprivileged since Linux 5.11.
- **With CPU affinity** (`Sqpoll::cpu`): requires `CAP_SYS_NICE`.

### Kernel thread lifecycle

```text
                    SQEs available
                  ┌────────────────┐
                  ▼                │
            ┌──────────┐   idle timeout   ┌──────────┐
            │  Active  │ ──────────────►  │ Sleeping │
            └──────────┘                  └──────────┘
                  ▲                              │
                  │  io_uring_enter(SQ_WAKEUP)   │
                  └─────────────────────────────-┘
```

The kernel thread stays in the **Active** state as long as it keeps finding
SQEs.  Once the SQ is empty for `idle` milliseconds, it enters **Sleeping**
and sets the `IORING_SQ_NEED_WAKEUP` flag in shared memory.  The next
`io_uring_submit` call detects this flag and wakes the thread via
`io_uring_enter(IORING_ENTER_SQ_WAKEUP)`.

### Shared SQPOLL across a pool

When running multiple executors via `ExecutorPool`, each ring would normally
spawn its own SQPOLL kernel thread.  With `shared_sqpoll`, all rings share a
single kernel thread via `IORING_SETUP_ATTACH_WQ`:

```rust,no_run
use std::time::Duration;
use rivio::executor::ExecutorPool;
use rivio::uring::Sqpoll;

ExecutorPool::builder()
    .num_threads(8)
    .shared_sqpoll(Sqpoll::new(Duration::from_millis(1000)))
    .run(|thread_id| async move {
        // All 8 rings share one kernel poll thread
        println!("Thread {thread_id} running");
    })
    .unwrap();
```

The calling thread creates the "leader" ring with SQPOLL enabled.  All other
threads attach to it using `IORING_SETUP_ATTACH_WQ`, reusing the leader's
kernel poll thread.  This reduces kernel thread count from N to 1 while
preserving zero-syscall submission under load.

The `#[rivio::pool]` macro also supports this:

```rust,no_run
use std::time::Duration;
use rivio::uring::Sqpoll;

#[rivio::pool(num_threads = 8, shared_sqpoll = Sqpoll::new(Duration::from_millis(1000)))]
async fn main(thread_id: usize) {
    println!("Thread {thread_id} with shared SQPOLL");
}
```

## Related Topics

- [Architecture](architecture.md) -- overall system design
- [Async Bridge](async-bridge.md) -- how operations become Rust futures
- [Memory Management](memory.md) -- buffer types used with operations

## External References

- [io_uring kernel docs](https://www.kernel.org/doc/html/latest/userspace-api/io_uring.html)
- [Lord of the io_uring](https://unixism.net/loti/)
- [liburing man pages](https://man.archlinux.org/listing/liburing)
- [io_uring operations reference (man io_uring_enter.2)](https://man.archlinux.org/man/io_uring_enter.2)
- [LWN: Ringing in a new asynchronous I/O API](https://lwn.net/Articles/776703/)
- [Efficient IO with io_uring (PDF)](https://kernel.dk/io_uring.pdf)
