# Memory Management

Explicit memory allocation, buffer tracking, and kernel-registered I/O memory in rivio.

## Why Memory Management Matters

When an application asks the kernel to read or write data, the kernel needs to know
the physical memory address of the buffer. Normally, it performs a **page table walk**
for every I/O operation — translating the virtual address into a physical one. This
walk costs hundreds of nanoseconds per operation.

`io_uring` offers a way to avoid this cost: you can **pre-register** memory regions
with the kernel. Registered buffers are pinned in physical memory, and the kernel
can skip the per-operation page table walk entirely. This is particularly impactful
for high-throughput workloads with many small I/O operations.

rivio makes memory management **explicit**. Buffers are created, passed into I/O
operations (transferring ownership), and returned to the caller on completion. This
ownership-passing model ensures the kernel always has exclusive access to the buffer
during the operation, preventing use-after-free bugs at compile time.

## Terminology

This document distinguishes between two concepts:

- **Slice** — A piece of raw, potentially uninitialized memory backed by an
  allocation. Slices may carry metadata (like a kernel registration index). They
  implement the `StableRawSlice` trait, meaning their address never changes. Users
  typically cannot read or write slices directly because the memory might be
  uninitialized.

- **Buffer** — An entity built on top of a slice that provides a safe read/write
  interface. A buffer tracks how many bytes have been initialized (written) and how
  many have been consumed (read). Users interact with buffers through the standard
  `bytes::Buf` and `bytes::BufMut` traits.

The bridge between slices and buffers is the **Cursor** type.

---

## Part 1: Slices — Raw Memory Backing

### StableRawSlice (Trait)

The foundation of the memory system is the `StableRawSlice` trait. Any type
implementing it guarantees that its memory region **never moves, grows, or shrinks**.
This is critical because `io_uring` stores raw pointers to buffers in submission
queue entries — if the memory moved, the kernel would read or write garbage.

```rust
use rivio::uring::memory::StableRawSlice;
use rivio::uring::memory::boxed_slice::BoxedRawSlice;

// BoxedRawSlice is the simplest StableRawSlice implementation.
// It allocates pinned heap memory.
let slice = BoxedRawSlice::new(1024);

// The slice knows its length:
assert_eq!(slice.get_pinned_slice().len(), 1024);
```

### BoxedRawSlice — Heap-Allocated Pinned Memory

`BoxedRawSlice` is the most common slice type. It wraps a `Pin<Box<[MaybeUninit<u8>]>>`
ensuring the allocation is pinned and cannot be moved.

You can create one directly or convert standard Rust types using the
`IntoStableRawSlice` trait:

```rust
use rivio::uring::memory::{IntoStableRawSlice, StableRawSlice};
use rivio::uring::memory::boxed_slice::BoxedRawSlice;

// Direct construction with uninitialized memory:
let slice = BoxedRawSlice::new(512);
assert_eq!(slice.get_pinned_slice().len(), 512);

// From a Vec<u8> (already initialized):
let slice = vec![0u8; 256].into_stable_raw_slice();
assert_eq!(slice.get_pinned_slice().len(), 256);

// From a boxed byte slice:
let boxed: Box<[u8]> = vec![42u8; 128].into_boxed_slice();
let slice = boxed.into_stable_raw_slice();
assert_eq!(slice.get_pinned_slice().len(), 128);
```

### SplittableRawSlice — Dividing Memory into Chunks

Some slices can be split into smaller, non-overlapping pieces called **chunks**.
This is useful for buffer pools where a large allocation is divided into many
smaller buffers.

The `SplittableRawSlice` trait provides this capability. Each splittable slice
defines a `Chunk` associated type — the type of the pieces it produces.

For `BoxedRawSlice`, the chunk type is `BorrowedRawSlice` — a non-owning view
into the parent allocation. Splitting is an unsafe operation (the caller must
ensure chunks don't overlap), so it is used internally by higher-level
abstractions like `Group` and `Allocator` rather than called directly:

```rust
use rivio::uring::memory::provided_buffer::Group;

// Group splits a 4096-byte BoxedRawSlice into 8 chunks of 512 bytes each.
// Each chunk is a BorrowedRawSlice — a non-owning view into the parent.
let group = Group::new(vec![0u8; 4096], 512, 0);
assert_eq!(group.num_chunks(), 8);
```

---

## Part 2: Cursor — The Bridge Between Slices and Buffers

A `Cursor<B>` wraps any `StableRawSlice` and turns it into a proper buffer with
read/write semantics. It tracks three regions within the underlying memory:

```text
+----------------+---------------------+-----------------------+
|                      allocated memory                        |
+----------------+---------------------+-----------------------+
|<-    pos     ->|<-   remaining     ->|<-  remaining_mut    ->|
     (consumed)      (readable data)       (writable space)
```

- **`pos`** — bytes already consumed (read and discarded)
- **`remaining`** — bytes that have been written and are available for reading
- **`remaining_mut`** — uninitialized space available for writing

The `Cursor` implements `bytes::Buf` (for reading) and `bytes::BufMut` (for writing):

```rust
use bytes::{Buf, BufMut};
use rivio::uring::memory::cursor::Cursor;

// Create a cursor wrapping a Vec<u8> (converted to BoxedRawSlice internally)
let mut cursor = Cursor::new(vec![0u8; 1024]);

// Initially: nothing written, everything is writable
assert_eq!(cursor.remaining(), 0);       // nothing to read
assert_eq!(cursor.remaining_mut(), 1024); // everything writable

// Write some data (advances the "remaining" region)
cursor.put(&b"hello world"[..]);
assert_eq!(cursor.remaining(), 11);      // 11 bytes readable
assert_eq!(cursor.remaining_mut(), 1013); // rest still writable

// Read the written data
assert_eq!(cursor.chunk(), b"hello world");

// Consume some bytes (advances "pos")
cursor.advance(6);
assert_eq!(cursor.remaining(), 5);
assert_eq!(cursor.chunk(), b"world");
```

### Using Cursor with I/O Operations

When you pass a `Cursor` to an io_uring read operation, the kernel writes data
into the `remaining_mut` region. On completion, `advance_mut` is called to mark
those bytes as initialized:

```rust
use bytes::{Buf, BufMut};
use rivio::uring::memory::cursor::Cursor;

// Simulating what happens during a read operation:
let mut cursor = Cursor::new(vec![0u8; 64]);

// Before the read: 64 bytes of writable space
assert_eq!(cursor.remaining_mut(), 64);

// After io_uring completes a 10-byte read, it calls advance_mut(10):
unsafe { cursor.advance_mut(10) };

// Now we have 10 bytes of readable data
assert_eq!(cursor.remaining(), 10);
assert_eq!(cursor.remaining_mut(), 54);
```

### Resetting a Cursor

After processing data, you can reset the cursor to reuse the underlying memory:

```rust
use bytes::{Buf, BufMut};
use rivio::uring::memory::cursor::Cursor;

let mut cursor = Cursor::new(vec![0u8; 64]);
cursor.put(&b"data"[..]);
cursor.advance(4);  // consume it

assert_eq!(cursor.remaining(), 0);

// Reset moves pos back to 0 and clears remaining
cursor.reset();
assert_eq!(cursor.remaining_mut(), 64);  // full capacity again
```

---

## Part 3: Registered Memory

### RegisteredSlice — Kernel-Aware Memory

When memory is registered with `io_uring` via `io_uring_register_buffers`, the
kernel assigns it a numeric **buffer index**. Operations can reference this index
instead of a raw pointer, allowing the kernel to skip the page table walk.

A `RegisteredSlice<S>` wraps any `StableRawSlice` and attaches a registration
index to it:

```rust
use rivio::uring::memory::StableRawSlice;
use rivio::uring::memory::registered_slice::{Registered, RegisteredSlice};

// Wrap a raw slice with a registration index
let registered = RegisteredSlice::new_raw(vec![0u8; 4096], 0);

// The index is accessible:
assert_eq!(registered.index(), Some(0));
assert_eq!(registered.get_pinned_slice().len(), 4096);
```

### RegisteredChunk

When a `RegisteredSlice` is split into chunks (internally by `Group` or
`Allocator`), each chunk becomes a `RegisteredChunk` that inherits the parent's
registration index. The kernel only needs one registration for the entire
contiguous region; sub-slices within that region all use the same index.

This is used internally by the executor's I/O memory allocator: it registers one
large memory region, then hands out `RegisteredChunk`s from it. Each chunk can
reference the shared index when communicating with the kernel.

```rust
use rivio::uring::memory::registered_slice::{Registered, RegisteredSlice};
use rivio::uring::memory::SplittableRawSlice;

let mut registered = RegisteredSlice::new_raw(vec![0u8; 4096], 5);

// empty_chunk() demonstrates that even zero-size chunks carry the index
let chunk = registered.empty_chunk();
assert_eq!(chunk.index(), Some(5));  // inherited from parent
```

### Cursor + Registration

A `Cursor<B>` propagates the `Registered` trait from its inner slice. This means
you can create a registered cursor that gives you buffer read/write semantics
**and** the kernel fast-path:

```rust
use bytes::{Buf, BufMut};
use rivio::uring::memory::cursor::Cursor;
use rivio::uring::memory::registered_slice::{Registered, RegisteredSlice};

let registered = RegisteredSlice::new_raw(vec![0u8; 512], 3);
let mut cursor = Cursor::new(registered);

// The cursor inherits the registration index
assert_eq!(cursor.index(), Some(3));

// And still provides full Buf/BufMut interface
cursor.put(&b"registered data"[..]);
assert_eq!(cursor.chunk(), b"registered data");
```

---

## Part 4: Provided Buffer Groups

### The Problem

**Multishot** operations (like `recv_multishot` or `accept_multishot`) produce
multiple completions from a single submission. Each completion needs its own
buffer, but the kernel picks the buffer **at completion time** — the application
cannot predict which buffer will be used.

### The Solution: Buffer Groups

A **Group** pre-allocates a pool of fixed-size chunks and registers them with
the kernel. When a multishot operation completes, the kernel picks a buffer from
the group, fills it, and tells the application which chunk was used (via the
buffer ID in the CQE).

```rust
use rivio::uring::memory::provided_buffer::Group;

// Create a group: 4096 bytes total, divided into 512-byte chunks
let group = Group::new(vec![0u8; 4096], 512, 0);

assert_eq!(group.num_chunks(), 8);      // 4096 / 512 = 8 chunks
assert_eq!(group.chunk_size(), 512);
assert_eq!(group.group_id(), 0);
```

### ProvidedChunk — Auto-Recycling Buffers

When the kernel uses a chunk from the group, the application receives a
`ProvidedChunk`. When the `ProvidedChunk` is dropped, the chunk is automatically
returned to the pool and can be re-provided to the kernel.

The lifecycle works like this:
1. The executor submits `IORING_OP_PROVIDE_BUFFERS` to register chunks with the kernel
2. A multishot operation references the group ID
3. On each completion, the kernel picks a chunk and tells you which one via the CQE
4. You process the data, then drop the `ProvidedChunk`
5. On the next executor poll cycle, the chunk is re-provided to the kernel

### Buffer Lifecycle in Groups

```text
┌────────┐   provide_buffers   ┌──────────┐   kernel picks   ┌────────┐
│ Unused │────────────────────▶│ Provided │────────────────▶│ In Use │
└────────┘                     └──────────┘                  └────────┘
     ▲                                                            │
     │                          drop ProvidedChunk                │
     └────────────────────────────────────────────────────────────┘
```

The executor automatically re-provides returned chunks before each io_uring poll
cycle, ensuring the kernel always has buffers available.

---

## Part 5: IoBuffer — The High-Level Abstraction

In most application code, you work with `IoBuffer` rather than raw slices or
cursors directly. `IoBuffer` combines everything:

- It tries to allocate from **registered memory** (fast path) and falls back to
  **heap allocation** (slow path) transparently.
- It wraps the allocation in a `Cursor`, providing `Buf` and `BufMut` traits.
- It propagates registration information so io_uring can use the fast path.

### Creating IoBuffers

```rust
use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;

// From existing data:
let buf = IoBuffer::copy_from_slice(b"hello world");
assert_eq!(buf.remaining(), 11);
assert_eq!(buf.chunk(), b"hello world");
```

### IoBuffer with an Executor

When an executor is configured with pre-registered I/O memory, `IoBuffer`
automatically allocates from the registered pool:

```rust
use bytes::{Buf, BufMut};
use rivio::prelude::*;

#[rivio::main(io_memory = 1048576)]
async fn main() {
    // This allocates from registered memory (fast path)
    let mut buf = rivio::alloc_io_buffer(4096);

    assert!(buf.is_io_memory());  // backed by registered memory
    assert_eq!(buf.remaining_mut(), 4096);

    buf.put(&b"fast io"[..]);
    assert_eq!(buf.remaining(), 7);
    assert_eq!(buf.chunk(), b"fast io");
}
```

### IoBuffer Without an Executor (Fallback)

Outside an executor context, `IoBuffer` falls back to heap allocation:

```rust
use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;

// No executor active — falls back to aligned heap allocation
let mut buf = rivio::alloc_io_buffer(256);
assert!(!buf.is_io_memory());  // heap-backed
assert_eq!(buf.remaining_mut(), 256);

buf.put(&b"heap data"[..]);
assert_eq!(buf.chunk(), b"heap data");
```

### Resetting an IoBuffer

Reuse a buffer without reallocating:

```rust
use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;

let mut buf = IoBuffer::copy_from_slice(b"temporary");
assert_eq!(buf.remaining(), 9);

buf.reset();
assert_eq!(buf.remaining(), 0);
assert_eq!(buf.remaining_mut(), 9);  // full capacity restored
```

### IoRequirements

Some operations have specific alignment or size constraints (e.g., direct I/O
requires page-aligned buffers). `IoRequirements` expresses these constraints:

```rust
use rivio::memory::io::IoRequirements;
use rivio::utils::PowerOfTwo;

let requirements = IoRequirements {
    alignment: Some(PowerOfTwo::new(4096).unwrap()),  // page-aligned
    minimum_write_size: Some(PowerOfTwo::new(512).unwrap()),  // 512-byte sectors
};

// Requirements can be merged (takes the stricter of each constraint)
let other = IoRequirements {
    alignment: Some(PowerOfTwo::new(512).unwrap()),
    minimum_write_size: None,
};
let merged = requirements.merge(other);
assert_eq!(merged.alignment.unwrap().get(), 4096);  // kept the stricter one
```

---

## Part 6: Putting It All Together

### Buffer Ownership in I/O Operations

The critical pattern: buffers are **moved into** operations and **moved back** on
completion:

```text
┌──────────┐   pass to op   ┌───────────┐   CQE arrives   ┌──────────┐
│ Allocate │───────────────▶│ In-flight │────────────────▶│ Returned │
└──────────┘  (ownership)   └───────────┘   (ownership)   └──────────┘
                                                               │
                                                    ┌──────────┴──────────┐
                                                    │                     │
                                                    ▼                     ▼
                                              Process data          Reset & reuse
```

This ownership-passing model is enforced by the type system: you cannot access
the buffer while the kernel has it.

### Summary of Types

| Type | Purpose | Buf/BufMut | Registered |
|------|---------|:----------:|:----------:|
| `BoxedRawSlice` | Pinned heap allocation (raw slice) | No | No |
| `BorrowedRawSlice` | Non-owning view into a slice | No | No |
| `Cursor<B>` | Wraps a slice with read/write tracking | Yes | If B is |
| `RegisteredSlice<S>` | Slice + kernel buffer index | No | Yes |
| `RegisteredChunk<C>` | Chunk of a registered slice | No | Yes |
| `Group<S>` | Pool of chunks for multishot ops | No | If S is |
| `ProvidedChunk<B>` | Auto-recycling chunk from a group | No | If B is |
| `IoBuffer` | High-level buffer (registered or heap) | Yes | Maybe |

---

## Example Binaries

- [`crates/rivio/examples/cat.rs`](../crates/rivio/examples/cat.rs) — pre-allocated I/O memory, buffer reuse in read loops
- [`crates/rivio/examples/cp.rs`](../crates/rivio/examples/cp.rs) — IoBuffer with DioFileStream/Sink pipelines
- [`crates/rivio/examples/echo.rs`](../crates/rivio/examples/echo.rs) — provided buffer groups for multishot recv

## Related Topics

- [Executor & Tasks](executor.md) — configuring I/O memory via ExecutorBuilder
- [File System](filesystem.md) — DioFile and aligned buffer requirements
- [Networking](networking.md) — provided buffer groups for multishot operations
- [io_uring Operations](io-uring-operations.md) — how buffers flow through the operation lifecycle

## External References

- [io_uring registered buffers](https://man.archlinux.org/man/io_uring_register_buffers.3)
- [io_uring provided buffers](https://man.archlinux.org/man/io_uring_prep_provide_buffers.3)
- [O_DIRECT alignment requirements](https://man7.org/linux/man-pages/man2/open.2.html) (search for O_DIRECT)
- [bytes crate — Buf and BufMut](https://docs.rs/bytes/latest/bytes/)
