# Zero-Copy Data Transfer

Zero-copy means moving data between file descriptors without it ever passing
through user-space buffers. The kernel transfers page references or sends
directly from the page cache, avoiding `copy_to_user` / `copy_from_user`
overhead entirely. This is critical for high-throughput scenarios such as static
file serving, proxying, and large payload transmission.

rivio exposes zero-copy primitives through the [`rivio::zerocopy`] module.
Each primitive targets a different data-flow pattern and has its own kernel
version requirement.

## Splice

**Kernel requirement:** 5.7+ (`io_uring` splice support)

Splice transfers data between two file descriptors where at least one is a pipe.
The kernel moves page references rather than copying bytes, making it ideal for
file-to-socket transfers.

### How It Works

```text
src (file)  ──splice──▶  pipe  ──splice──▶  dest (socket)
            page refs    buffer    page refs
```

1. `splice(file → pipe)` — the kernel adds page cache references to the pipe
   buffer. No data is copied; the pipe holds pointers to the same physical pages.
2. `splice(pipe → socket)` — the kernel sends directly from those pages. With
   kTLS enabled on the socket, encryption happens in-kernel without user-space
   involvement.

### API

#### `splice`

```rust
pub fn splice<'a>(
    src: &'a impl AsFd,
    off_in: i64,
    dest: &'a impl AsFd,
    off_out: i64,
    nbytes: u32,
    flags: SpliceFlags,
) -> SpliceFuture<'a>
```

Submits a single splice operation. At least one of `src` or `dest` must be a
pipe. Returns the number of bytes actually transferred (may be less than
`nbytes`).

**Offset semantics:**
- `-1` — use the kernel-tracked position (pipes, sequential reads)
- `>= 0` — explicit byte offset (files); not advanced by the kernel

#### `splice_all`

```rust
pub async fn splice_all(
    src: &impl AsFd,
    off_in: i64,
    dest: &impl AsFd,
    off_out: i64,
    nbytes: u32,
    flags: SpliceFlags,
) -> Result<u32>
```

Retries `splice` until `nbytes` total bytes have been transferred or EOF is
reached. Advances `off_in` automatically for file sources.

**Deadlock warning:** Do not use `splice_all` to fill a pipe when `nbytes`
exceeds the pipe capacity (typically 64 KiB). The kernel blocks waiting for
space that nobody is draining. Use a single `splice` call for file→pipe, then
`splice_all` for pipe→destination.

#### `sendfile`

```rust
pub async fn sendfile(
    src: &impl AsFd,
    dest: &impl AsFd,
    offset: u64,
    len: u64,
) -> Result<u64>
```

High-level helper that creates a temporary pipe and drives the full
`src → pipe → dest` transfer loop. Equivalent to the classic `sendfile(2)`
syscall but implemented via splice for io_uring compatibility.

- Transfers in 1 MiB chunks to reduce round-trips
- Sets `SpliceFlags::MORE` on non-final chunks for TCP corking
- Handles EOF gracefully (returns bytes actually transferred)

Also available as a method on any socket:

```rust
// Via the SocketMethods trait:
socket.sendfile(&file, offset, len).await?;
```

### Pipe Management

Pipes are created with [`rivio::pipe::pipe()`], which returns
`(read_end, write_end)` as `File` objects. The `sendfile` helper manages its own
internal pipe — you only need explicit pipes for custom splice patterns.

### kTLS Integration

When the destination socket has kTLS enabled (via `rivio-ktls`), splice
transfers are encrypted transparently by the kernel. Data flows from the page
cache through the kernel TLS layer directly to the network — achieving
zero-copy encrypted file serving with no user-space involvement at all.

### Usage Example

```rust,no_run
use rivio::fs::File;
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let file = File::open("large_file.bin").await?;
    let stream = TcpStream::connect("127.0.0.1:8080").await?;

    // Transfer entire file via zero-copy splice
    let file_size = file.stat().await?.size();
    stream.sendfile(&file, 0, file_size).await?;

    Ok(())
}
```

## Tee

**Kernel requirement:** 5.7+ (`io_uring` tee support)

Tee duplicates data from one pipe to another without consuming the source pipe's
buffer. This enables fan-out patterns where a single data source is sent to
multiple destinations.

### How It Works

```text
src pipe ──tee──▶ pipe_copy ──splice──▶ dest_a
    │
    └──splice──▶ dest_b
```

Unlike `splice`, the source pipe retains its data after `tee`. Internally the
kernel increments page reference counts rather than moving pages — no bytes are
copied and the source buffer is not drained. This means:

1. After `tee`, you can still `splice` (or `tee` again) from the source pipe.
2. Both file descriptors **must** be pipes (not files or sockets).

### API

#### `tee`

```rust
pub fn tee<'a>(
    src: &'a impl AsFd,
    dest: &'a impl AsFd,
    nbytes: u32,
    flags: SpliceFlags,
) -> TeeFuture<'a>
```

Submits a single tee operation duplicating up to `nbytes` from `src` into
`dest`. Both must be pipes. Returns the number of bytes actually duplicated (may
be less than `nbytes` if the destination pipe cannot hold more).

#### `tee_all`

```rust
pub async fn tee_all(
    src: &impl AsFd,
    dest: &impl AsFd,
    nbytes: u32,
    flags: SpliceFlags,
) -> Result<u32>
```

Retries `tee` until `nbytes` total bytes have been duplicated or the source pipe
is empty (tee returns 0, meaning the write end is closed and no data remains).

**Important:** Because tee is non-destructive, the source pipe always contains
at least as much data after a tee as before. `tee_all` only terminates early
(returns less than `nbytes`) if the source pipe is completely empty with its
write end closed. Do not use `tee_all` expecting it to stop at a "logical EOF"
like `splice_all` does — if data remains in the source, tee will keep
duplicating.

### Constraint: Pipes Only

Both `src` and `dest` must be pipes. Unlike `splice` (where one side can be a
file or socket), `tee` requires kernel pipe buffers on both ends. To fan out to
non-pipe destinations, tee into intermediate pipes then splice each to its final
target.

### Fan-Out Pattern

The canonical use case for `tee` is duplicating a data stream to multiple
destinations without buffering in user space:

```rust,no_run
use rivio::pipe::pipe;
use rivio::zerocopy::{splice, splice_all, tee};
use rivio::uring::op::SpliceFlags;

#[rivio::main]
async fn main() -> rivio::Result<()> {
    // Assume `src_read` is a pipe with incoming data (e.g. from a network splice).
    let (src_read, src_write) = pipe()?;

    // Create destination pipes for fan-out.
    let (dest_a_read, dest_a_write) = pipe()?;
    let (dest_b_read, dest_b_write) = pipe()?;

    let nbytes = 4096;

    // Tee source into dest_a (non-destructive — source retains data).
    tee(&src_read, &dest_a_write, nbytes, SpliceFlags::default()).await?;

    // Splice source into dest_b (consumes the source pipe data).
    splice(&src_read, -1, &dest_b_write, -1, nbytes, SpliceFlags::default()).await?;

    // Now splice each destination pipe to its final target (socket, file, etc.)
    // ...

    Ok(())
}
```

For N destinations: tee into N-1 copies, then splice the source into the Nth
destination. Each tee+splice pair runs without user-space copies.

## Zero-Copy Send (`send_zc`)

**Kernel requirement:** 6.0+ (`io_uring` send with `IORING_SEND_ZC`)

`send_zc` sends data from a user-space buffer to a socket without the kernel
copying it into kernel-space send buffers. Instead, the kernel pins the
user-space pages and transmits directly from them.

Best suited for large application-generated payloads where the data is already
in memory and a pipe intermediary would add unnecessary complexity.

### How It Works

```text
Application buffer (user space)
        │
        ▼
Kernel pins pages via page table
        │
        ▼
NIC DMA reads directly from pinned pages
```

Unlike `splice` (which transfers between kernel-side file descriptors),
`send_zc` operates on buffers that originate in application memory. The kernel
avoids the `copy_from_user` step that regular `send` would perform.

### Two-Phase Completion

`SEND_ZC` produces **two CQEs** per submission:

1. **Result CQE** — contains the number of bytes sent. Carries the
   `IORING_CQE_F_MORE` flag to signal that another CQE will follow.
2. **Notification CQE** — carries `IORING_CQE_F_NOTIF`. Signals that the
   kernel has released the pinned pages and the buffer is safe to reuse or
   free.

The buffer **must remain valid** between these two completions. rivio handles
this automatically: the `SendZcFuture` only resolves after both CQEs have
been processed.

### API

Zero-copy send is available as a method on any socket via `SocketMethods::send_zc`:

```rust,no_run
use rivio::net::TcpStream;
use rivio::uring::op::{SendFlags, using_buf};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let stream = TcpStream::connect("127.0.0.1:8080".parse().unwrap()).await?;

    let payload = vec![0u8; 1024 * 1024]; // 1 MiB
    let (remaining, bytes_sent) = stream
        .send_zc(using_buf(std::io::Cursor::new(payload)), SendFlags::default())
        .await?;

    println!("Sent {bytes_sent} bytes via zero-copy, {} remaining", remaining.remaining());
    Ok(())
}
```

The method accepts anything implementing `IntoSendZcKind` — including
`&'static [u8]`, `Vec<u8>`, `String`, or an explicit `using_buf(...)` wrapper.

### When to Use `send_zc`

| Condition | Recommendation |
|-----------|----------------|
| Payload ≥ ~4 KiB | Use `send_zc` — setup overhead amortized |
| Payload < ~4 KiB | Use regular `send` — copy is cheap |
| Non-network socket (Unix domain) | Use regular `send` — ZC may not help |
| Data already in a file | Use `sendfile`/`splice` — avoids user space entirely |

### Comparison with Splice

| | `send_zc` | `splice` |
|-|-----------|----------|
| Source | Application memory | Kernel file descriptor (pipe, file) |
| Copy avoided | `copy_from_user` | User-space round-trip |
| Buffer ownership | Caller retains buffer until notification | N/A (kernel-to-kernel) |
| Pipe required | No | Yes |
| Best for | App-generated payloads → socket | File/pipe → socket |

## Zero-Copy SendMsg (`sendmsg_zc`)

**Kernel requirement:** 6.0+ (`IORING_OP_SENDMSG_ZC`)

`sendmsg_zc` combines the zero-copy page-pinning of `send_zc` with the
vectored I/O, destination address, and ancillary data capabilities of
`sendmsg`. It is the zero-copy counterpart of the regular `sendmsg`
operation.

### How It Works

Like `send_zc`, the kernel pins user-space buffer pages and transmits
directly from them. The difference is that the data is described by a
scatter-gather list (iovecs) rather than a single contiguous buffer, and
the operation can carry a destination address and control messages.

### Two-Phase Completion

Identical to `send_zc` — produces two CQEs:
1. **Result CQE** — byte count + `IORING_CQE_F_MORE`
2. **Notification CQE** — `IORING_CQE_F_NOTIF` (buffer safe to reuse)

### API

Zero-copy sendmsg is available via `SocketMethods::sendmsg_zc`:

```rust,no_run
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::uring::Ipv4SocketAddr;
use rivio::uring::op::{SendMsgFlags, using_buf_iovec};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let stream = TcpStream::connect("127.0.0.1:8080".parse::<Ipv4SocketAddr>().unwrap()).await?;

    let payload = vec![0u8; 1024 * 1024]; // 1 MiB
    let (remaining, bytes_sent) = stream
        .sendmsg_zc(using_buf_iovec(std::io::Cursor::new(payload)), SendMsgFlags::default())
        .await?;

    println!("Sent {bytes_sent} bytes via zero-copy sendmsg, {} remaining",
             bytes::Buf::remaining(&remaining));
    Ok(())
}
```

The method accepts anything implementing `IntoSendMsgKind`. Use
`.to_address(addr)` for unconnected UDP sockets, and `.with_cmsg(buf)`
to attach ancillary data.

### When to Use `sendmsg_zc`

| Condition | Recommendation |
|-----------|----------------|
| Vectored payload (multiple buffers) | Use `sendmsg_zc` |
| Unconnected UDP with dest address | Use `sendmsg_zc` |
| Need to pass ancillary data (fd passing) | Use `sendmsg_zc` |
| Single contiguous buffer, no address | Use `send_zc` (simpler) |
| Small payloads (< ~4 KiB) | Use regular `sendmsg` |

## When to Use What

| Scenario | Method | Why |
|----------|--------|-----|
| File → socket (static serving) | `sendfile` / `splice` | Data never enters user space |
| Socket → socket (proxying) | `splice` through a pipe | Kernel-to-kernel transfer |
| Fan-out (one source, N destinations) | `tee` + `splice` | Non-destructive pipe duplication |
| Large app-generated payload → socket | `send_zc` | Avoids `copy_from_user` |
| Vectored/addressed payload → socket | `sendmsg_zc` | Zero-copy with scatter-gather or address |
| Small payloads (< ~4 KiB) | Regular `send` | ZC setup overhead not worth it |
| Encrypted file serving | `sendfile` + kTLS | Zero-copy with transparent encryption |
