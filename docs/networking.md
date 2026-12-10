# Networking

Asynchronous TCP sockets with multishot operations for high-connection workloads.

## What Is Async Networking?

Traditional socket operations block the calling thread while waiting for data to
arrive or a connection to be established. rivio submits networking operations
directly to the Linux kernel via `io_uring`, which handles them asynchronously
and notifies the executor on completion. No thread pools, no epoll loops --
just direct kernel notifications.

This approach also unlocks `io_uring`'s multishot mode, where a single submission
can handle multiple completions (for example, accepting many connections or
receiving many messages without resubmitting).

## TcpListener -- Binding and Accepting Connections

A `TcpListener` binds to a local address and accepts incoming TCP connections.
Bind to port 0 to let the OS assign an ephemeral port:

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream}};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags, RecvFlags}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    // Bind to localhost on an ephemeral port
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    // Spawn a client task that connects and sends data
    rivio::spawn(async move {
        let client = TcpStream::connect(local).await.unwrap();
        client.send(&b"ping"[..], SendFlags::default()).await.unwrap();
        client.close().await.unwrap();
    }).detach();

    // Accept the incoming connection on the server side
    let server = listener.accept(AcceptFlags::default()).await?;

    // Receive data
    let buf = Cursor::new(vec![0u8; 64]);
    let buf = server.recv(buf, RecvFlags::default()).await?;
    assert_eq!(buf.as_ref(), b"ping");

    server.close().await?;
    listener.close().await
}
```

## TcpStream -- Sending and Receiving Data

`TcpStream` represents a connected TCP socket. Create one by connecting to a
remote address, or receive one from `TcpListener::accept`:

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream}};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags, RecvFlags, using_buf}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    // Spawn server that echoes back what it receives
    rivio::spawn(async move {
        let conn = listener.accept(AcceptFlags::default()).await.unwrap();
        let buf = Cursor::new(vec![0u8; 64]);
        let buf = conn.recv(buf, RecvFlags::default()).await.unwrap();

        // Echo back the received data
        conn.send(using_buf(buf), SendFlags::default()).await.unwrap();
        conn.close().await.unwrap();
        listener.close().await.unwrap();
    }).detach();

    // Client sends and receives
    let client = TcpStream::connect(local).await?;
    client.send(&b"echo me"[..], SendFlags::default()).await?;

    let buf = Cursor::new(vec![0u8; 64]);
    let buf = client.recv(buf, RecvFlags::default()).await?;
    assert_eq!(buf.as_ref(), b"echo me");

    client.close().await
}
```

## UdpSocket -- Connectionless Datagrams

`UdpSocket` provides ergonomic UDP communication. Unlike TCP, UDP is connectionless --
each datagram can be sent to a different address, and received datagrams carry the
sender's address.

### send_to / recv_from (connectionless)

The most common UDP pattern: send to an address, receive from any sender:

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::UdpSocket};
use rivio::uring::{Ipv4SocketAddr, memory::cursor::Cursor};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    // Bind two sockets on ephemeral ports
    let server = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let server_addr = server.local_addr();

    let client = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;

    // Client sends a datagram to the server
    client.send_to(&b"ping"[..], server_addr).await?;

    // Server receives and learns the sender's address
    let buf = Cursor::new(vec![0u8; 64]);
    let (buf, from) = server.recv_from(buf).await?;
    assert_eq!(buf.as_ref(), b"ping");

    // Reply back to the client
    server.send_to(&b"pong"[..], from).await?;

    server.close().await?;
    client.close().await
}
```

### Connected UDP (send / recv)

For repeated communication with a single peer, connect the socket to avoid
specifying the address on every send:

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::UdpSocket};
use rivio::uring::{Ipv4SocketAddr, op::{SendFlags, RecvFlags, using_buf, using_buf_mut}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let sock_a = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;
    let sock_b = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0)).await?;

    // Connect both sockets to each other
    sock_a.connect(sock_b.local_addr()).await?;
    sock_b.connect(sock_a.local_addr()).await?;

    // Now send/recv work without specifying addresses
    sock_a.send(using_buf(&b"hello"[..]), SendFlags::default()).await?;

    let buf = Cursor::new(vec![0u8; 64]);
    let buf = sock_b.recv(using_buf_mut(buf), RecvFlags::default()).await?;
    assert_eq!(buf.as_ref(), b"hello");

    sock_a.close().await?;
    sock_b.close().await
}
```

## Buffer Ownership Semantics for Send/Recv

Like file operations, socket operations use buffer ownership passing:

- **`send(buffer, flags)`** takes a readable buffer, sends its contents over the
  wire, and returns the remaining (unsent) portion plus the byte count.
- **`recv(buffer, flags)`** takes a writable buffer, fills it with received data,
  and returns the buffer with its written region updated.

This design ensures buffers remain valid for the entire duration of the kernel
operation and avoids unnecessary copies.

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream}};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags, RecvFlags}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    rivio::spawn(async move {
        let conn = listener.accept(AcceptFlags::default()).await.unwrap();
        conn.send(&b"hello world"[..], SendFlags::default()).await.unwrap();
        conn.close().await.unwrap();
        listener.close().await.unwrap();
    }).detach();

    let client = TcpStream::connect(local).await?;

    // Send returns (remaining_buffer, bytes_written)
    let (remaining, bytes_sent) = client
        .send(&b"request"[..], SendFlags::default()).await?;
    assert_eq!(bytes_sent, 7);
    assert!(remaining.is_empty());

    // Recv returns the buffer with data filled in
    let buf = Cursor::new(vec![0u8; 64]);
    let buf = client.recv(buf, RecvFlags::default()).await?;
    assert_eq!(buf.as_ref(), b"hello world");

    client.close().await
}
```

## Fixed File Descriptors

For high-frequency operations on hot sockets, promote them to the kernel's
fixed file descriptor table. This avoids per-operation `fget`/`fput` overhead
in the kernel (saving approximately 10ns per I/O operation):

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream}};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags, RecvFlags}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    rivio::spawn(async move {
        let conn = listener.accept(AcceptFlags::default()).await.unwrap();
        conn.send(&b"fast"[..], SendFlags::default()).await.unwrap();
        conn.close().await.unwrap();
        listener.close().await.unwrap();
    }).detach();

    let mut client = TcpStream::connect(local).await?;

    // Promote to fixed -- all subsequent I/O uses IOSQE_FIXED_FILE
    client.promote_to_fixed()?;

    let buf = Cursor::new(vec![0u8; 64]);
    let buf = client.recv(buf, RecvFlags::default()).await?;
    assert_eq!(buf.as_ref(), b"fast");

    client.close().await
}
```

## Multishot Accept

Multishot accept submits a single SQE to the kernel that handles multiple
incoming connections. Each connection produces a completion event, and the
operation continues until the kernel signals termination (missing `MORE` flag):

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream}};
use futures_util::StreamExt;
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags, RecvFlags}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    // Spawn two clients
    rivio::spawn(async move {
        let c1 = TcpStream::connect(local).await.unwrap();
        c1.send(&b"one"[..], SendFlags::default()).await.unwrap();
        c1.close().await.unwrap();

        let c2 = TcpStream::connect(local).await.unwrap();
        c2.send(&b"two"[..], SendFlags::default()).await.unwrap();
        c2.close().await.unwrap();
    }).detach();

    // Accept connections as a stream
    let mut connections = std::pin::pin!(listener.accept_many(AcceptFlags::default()));
    let mut messages = Vec::new();

    while let Some(result) = connections.as_mut().next().await {
        let conn = result?;
        let buf = Cursor::new(vec![0u8; 64]);
        let buf = conn.recv(buf, RecvFlags::default()).await?;
        messages.push(buf.as_ref().to_vec());
        conn.close().await?;
        if messages.len() == 2 {
            break;
        }
    }

    assert_eq!(messages.len(), 2);
    listener.close().await
}
```

Multishot accept is more efficient than repeated single-shot accepts because the
kernel does not need to process a new SQE for each connection.

## Multishot Recv with Provided Buffer Groups

For receiving many messages without resubmitting, use `recv_many` with a provided
buffer group. The kernel picks buffers from the group as data arrives, and buffers
are automatically returned to the group when dropped:

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream}};
use futures_util::{StreamExt, TryStreamExt};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags, RecvFlags, using_group}};

#[rivio::main(io_memory = 1048576)]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    rivio::spawn(async move {
        let client = TcpStream::connect(local).await.unwrap();
        client.send(&b"hello world"[..], SendFlags::default()).await.unwrap();
        client.close().await.unwrap();
    }).detach();

    let conn = listener.accept(AcceptFlags::default()).await?;

    // Allocate a provided buffer group: total 4096 bytes, chunk size 512 bytes
    let executor = Executor::current().unwrap();
    let group = executor.provided_buffer_groups_mut().alloc_group(4096, 512);

    // Wait until buffers are provided to the kernel
    rivio::await_group_ready(&group).await;

    // recv_many returns a stream of filled buffers
    let received = conn
        .recv_many(using_group(&group), RecvFlags::default())
        .try_fold(Vec::new(), |mut acc, buf| async move {
            acc.extend_from_slice(buf.as_ref());
            Ok(acc)
        })
        .await?;

    assert_eq!(received, b"hello world");

    conn.close().await?;
    listener.close().await
}
```

## Stream and Sink Adapters

For integration with the `futures` ecosystem, rivio provides adapters that turn
sockets into `Stream` (for receiving) and `Sink` (for sending):

| Type | Trait | Purpose |
|------|-------|---------|
| `SocketRecvStream` | `Stream<Item = Result<IoBuffer>>` | Repeated single-shot recv |
| `SocketRecvManyStream` | `Stream<Item = Result<ProvidedBuffer>>` | Multishot recv |
| `SocketSendSink` | `Sink<IoBuffer>` | Send operations as a sink |

These adapters compose with other `futures` combinators for building data
pipelines.

```rust
use std::net::Ipv4Addr;
use rivio::{prelude::*, net::{TcpListener, TcpStream, socket_recv_stream::SocketRecvStream, socket_send_sink::SocketSendSink}};
use futures_util::{StreamExt, SinkExt, TryStreamExt};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, SendFlags}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    rivio::spawn(async move {
        let client = TcpStream::connect(local).await.unwrap();
        client.send(&b"stream data"[..], SendFlags::default()).await.unwrap();
        client.close().await.unwrap();
    }).detach();

    let conn = listener.accept(AcceptFlags::default()).await?;

    // Wrap the socket in a SocketRecvStream
    let recv_stream = SocketRecvStream::new(conn, 1024);

    // Collect all received data
    let data: Vec<u8> = recv_stream
        .try_fold(Vec::new(), |mut acc, buf| async move {
            acc.extend_from_slice(buf.as_ref());
            Ok(acc)
        })
        .await?;

    assert_eq!(data, b"stream data");

    listener.close().await
}
```

## Per-Operation Timeouts

Every chainable I/O operation can be given a kernel-level timeout. If the
operation does not complete within the specified duration, the kernel cancels it
and the future resolves with an error:

```rust
use std::{net::Ipv4Addr, time::Duration};
use rivio::{prelude::*, net::{TcpListener, TcpStream}, time::Timer};
use rivio::uring::{Ipv4SocketAddr, op::{AcceptFlags, RecvFlags}};

#[rivio::main]
async fn main() -> rivio::Result<()> {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0);
    let listener = TcpListener::bind(addr).await?;
    let local = listener.local_addr();

    // Connect but never send any data
    rivio::spawn(async move {
        let client = TcpStream::connect(local).await.unwrap();
        // Hold the connection open without sending
        Timer::new(Duration::from_secs(10)).await;
        client.close().await.unwrap();
    }).detach();

    let conn = listener.accept(AcceptFlags::default()).await?;

    // Recv with a short timeout -- will fail because no data arrives
    let buf = Cursor::new(vec![0u8; 64]);
    let result = conn
        .recv(buf, RecvFlags::default())
        .timeout(Duration::from_millis(50))
        .await;

    assert!(result.is_err(), "recv should time out");

    conn.close().await?;
    listener.close().await
}
```

The timeout is enforced entirely within the kernel using `io_uring`'s linked
timeout mechanism -- no userspace timers or polling required.

## Related Topics

- [Memory Management](memory.md) -- provided buffer groups for multishot recv
- [TLS & kTLS](tls.md) -- adding encryption to TCP connections
- [HTTP](http.md) -- higher-level HTTP protocol on top of TCP
- [DNS Resolution](dns-resolution.md) -- resolving hostnames before connecting
- [Executor & Tasks](executor.md) -- spawning tasks for concurrent connections
- [io_uring Operations](io-uring-operations.md) -- how multishot operations work

## External References

- [io_uring networking operations](https://man.archlinux.org/man/io_uring_prep_accept.3)
- [io_uring multishot accept](https://man.archlinux.org/man/io_uring_prep_multishot_accept.3)
- [SO_REUSEPORT for load distribution](https://man7.org/linux/man-pages/man7/socket.7.html)
- [Fixed file descriptors in io_uring](https://man.archlinux.org/man/io_uring_register_files.3)
- [recvmsg(2)](https://man7.org/linux/man-pages/man2/recvmsg.2.html)
