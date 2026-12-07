# rivio Documentation

Architectural documentation for the rivio project — a next-generation asynchronous
Rust runtime built on Linux `io_uring` with a thread-per-core design.

## Layer Architecture

```text
 rivio-http / rivio-ktls / rivio-rayon / rivio-service   (application layer)
 rivio-codec / rivio-dns                                    (companion crates)
                              |
                           rivio                 (runtime: executor, tasks, I/O types)
                              |
                        rivio-uring               (kernel abstraction: io_uring operations)
                              |
                          liburing                (C library: ring management)
                              |
                         io_uring                 (Linux kernel: async I/O execution)
```

## Crate Overview

| Crate | Role |
|-------|------|
| [rivio-uring](../crates/uring/) | Safe, callback-oriented abstraction over `io_uring` |
| [rivio](../crates/rivio/) | Async runtime: executor, tasks, file system, networking, timers, signals |
| [rivio-codec](../crates/codec/) | Codec framework for zero-copy parsing from async recv streams |
| [rivio-dns](../crates/dns/) | Asynchronous DNS resolution with caching |
| [rivio-ktls](../crates/ktls/) | TLS via rustls with kTLS (kernel TLS) offload |
| [rivio-rayon](../crates/rayon/) | Rayon threadpool integration for CPU-bound parallelism |
| [rivio-http](../crates/http/) | HTTP/1.1 and HTTP/2 client and server with optional TLS |
| [rivio-service](../crates/service/) | Composable service and middleware framework |
| [rivio-macros](../crates/macros/) | Proc macros: `#[rivio::main]`, `#[rivio::pool]`, `#[rivio::test]` |
| [rivio-kernel-cfg](../crates/kernel-cfg/) | Build-time kernel version detection and cfg flag emission |

## Documentation Index

| Document | Description |
|----------|-------------|
| [Architecture](architecture.md) | Thread-per-core philosophy, layer design, cross-thread communication |
| [io_uring Operations](io-uring-operations.md) | Operation lifecycle, OpRef, CheckedOpWrapper, safety model |
| [Async Bridge](async-bridge.md) | OpFuture, OpStream, OpChain, OpTimeout — io_uring meets async/await |
| [Executor & Tasks](executor.md) | Executor creation, block_on loop, task spawning, TaskSet, blocking work, cooperative yielding |
| [Concurrency Combinators](concurrency.md) | select!, join!, select_vec, join_vec — composing futures without spawning |
| [Synchronization](synchronization.md) | Mutex, RwLock, Semaphore, Notify, OnceCell, Barrier — async sync primitives |
| [Channels](channels.md) | MPSC, oneshot, broadcast, watch — async task-to-task communication |
| [Memory Management](memory.md) | IoBuffer, registered memory, aligned buffers, provided buffer groups |
| [File System](filesystem.md) | File, DioFile, DioFileStream, DioFileSink, direct I/O, convenience read/write |
| [Networking](networking.md) | Socket, TcpListener, TcpStream, multishot accept/recv |
| [TLS & kTLS](tls.md) | rustls handshake, kernel TLS offload, supported cipher suites |
| [HTTP](http.md) | Client, Server, body types, protocol negotiation |
| [DNS Resolution](dns-resolution.md) | Hostname resolution: AsyncResolver, caching, resolver configuration |
| [Timers & Signals](timers-signals.md) | Kernel-level timers, signalfd-based signal handling |
| [Zero-Copy Transfers](zero-copy.md) | splice, sendfile, tee, send_zc — kernel-level data movement |
| [Kernel Version Support](kernel-support.md) | Compile-time kernel detection, cfg flags, operation milestones |

## Where to Start

- **New user** — Start with [Architecture](architecture.md), then [Executor & Tasks](executor.md), then whichever I/O subsystem you need.
- **Understanding internals** — Read [io_uring Operations](io-uring-operations.md) followed by [Async Bridge](async-bridge.md).
- **AI tool / quick reference** — Use this index to jump directly to the relevant topic.

## Examples

Runnable examples are available in each crate:

- [`crates/rivio/examples/cat.rs`](../crates/rivio/examples/cat.rs) — File reading with buffered and direct I/O
- [`crates/rivio/examples/cp.rs`](../crates/rivio/examples/cp.rs) — File copying with concurrent DIO streams
- [`crates/rivio/examples/echo.rs`](../crates/rivio/examples/echo.rs) — TCP echo server
- [`crates/http/examples/client.rs`](../crates/http/examples/client.rs) — HTTP/HTTPS client
- [`crates/http/examples/server.rs`](../crates/http/examples/server.rs) — HTTP/HTTPS server with optional TLS
- [`crates/http/examples/server_advanced.rs`](../crates/http/examples/server_advanced.rs) — Server with routing, JSON, and form handling
- [`crates/http/examples/server_multithread.rs`](../crates/http/examples/server_multithread.rs) — Multi-threaded HTTP server with SO_REUSEPORT
- [`crates/http/examples/server_sendfile.rs`](../crates/http/examples/server_sendfile.rs) — Zero-copy file server using splice
- [`crates/http/examples/s3_server.rs`](../crates/http/examples/s3_server.rs) — S3-compatible object storage server
