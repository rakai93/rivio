# rivio

A next-generation asynchronous Rust runtime built on Linux `io_uring`, following
the thread-per-core architecture for maximum I/O performance.

## Overview

rivio is a workspace of crates that together provide a complete async I/O stack
from kernel interface to application layer. Some crates build up the core
runtime, while others are companion crates that implement higher-level
functionality or integration into other ecosystems:

| Crate | Purpose |
|-------|---------|
| [`rivio`](crates/rivio/) | Async runtime: executor, tasks, file system, networking, timers, signals |
| [`rivio-codec`](crates/codec/) | Codec framework for zero-copy parsing from async recv streams |
| [`rivio-dns`](crates/dns/) | Asynchronous DNS resolution |
| [`rivio-http`](crates/http/) | HTTP/1.1 and HTTP/2 client and server with optional TLS |
| [`rivio-kernel-cfg`](crates/kernel-cfg/) | Kernel version detection and cfg flag emission (build dependency) |
| [`rivio-ktls`](crates/ktls/) | TLS via rustls with kTLS (kernel TLS) offload |
| [`rivio-macros`](crates/macros/) | Proc macros: `#[rivio::main]`, `#[rivio::pool]`, and `#[rivio::test]` |
| [`rivio-rayon`](crates/rayon/) | Rayon threadpool integration for offloading CPU-bound work |
| [`rivio-service`](crates/service/) | Composable service and middleware framework |
| [`rivio-uring`](crates/uring/) | Safe abstraction over `io_uring` with callback-oriented operation lifecycle |

## Key Design Principles

- **Thread-per-core** — each thread has its own executor and `io_uring` ring, avoiding cross-thread synchronisation.
  Most types are `!Send` and `!Sync`.
- **Explicit memory management** — memory allocations are explicit, giving full control over allocations and buffer
  (re-)usage.
- **Zero-copy** — APIs support zero-copy where possible, allowing construction of efficient data pipelines.

## Quick Start

```rust
use rivio::fs::File;
use rivio::prelude::*;

// `rivio::main` generates boilerplate code like setting up the executor
// or configuring I/O memory if requested
#[rivio::main(io_memory = 2 * 1024 * 1024)]
async fn main() -> rivio::Result<()> {
    // Well known async APIs like `File`
    let file = File::open("/etc/hostname").await?;

    // Explicit memory management: `Vec<u8>` is used to allocate 256 bytes,
    // the `Cursor` type allows writing into and reading from it while keeping
    // track of the positions
    let buffer = Cursor::new(vec![0u8; 256]);

    // Buffers are passed to `io_uring` operations and returned on success
    let buffer = file.read(0, buffer).await?;
    println!("{}", String::from_utf8_lossy(&buffer));
    rivio::Result::Ok(())
}
```

## Documentation

**[Architecture Documentation](docs/README.md)** — comprehensive guides covering
the runtime architecture, io_uring operation lifecycle, memory management,
networking, TLS/kTLS, HTTP, and more.

Each crate also has extensive inline documentation with usage examples:

```bash
cargo doc --features full --no-deps --open
```

Key entry points:
- **Executor and task system** — [`rivio::executor`](https://docs.rs/rivio/latest/rivio/executor/)
- **File system** — [`rivio::fs`](https://docs.rs/rivio/latest/rivio/fs/)
- **Networking** — [`rivio::net`](https://docs.rs/rivio/latest/rivio/net/)
- **I/O memory** — [`rivio::memory`](https://docs.rs/rivio/latest/rivio/memory/)
- **Timers** — [`rivio::time`](https://docs.rs/rivio/latest/rivio/time/)
- **Signal handling** — [`rivio::signal`](https://docs.rs/rivio/latest/rivio/signal/)

## Development

```bash
# Build all crates (including examples)
RUSTFLAGS="-D warnings" cargo build --features full
RUSTFLAGS="-D warnings" cargo build --features full --examples

# Run unit tests (fast, uses mocks)
cargo nextest run --features full,testing --lib

# Run integration tests (requires Linux with io_uring support)
cargo nextest run --features full --test '*'

# Run doctests
cargo test --features full --doc -p rivio -p _doctest

# Lint (tests, examples, benchmarks)
cargo clippy --all --features full,testing,bench --tests --examples --benches -- -D warnings

# Format
cargo fmt --all

# Check for unused dependencies
cargo machete --with-metadata
```

## Requirements

- Linux kernel 5.6+
- Rust stable toolchain
