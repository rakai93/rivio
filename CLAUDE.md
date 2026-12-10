# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## MANDATORY: Coding Guidelines

Before writing or modifying ANY code, you MUST read and follow [`CODING_GUIDELINES.md`](CODING_GUIDELINES.md).
Every rule in that document applies without exception. Violations will be caught in review.

### Top violations (NEVER do these)

1. **ALWAYS move `use` imports to the module top** — never import inside function bodies unless there is a very good reason
2. **ALWAYS maintain import order** — `std` first, then external crates, then `crate::` imports, then `super::` imports (see CODING_GUIDELINES.md)
3. **NEVER use `get_` prefix** on accessor methods — use `fn state()` not `fn get_state()`
4. **NEVER mark doc examples as `ignore`** — and avoid `no_run` where possible
5. **ALWAYS group `impl` and trait `impl` blocks with the struct definition** — never scatter them across the file
6. **NEVER insert separator comments** like `// --- <section name> ---` — code organization and clear names are sufficient
7. **ALWAYS use `#[rivio::main]`** in doc examples, `docs/` files, and binary examples — never manually create an executor and call `block_on`
8. **ALWAYS use `#[rivio::test]`** in integration tests and doc examples that show tests — never manually create an executor in tests that run real I/O (unit tests with mocks are exempt)

## Repository Overview

This is the rivio project - a next generation asynchronous Rust runtime built on io_uring. It follows a thread-per-core architecture where (almost) all structs are `!Send` and `!Sync` for optimal performance.

**Architecture documentation**: [`docs/README.md`](docs/README.md) provides a comprehensive guide to the project's architecture, features, and design decisions.

### Crate Structure

- **rivio-uring** (`crates/uring/`): Safe abstraction layer over Linux io_uring. Provides callback-oriented operation submission and completion via [`Uring::enqueue`] and [`Uring::poll`].
- **rivio** (`crates/rivio/`): Asynchronous runtime built on rivio-uring. Contains the executor, task system, file system operations, networking, and memory management.
- **rivio-codec** (`crates/codec/`): General-purpose codec framework for zero-copy parsing from async recv streams. Provides `BufAccumulator`, `Decoder` trait, and `FramedRecv` stream adapter.
- **rivio-http** (`crates/http/`): HTTP/1.1 and HTTP/2 client and server library built on rivio with optional TLS support via rivio-ktls.
- **rivio-ktls** (`crates/ktls/`): TLS integration using rustls with kTLS (kernel TLS) support for hardware-accelerated encryption.
- **rivio-rayon** (`crates/rayon/`): Rayon threadpool integration for CPU-bound parallelism.
- **rivio-dns** (`crates/dns/`): Async DNS resolution.
- **rivio-macros** (`crates/macros/`): Proc macros (`#[rivio::main]`, `#[rivio::test]`).
- **rivio-kernel-cfg** (`crates/kernel-cfg/`): Build-time kernel version detection emitting `cfg` flags.
- **rivio-service** (`crates/service/`): Service framework for building multi-threaded servers.
- **_doctest** (`crates/_doctest/`): Internal crate that must be included when running doctests (re-exports runtime setup).

## Development Commands

```bash
# Build
RUSTFLAGS="-D warnings" cargo build --features full

# Run unit tests only (fast, uses mocks)
cargo nextest run --features full,testing --lib

# Run a specific unit test
cargo nextest run --features full,testing --lib <test_name>

# Run unit tests with coverage
cargo llvm-cov nextest --features full,testing --lib --workspace

# Run integration tests (requires Linux with io_uring support)
cargo nextest run --features full --test '*'

# Run doctests (always include _doctest crate)
cargo test --features full --doc -p rivio -p _doctest
# Example for rivio-http:
# cargo test --features full -p rivio-http -p _doctest

# Build examples (compile-only, no execution)
RUSTFLAGS="-D warnings" cargo build --features full --examples

# Run benchmarks (test-only mode, no actual benchmarking)
cargo nextest run --features full,testing,bench --bench '*'

# Format code (covers all workspace files including tests, examples, benchmarks)
cargo fmt --all

# Run linters (tests, examples, benchmarks)
cargo clippy --all --features full,testing,bench --tests --examples --benches -- -D warnings

# Check for unused dependencies
cargo machete --with-metadata
```

**Plan mode verification**: When composing a verification step in plan mode, always include
`RUSTFLAGS="-D warnings" cargo build --features full --examples` and
`cargo nextest run --features full,testing,bench --bench '*'`
alongside the usual lint/test commands.

## Architecture

### Thread-Per-Core Design

rivio is explicitly designed for thread-per-core architectures. Key implications:
- Most types are `!Send` and `!Sync` - they cannot be moved or shared between threads
- Each thread runs its own executor and io_uring instance
- Tasks are bound to the thread that spawned them
- Cross-thread wakeups are handled via the [`Notifier`] system

### Layer Architecture

```
rivio-http / rivio-ktls / rivio-rayon / rivio-service  (application layer)
rivio-codec / rivio-dns                                   (companion crates)
                              |
                           rivio                 (runtime: executor, tasks, I/O types)
                              |
                        rivio-uring              (kernel abstraction: io_uring operations)
                              |
                          liburing                (C library)
                              |
                         io_uring                 (Linux kernel)
```

### Executor and Task System

The [`Executor`] (`crates/rivio/src/executor.rs`) is the core runtime:
- Created per-thread via [`Executor::new()`] or [`Executor::builder()`]
- Runs tasks via [`Executor::block_on(future)`]
- Tasks are spawned with [`Executor::spawn(future)`] or the free function [`rivio::spawn(future)`]
- Tasks are tracked in intrusive linked lists ([`TaskList`])

Task states ([`TaskStateFlags`]):
- `READY`: Task is ready to be polled
- `COMPLETED`: Task has completed, future should not be polled again
- `HANDLE_DROPPED`: The [`TaskHandle`] was dropped, output can be discarded

### Operation Lifecycle

I/O operations flow through multiple layers:

1. **Operation Creation**: Create an operation like [`rivio::uring::op::Read`] or [`rivio::uring::op::Write`]
2. **Future Wrapping**: Wrap in [`FutureAwareOp`] which tracks wakers and wakes tasks on completion
3. **Submission**: [`OpFuture`] enqueues the operation via [`Executor::enqueue_op`]
4. **Kernel Submission**: rivio-uring submits the SQE to the io_uring ring
5. **Completion**: On [`Uring::poll`], the CQE is processed and wakers are notified
6. **Result Retrieval**: The future resolves with the operation result

### Memory Management

#### I/O Memory
- Pre-registered memory can be allocated via [`Executor::builder().io_memory(bytes)`]
- [`IoBuffer`] allocates from registered memory first, falls back to heap
- Direct I/O requires aligned buffers - use [`DioFile::alloc_dio_buffer()`]

#### Provided Buffer Groups
- Multishot operations (recv_multishot, accept_multishot) use provided buffers
- Buffers are registered with the kernel in groups
- The executor automatically re-provides buffers before each I/O cycle
- Use [`rivio::await_group_ready()`] to wait for buffers to be available

### Buffer Types

- [`Cursor<T>`] (`rivio-uring`): Wraps a buffer for io_uring operations
- [`IoBuffer`] (`rivio`): Smart buffer that may use registered I/O memory
- [`RegisteredSlice`] (`rivio-uring`): Memory registered with the kernel
- [`Aligned`] (`rivio`): Page-aligned memory for direct I/O

### Testing

The `testing` feature enables mock-based unit tests:
- Unit tests use mockall to mock io_uring operations
- Integration tests require a Linux kernel with io_uring support
- Integration tests may fail if the kernel doesn't support specific io_uring operations, but unit tests should not
- The CI uses nextest profiles (`ci` for unit tests, `ci-integration` for integration tests)

Unit tests are written from the caller's perspective and use a mock executor that simulates io_uring by completing operations synchronously with configurable results. Error paths are covered by injecting negative completion results. Some paths are structurally untestable in unit tests — such as kernel probe checks, cross-thread wakeups, or errors the mock cannot produce — and should not be attempted.

## Workflow

* **Research documents** (`docs/_research/`) are only created when explicitly requested — typically via a GitHub issue labeled "research" or a Jira ticket mentioning "research". They explore a broader problem space: comparing multiple approaches, analyzing feasibility and trade-offs, studying prior art, and arriving at a recommendation through evidence. They are **not** implementation plans or design specs. A normal implementation plan (produced by plan mode) stays in the plan file and is not written to `docs/_research/`. File names must start with the creation date in `YYYYMMDD` format (e.g., `20260701_topic_name.md`).
* After finishing a task, always run formatters, linters and unit tests
* Every file should have unit tests at the end
* The `testing` feature is required for unit tests that mock io_uring operations; tests always run with it enabled
* Test modules must use `#[cfg(test)]`; no `#[cfg(feature = "testing")]` is needed inside test modules

## Commit Messages

Follow the [Conventional Commits](https://www.conventionalcommits.org/) specification.

Format: `<type>(<scope>): <description>`

Types:
- `feat`: New feature
- `fix`: Bug fix
- `refactor`: Code change that neither fixes a bug nor adds a feature
- `perf`: Performance improvement
- `test`: Adding or modifying tests
- `docs`: Documentation changes
- `style`: Changes that do not affect the meaning of the code (e.g. white-space, formatting, etc)
- `chore`: Maintenance tasks (e.g. updating dependencies, CI config)

Rules:
- Scope is optional.
- Description should be in imperative mood (e.g. "add feature" not "added feature"), lowercase, and without a trailing period.
