//! Proc macros for the rivio asynchronous runtime.
//!
//! This crate provides `#[rivio::main]`, `#[rivio::pool]`, and `#[rivio::test]`
//! attribute macros that eliminate executor boilerplate from async entry points.
//!
//! These macros are typically used via re-export from the `rivio` crate (with the
//! `macros` feature enabled) rather than depending on this crate directly.

use proc_macro::TokenStream;

mod entry;

/// Marks an async function as the rivio main entry point.
///
/// This transforms the async function into a synchronous one that creates
/// an [`Executor`](rivio::Executor) and runs the body via `block_on`.
///
/// # Examples
///
/// ```no_run
/// #[rivio::main]
/// async fn main() -> rivio::Result<()> {
///     // async code here
///     Ok(())
/// }
/// ```
///
/// With builder configuration:
///
/// ```no_run
/// #[rivio::main(io_memory = 65536)]
/// async fn main() -> rivio::Result<()> {
///     Ok(())
/// }
/// ```
///
/// With a `before` hook for runtime executor configuration:
///
/// ```no_run
/// use rivio::executor::ExecutorBuilder;
///
/// fn setup(builder: &mut ExecutorBuilder) -> String {
///     builder.io_memory(1024 * 1024);
///     String::from("hello")
/// }
///
/// #[rivio::main(before = setup)]
/// async fn main(greeting: String) -> rivio::Result<()> {
///     println!("{greeting}");
///     Ok(())
/// }
/// ```
///
/// # Supported Attributes
///
/// - `io_memory = N` — pre-registered I/O memory size in bytes
/// - `entries = N` — io_uring ring size
/// - `spin_before_wait = N` — spin-poll iterations before blocking (default: 0)
/// - `before = path` — function called with `&mut ExecutorBuilder` before executor
///   creation; its return value is passed as the function's argument
///
/// # Errors
///
/// Produces a compile error if applied to a non-async function or a function
/// with parameters (unless `before` is specified).
#[proc_macro_attribute]
pub fn main(attr: TokenStream, item: TokenStream) -> TokenStream {
    entry::expand(attr.into(), item.into(), entry::Kind::Main)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// Marks an async function as the rivio thread pool entry point.
///
/// This transforms the async function into a synchronous one that creates
/// an [`ExecutorPool`](rivio::executor::ExecutorPool) with N threads, each
/// running the annotated async function on its own executor.
///
/// # Examples
///
/// Basic usage with a fixed number of threads:
///
/// ```no_run
/// #[rivio::pool(num_threads = 4)]
/// async fn main(thread_index: usize) {
///     println!("Thread {thread_index} running");
/// }
/// ```
///
/// With a `before` hook for per-executor configuration:
///
/// ```no_run
/// use rivio::executor::ExecutorBuilder;
///
/// fn setup(builder: &mut ExecutorBuilder) {
///     builder.io_memory(65536);
///     builder.preemption_budget(64);
/// }
///
/// #[rivio::pool(num_threads = 4, thread_name = "worker", pin_to_cores, before = setup)]
/// async fn main(thread_index: usize) {
///     println!("Thread {thread_index} on dedicated core");
/// }
/// ```
///
/// With a `before_pool` hook for pool-level configuration and data passing:
///
/// ```no_run
/// use rivio::executor::ExecutorPoolBuilder;
///
/// fn setup(builder: &mut ExecutorPoolBuilder) -> String {
///     builder.pin_to_cores(true);
///     String::from("hello")
/// }
///
/// #[rivio::pool(num_threads = 4, before_pool = setup)]
/// async fn main(thread_index: usize, greeting: String) {
///     println!("Thread {thread_index}: {greeting}");
/// }
/// ```
///
/// # Supported Attributes
///
/// | Attribute | Description | Default |
/// |-----------|-------------|---------|
/// | `num_threads = N` | Number of worker threads | `available_parallelism()` |
/// | `thread_name = "prefix"` | Thread name prefix (threads named `"{prefix}-{index}"`) | `"rivio-worker"` |
/// | `pin_to_cores` | Enable CPU core pinning (flag, no value) | `false` |
/// | `before = path` | Function called per-thread with `&mut ExecutorBuilder` to configure each executor | None |
/// | `before_pool = path` | Function called with `&mut ExecutorPoolBuilder`; return value is cloned to each thread | None |
/// | `shared_sqpoll = expr` | Enable shared SQPOLL mode with the given [`Sqpoll`](rivio_uring::Sqpoll) configuration | None |
///
/// # Function Signature
///
/// The annotated function may accept:
/// - No parameters
/// - A single `usize` parameter (thread index)
/// - A `usize` parameter and the `before_pool` hook's return value (when `before_pool` is specified)
///
/// The function must return `()` (no return type).
///
/// # Errors
///
/// Produces a compile error if:
/// - Applied to a non-async function
/// - The function has a return type
/// - The function has parameters that don't match the expected signature
#[proc_macro_attribute]
pub fn pool(attr: TokenStream, item: TokenStream) -> TokenStream {
    entry::expand_pool(attr.into(), item.into())
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}

/// Marks an async function as a rivio test.
///
/// This transforms the async function into a synchronous test that creates
/// an [`Executor`](rivio::Executor) and runs the body via `block_on`.
/// By default the generated function is annotated with `#[test]`. Use the
/// `test` attribute to specify a custom test macro (e.g. `test_log::test`).
///
/// # Examples
///
/// ```no_run
/// #[rivio::test]
/// async fn basic_io() {
///     // async test code
/// }
/// ```
///
/// With a custom test macro:
///
/// ```no_run
/// #[rivio::test(test = test_log::test)]
/// async fn with_logging() -> rivio::Result<()> {
///     // async test code with log output on failure
///     Ok(())
/// }
/// ```
///
/// # Supported Attributes
///
/// - `io_memory = N` — pre-registered I/O memory size in bytes
/// - `entries = N` — io_uring ring size
/// - `spin_before_wait = N` — spin-poll iterations before blocking (default: 0)
/// - `test = path::to::test` — custom test attribute (default: `test`)
///
/// # Errors
///
/// Produces a compile error if applied to a non-async function.
#[proc_macro_attribute]
pub fn test(attr: TokenStream, item: TokenStream) -> TokenStream {
    entry::expand(attr.into(), item.into(), entry::Kind::Test)
        .unwrap_or_else(|e| e.to_compile_error())
        .into()
}
