//! # rivio
//!
//! `rivio` is a lightweight asynchronous runtime built on top of Linux `io_uring`.
//! It follows the thread-per-core architecture for optimal performance: (almost) all
//! types are `!Send` and `!Sync`, avoiding cross-thread synchronisation entirely.
//!
//! Each thread runs its own [`Executor`](executor::Executor) with a dedicated `io_uring`
//! ring, enabling zero-contention I/O at the kernel level. Tasks are spawned onto the
//! local executor and driven forward by polling the ring for completions.
//!
//! ## Getting Started
//!
//! The [`#[rivio::main]`](crate::main) macro transforms an async function into a synchronous
//! entry point that creates an executor and runs the body:
//!
//! ```
//! use rivio::prelude::*;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let result = rivio::spawn(async { 42 }).await;
//!     assert_eq!(result, 42);
//!     Ok(())
//! }
//! ```
//!
//! For fine-grained control, the [`#[rivio::main]`](crate::main) macro can be configured via attributes:
//!
//! ```
//! use rivio::prelude::*;
//!
//! #[rivio::main(io_memory = 2_097_152)]
//! async fn main() -> rivio::Result<()> {
//!     // ... body ...
//!     Ok(())
//! }
//! ```
//!
//! Alternatively or in scenarios outside of `main`, [`Executor::builder`](executor::Executor::builder)
//! can be used to configure and run an executor.
//!
//! ```
//! use rivio::prelude::*;
//!
//! fn main() -> rivio::Result<()> {
//!     let executor = Executor::builder()
//!         .io_memory(2 * 1024 * 1024)  // 2 MiB pre-registered I/O memory
//!         .build()?;
//!     executor.block_on(async {
//!         // ... body ...
//!     })?;
//!     Ok(())
//! }
//! ```
//!
//! ## Task Spawning
//!
//! Tasks are lightweight async computations running on the executor. Spawn them
//! with [`spawn`] and await their result via [`TaskHandle`](executor::TaskHandle):
//!
//! ```
//! use rivio::prelude::*;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let handle = rivio::spawn(async { 1 + 1 });
//!     assert_eq!(handle.await, 2);
//!     Ok(())
//! }
//! ```
//!
//! Dropping a [`TaskHandle`](executor::TaskHandle) will cancel the underlying task.
//! [`cancel`](executor::TaskHandle::cancel) does the same, but is more explicit.
//!
//! ```
//! use std::cell::Cell;
//! use std::rc::Rc;
//! use rivio::prelude::*;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let done = Rc::new(Cell::new(false));
//!     let done_clone = done.clone();
//!
//!     let handle = rivio::spawn(async move { done_clone.set(true); });
//!     handle.cancel();
//!
//!     assert!(!done.get());
//!     Ok(())
//! }
//! ```
//!
//! To keep a task running even if the [`TaskHandle`](executor::TaskHandle) is dropped,
//! use [`detach`](executor::TaskHandle::detach).
//!
//! ```
//! use std::cell::Cell;
//! use std::rc::Rc;
//! use rivio::prelude::*;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let done = Rc::new(Cell::new(false));
//!     let done_clone = done.clone();
//!
//!     let handle = rivio::spawn(async move { done_clone.set(true); });
//!     handle.detach();
//!
//!     rivio::yield_now().await;
//!
//!     assert!(done.get());
//!     Ok(())
//! }
//! ```
//!
//! ### Task sets
//!
//! A [`TaskSet`](task_set::TaskSet) can be used to spawn related tasks and keep track of their
//! results collectively. See the module and struct documentation for details.
//!
//! ```
//! use futures_util::StreamExt;
//! use rivio::prelude::*;
//! use rivio::task_set::TaskSet;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let mut set = TaskSet::new();
//!     for i in 0..10 {
//!         set.spawn(async move { i * 2 });
//!     }
//!
//!     let sum = set.fold(0, |acc, x| async move { acc + x }).await;
//!     assert_eq!(sum, 90);
//!     Ok(())
//! }
//! ```
//!
//! ### Task queues
//!
//! In cases where simple [`TaskSet`](task_set::TaskSet)s are insufficient, a first-class task queue
//! can be created via [`create_task_queue`](executor::Executor::create_task_queue).
//!
//! The passed [`TaskQueueConfig`](executor::TaskQueueConfig) configures how the queue and all
//! contained tasks behave, e.g. how many shares the tasks are allowed to consume or how
//! they should behave once [`block_on`](executor::Executor::block_on) exits.
//!
//! ## Multi-threading
//!
//! rivio is optimized for single-threaded scenarios and uses Rust's type system to
//! enforce this on type level. It is impossible to send most types across thread
//! boundaries, ensuring the workload running on a rivio executor stays within
//! the same thread.
//!
//! To make use of multiple cores, an [`ExecutorPool`](executor::ExecutorPool) can be used
//! to run the same async main function or future on multiple threads. The easiest way
//! to start a multi-threaded server application is by using [`#[rivio:pool]`](crate::pool):
//!
//! ```
//! use rivio::prelude::*;
//!
//! #[rivio::pool]
//! async fn main(thread_index: usize) {
//!     // ... body ...
//!     # let _ = thread_index;
//! }
//! ```
//!
//! A common scenario is distributing work from incoming network connections across multiple threads,
//! which is possible by
//!
//! ```no_run
//! use std::net::Ipv4Addr;
//! use rivio::prelude::*;
//!
//! #[rivio::pool]
//! async fn main(_index: usize) {
//!     let listener = rivio::net::TcpListenerBuilder::new()
//!         .reuseport(true)
//!         .bind((Ipv4Addr::LOCALHOST, 8000u16))
//!         .await
//!         .expect("failed to bind listener");
//!
//!     // `reuseport(true)` allows multiple listeners from all threads to bind to the same port,
//!     // causing the kernel to distribute incoming connections between the listeners
//!     # let _ = listener;
//! }
//! ```
//!
//! More utilities for spreading workload over multiple threads will follow in future versions.
//!
//! ## File-System Access
//!
//! The [`fs`] module provides asynchronous file operations. Reading and writing
//! require explicit buffer management — you allocate a buffer, pass it to the
//! operation, and get it back (potentially filled) on completion.
//!
//! ```no_run
//! use std::path::Path;
//! use rivio::fs::{File, create_dir_all};
//! use rivio::prelude::*;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let folder = Path::new("/tmp");
//!     create_dir_all(&folder).await?;
//!
//!     let file = File::options()
//!         .read(true)
//!         .write(true)
//!         .create(true)
//!         .open(folder.join("example.txt"))
//!         .await?;
//!
//!     // Write an entire buffer (retries partial writes automatically)
//!     // Note: Simply passing `b"hello"` does not work as `&[u8; N]`
//!     // cannot represent the result of a partial write.
//!     // Use `&b"..."[..]` to make it a `&[u8]` which works here.
//!     file.write_all(0, &b"hello"[..]).await?;
//!
//!     // Read into an allocated buffer
//!     let buffer = Cursor::new(vec![0u8; 64]);
//!     let buffer = file.read(0, buffer).await?;
//!     assert_eq!(buffer, b"hello");
//!
//!     Ok(())
//! }
//! ```
//!
//! ### Direct I/O
//!
//! For workloads that benefit from bypassing the page cache, [`DioFile`](fs::DioFile)
//! provides direct I/O as a first-class feature. It handles alignment requirements
//! automatically via [`DioFile::alloc_dio_buffer`](fs::DioFile::alloc_dio_buffer):
//!
//! ```no_run
//! use bytes::BufMut;
//! use rivio::{prelude::*, fs::DioFile};
//!
//! #[rivio::main(io_memory = 2097152)]
//! async fn main() -> rivio::Result<()> {
//!     let file = DioFile::create("/tmp/rivio-dio-example.txt").await?;
//!
//!     // `alloc_dio_buffer` also returns an `IoBuffer` and encodes
//!     // the direct I/O requirements into it.
//!     let mut buffer = file.alloc_dio_buffer(64);
//!     buffer.put(&b"direct I/O data"[..]);
//!
//!     let (_, written) = file.write(0, buffer).await?;
//!     // Direct I/O writes full blocks; truncate to the actual data length
//!     file.ftruncate(15).await?;
//!
//!     Ok(())
//! }
//! ```
//!
//! ## Networking
//!
//! The [`net`] module provides TCP networking primitives.
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::net::{TcpListener, TcpStream};
//! use rivio::net::socket::SocketMethods;
//! use rivio::uring::Ipv4SocketAddr;
//! use rivio::uring::op::SendFlags;
//! use std::net::Ipv4Addr;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     // Bind and listen
//!     let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 8080)).await?;
//!
//!     // Connect from the same executor
//!     let client = TcpStream::connect(listener.local_addr()).await?;
//!
//!     // Send data
//!     let (_, sent) = client.send(&b"ping"[..], SendFlags::default()).await?;
//!     assert_eq!(sent, 4);
//!
//!     client.close().await?;
//!     Ok(())
//! }
//! ```
//!
//! For high-throughput scenarios, sockets can be promoted to fixed file descriptors
//! and multishot operations (accept, recv) can be used to process many events with
//! a single submission:
//!
//! ```no_run
//! use std::net::Ipv4Addr;
//! use futures_util::StreamExt;
//! use rivio::prelude::*;
//! use rivio::net::{TcpListener, TcpStream};
//! use rivio::net::socket::SocketMethods;
//! use rivio::uring::Ipv4SocketAddr;
//! use rivio::uring::op::{AcceptFlags, SendFlags};
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 8080)).await?;
//!
//!     // Promote to a fixed fd for lower per-operation overhead
//!     let mut stream = TcpStream::connect(listener.local_addr()).await?;
//!     stream.promote_to_fixed()?;
//!
//!     // Multishot accept: one submission handles many incoming connections
//!     let mut incoming = std::pin::pin!(listener.accept_many(AcceptFlags::default()));
//!     if let Some(result) = incoming.as_mut().next().await {
//!         let peer: TcpStream<Ipv4SocketAddr> = result?;
//!         // handle peer...
//!         peer.close().await?;
//!     }
//!     drop(incoming);
//!
//!     stream.close().await?;
//!     Ok(())
//! }
//! ```
//!
//! ## Memory management
//!
//! In rivio, memory management is explicit, meaning you control where memory is allocated
//! and how it is (re-)used as read or write buffers.
//!
//! For details of the underlying memory model, structs and traits, see [`rivio::uring::memory`](crate::uring::memory).
//!
//! ### I/O Memory
//!
//! Executors can pre-allocate and register memory with the kernel. Operations
//! using registered memory skip the per-call page-table walk, reducing latency.
//!
//! The [`IoBuffer`](memory::io::IoBuffer) type transparently allocates from
//! registered memory when available, falling back to the heap otherwise.
//! It abstracts all the described details and provides an easy-to-use but powerful
//! user-facing API.
//!
//! ```
//! use rivio::{prelude::*, fs::File};
//!
//! #[rivio::main(io_memory = 2097152)]
//! async fn main() -> rivio::Result<()> {
//!     let file = File::open("/etc/hostname").await?;
//!
//!     // Allocate from registered I/O memory when possible
//!     let buffer = file.alloc_io_buffer(256);
//!     let buffer = file.read(0, buffer).await?;
//!     println!("hostname: {}", String::from_utf8_lossy(&buffer));
//!
//!     // Same can be done without a file handle for other scenarios
//!     // This even works outside of an active rivio executor in which case
//!     // it falls back to a heap allocation transparently
//!     let buffer = rivio::alloc_io_buffer(256);
//!     # _ = buffer;
//!
//!     Ok(())
//! }
//! ```
//!
//! [`IoBuffer`](memory::io::IoBuffer)s implicitly use [`using_io_buffer_read`](memory::io::using_io_buffer_read)
//! and [`using_io_buffer_write`](memory::io::using_io_buffer_write) when being used for reading and writing
//! operations.
//!
//! ### Provided Buffer Groups
//!
//! For multishot receive operations, the kernel can select buffers from a
//! pre-registered group rather than the application providing one per call.
//! This amortises submission overhead across many completions:
//!
//! ```no_run
//! use rivio::prelude::*;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let executor = Executor::current().unwrap();
//!
//!     // Allocate a buffer group: 16 buffers of 4096 bytes each
//!     let group = executor.provided_buffer_groups_mut().alloc_group(16 * 4096, 4096);
//!
//!     // Wait until the buffers are actually provided to the kernel
//!     rivio::await_group_ready(&group).await;
//!
//!     // The group can now be used with multishot recv/read operations
//!     // via `using_group(group)` as the buffer parameter.
//!     // TODO: fill this example with real code
//!     Ok(())
//! }
//! ```
//!
//! ## Timers
//!
//! The [`time`] module provides [`Timer`](time::Timer), a future that resolves
//! after a given duration using `io_uring`'s `IORING_OP_TIMEOUT`:
//!
//! ```
//! use std::time::Duration;
//! use rivio::prelude::*;
//! use rivio::time::Timer;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     Timer::new(Duration::from_millis(50)).await?;
//!     // 50ms have elapsed
//!     Ok(())
//! }
//! ```
//!
//! ### Per-Operation Timeouts
//!
//! Any single-operation future supports [`timeout`](op_chain::ChainableOps::timeout) to cancel it
//! if it doesn't complete in time. The timeout is enforced at the kernel level
//! with zero userspace overhead:
//!
//! ```
//! use std::time::Duration;
//! use rivio::prelude::*;
//! use rivio::op_future::NopFuture;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     let ex = Executor::current().unwrap();
//!     NopFuture::new(ex, ())
//!         .timeout(Duration::from_secs(5))
//!         .await
//! }
//! ```
//!
//! If the operation completes before the deadline, the result is returned
//! normally. If the timeout fires first, the future resolves with
//! [`std::io::ErrorKind::TimedOut`].
//!
//! ## Signal Handling
//!
//! The [`signal`] module provides async signal handling via `signalfd` and `io_uring`.
//! Signals are consumed without traditional signal handlers:
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::signal;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     // Wait for Ctrl+C
//!     signal::ctrl_c().await?;
//!     println!("Shutting down...");
//!     Ok(())
//! }
//! ```
//!
//! See [`signal::shutdown`] for a combined SIGINT + SIGTERM handler useful for
//! graceful server shutdown.
//!
//! # Error Handling
//!
//! All fallible operations return [`Result<T>`], which is an alias for
//! `std::result::Result<T, error_stack::Report<Error>>`. The [`Error`] enum
//! distinguishes between I/O failures, alignment issues, unsupported operations,
//! and other errors. Use [`Error::downcast_io`] to extract the underlying
//! [`std::io::Error`] when needed.

#![warn(clippy::pedantic, clippy::undocumented_unsafe_blocks)]
#![deny(unsafe_op_in_unsafe_fn)]
#![allow(clippy::must_use_candidate, clippy::missing_transmute_annotations)]

#[cfg(kernel_too_old)]
compile_error!(
    "rivio requires Linux kernel >= 5.6. \
     Set RIVIO_KERNEL_VERSION=5.6 or higher, or build on a supported kernel."
);

use std::task::Poll;

use error_stack::Report;
pub use futures_util::join;
pub use futures_util::select;
pub use futures_util::select_biased;
pub use futures_util::try_join;
pub use rivio_uring as uring;

#[cfg(feature = "macros")]
pub use rivio_macros::{main, pool, test};
use rivio_uring::probe::UringOperation;

pub use self::join::{join_vec, try_join_vec};
pub use self::select::select_vec;

pub mod blocking;
pub mod budget;
#[cfg(feature = "channel")]
pub mod channel;
pub mod close_guard;
pub mod executor;
pub mod fd_table;
pub mod fs;
pub mod io;
mod join;
pub mod memory;
pub mod net;
pub mod op_chain;
pub mod op_future;
pub mod op_stream;
pub mod op_timeout;
pub mod pipe;
pub mod recoverable;
#[cfg(feature = "sync")]
mod scope;
mod select;
pub mod signal;
pub mod stdio;
#[cfg(feature = "sync")]
pub mod sync;
pub mod task_set;
pub mod time;
pub mod utils;
pub mod zerocopy;

/// Commonly used types and functions for easy importing.
pub mod prelude {
    pub use crate::close_guard::{CloseGuard, SilentClose};
    pub use crate::executor::{
        Executor, ExecutorBuilder, ExecutorPool, ExecutorPoolBuilder, OnExit, TaskHandle,
        TaskQueue, TaskQueueConfig, TaskQueueId,
    };
    pub use crate::io::{AsyncRead, AsyncWrite};
    pub use crate::memory::io::{IoBuffer, using_io_buffer_read, using_io_buffer_write};
    pub use crate::memory::io_view::{
        IoBufferView, UsingIoBufferViewWrite, using_io_buffer_view_write,
    };
    pub use crate::net::socket::{IntoSocketMethods, SocketMethods};
    pub use crate::op_chain::{Chainable, ChainableOps};
    pub use crate::recoverable::RecoverableFuture;
    pub use crate::task_set::TaskSet;

    // Also export some important types from rivio_uring
    pub use rivio_uring::fd::AsFd;
    pub use rivio_uring::memory::{IntoStableRawSlice, cursor::Cursor};
    pub use rivio_uring::op::{
        IntoReadKind, IntoRecvKind, IntoSendKind, IntoWriteKind, MadviseAdvice, using_buf,
        using_buf_mut, using_buf_mut_registered, using_buf_registered, using_group,
    };
}

pub use blocking::spawn_blocking;
pub use budget::{DEFAULT_PREEMPTION_BUDGET, unconstrained};
#[cfg(feature = "sync")]
pub use scope::{Scope, scope};

/// Shorthand for `std::result::Result<T, error_stack::Report<Error>>` used throughout this crate.
pub type Result<T> = std::result::Result<T, error_stack::Report<Error>>;

/// Executes a blocking syscall that returns a C `int` result.
/// Returns `Ok(ret)` if the return value is >= 0, or an error wrapping
/// `last_os_error` with `Error::IO` context if negative.
pub(crate) fn blocking_syscall(ret: i32) -> Result<i32> {
    if ret < 0 {
        let io_err = std::io::Error::last_os_error();
        Err(Report::new(io_err).change_context(Error::IO))
    } else {
        Ok(ret)
    }
}

/// Error type used by this crate.
#[derive(thiserror::Error)]
pub enum Error {
    /// Returned when [`crate::executor::Executor::block_on`] is called while an executor is
    /// already active on the current thread.
    #[error("an executor is already entered in the current thread")]
    Enter,
    /// A kernel I/O operation failed. Use [`Error::downcast_io`] to retrieve the underlying
    /// [`std::io::Error`].
    #[error("an I/O error occurred")]
    IO,
    /// A buffer did not satisfy the alignment requirements of the requested operation
    /// (e.g., direct I/O requires page-aligned buffers).
    #[error("alignment requirements not satisfied")]
    Unaligned,
    /// The write operation was invalid, e.g. because the buffer was empty.
    #[error("requested write operation is invalid")]
    InvalidWrite,
    /// A write operation returned zero bytes while data remained, indicating no progress.
    #[error("write returned zero bytes")]
    WriteZero,
    /// A read operation reached end-of-file before the requested amount of data was read.
    #[error("unexpected end of file")]
    UnexpectedEof,
    /// Data read from a source was not valid UTF-8.
    #[error("invalid UTF-8 data")]
    InvalidUtf8,
    /// The `io_uring` kernel does not support the requested operation.
    #[error("operation not supported by the current kernel: {}", *.0 as u32)]
    OperationNotSupported(UringOperation),
    /// A thread in an [`ExecutorPool`](crate::executor::ExecutorPool) panicked.
    ///
    /// The panic payload is preserved and can be accessed via
    /// [`Error::take_panic_payload`].
    #[error("pool thread panicked")]
    ThreadPanicked(std::sync::Mutex<Option<Box<dyn std::any::Any + Send>>>),
    /// A catch-all variant for errors that do not fit any of the above categories.
    #[error(transparent)]
    Other(Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// Wraps any other error in the corresponding variant.
    pub fn other(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Other(Box::new(error))
    }

    /// Takes the panic payload from a [`Error::ThreadPanicked`] variant.
    ///
    /// The returned value can be inspected or passed to
    /// [`std::panic::resume_unwind`] to propagate the panic.
    ///
    /// Returns [`None`] if this is not a `ThreadPanicked` variant or if the
    /// payload was already taken.
    pub fn take_panic_payload(&self) -> Option<Box<dyn std::any::Any + Send>> {
        match self {
            Self::ThreadPanicked(mutex) => {
                let mut guard = mutex.lock().ok()?;
                std::mem::take(&mut *guard)
            }
            _ => None,
        }
    }

    /// Tries to downcast this error into a [`std::io::Error`] if possible.
    pub fn downcast_io(this: &Report<Self>) -> Option<&std::io::Error> {
        if let Self::Other(other) = this.current_context()
            && let Some(io_err) = other.downcast_ref()
        {
            return Some(io_err);
        }
        this.downcast_ref()
    }

    fn discriminant(&self) -> u8 {
        match self {
            Error::Enter => 0,
            Error::IO => 1,
            Error::Unaligned => 2,
            Error::InvalidWrite => 3,
            Error::WriteZero => 4,
            Error::UnexpectedEof => 5,
            Error::InvalidUtf8 => 6,
            Error::OperationNotSupported(_) => 7,
            Error::ThreadPanicked(_) => 8,
            Error::Other(_) => 9,
        }
    }
}

impl PartialEq for Error {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            // These variants carry opaque payloads that cannot be compared
            (Self::Other(_) | Self::ThreadPanicked(_), _)
            | (_, Self::Other(_) | Self::ThreadPanicked(_)) => false,
            // This is the default impl for enumerations
            _ => std::mem::discriminant(self) == std::mem::discriminant(other),
        }
    }
}

impl Eq for Error {}

impl PartialOrd for Error {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Error {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // TODO: order by std::mem::discriminant(self) once stable
        self.discriminant().cmp(&other.discriminant())
    }
}

impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Enter => write!(f, "Enter"),
            Self::IO => write!(f, "IO"),
            Self::Unaligned => write!(f, "Unaligned"),
            Self::InvalidWrite => write!(f, "InvalidWrite"),
            Self::WriteZero => write!(f, "WriteZero"),
            Self::UnexpectedEof => write!(f, "UnexpectedEof"),
            Self::InvalidUtf8 => write!(f, "InvalidUtf8"),
            Self::OperationNotSupported(op) => {
                f.debug_tuple("OperationNotSupported").field(op).finish()
            }
            Self::ThreadPanicked(_) => write!(f, "ThreadPanicked(..)"),
            Self::Other(err) => f.debug_tuple("Other").field(err).finish(),
        }
    }
}

/// Spawns a new future into the currently entered executor.
///
/// # Panics
///
/// This function panics if no executor is entered.
#[inline]
pub fn spawn<F: Future + 'static>(future: F) -> executor::TaskHandle<'static, F::Output> {
    let executor = executor::Executor::current().expect("`spawn` called outside of an executor");
    executor.spawn(future)
}

/// Spawns a background task into the currently entered executor.
///
/// Background tasks run concurrently with regular (foreground) tasks but do
/// not prevent [`Executor::block_on`](executor::Executor::block_on) from
/// returning. When all foreground tasks complete, background tasks are
/// automatically cancelled.
///
/// Use this for housekeeping work that should run for the lifetime of the
/// executor but must not keep it alive — for example cache eviction,
/// periodic metrics flushing, or heartbeat timers.
///
/// The returned [`TaskHandle`](executor::TaskHandle) behaves identically to one
/// from [`spawn`]: it can be awaited, detached, or cancelled.
///
/// # Panics
///
/// This function panics if no executor is entered.
#[inline]
pub fn spawn_background<F: Future + 'static>(
    future: F,
) -> executor::TaskHandle<'static, F::Output> {
    let executor =
        executor::Executor::current().expect("`spawn_background` called outside of an executor");
    executor.spawn_background(future)
}

/// Helper that causes the calling future to yield control back to the executor.
///
/// This helper works by returning [`Poll::Pending`] once.
///
/// Note that this helper does not guarantee immediate yielding. If it is used
/// in combination with other futures, e.g. using [`select_biased!`],
/// control will not be yielded back as expected.
#[inline]
pub async fn yield_now() {
    let mut ready = false;
    std::future::poll_fn(|cx| {
        if ready {
            Poll::Ready(())
        } else {
            ready = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Allocates a buffer that is suited for I/O operations.
///
/// Internally, this method tries to allocate a chunk from the executor's registered memory.
/// If no executor is available or no I/O memory can be allocated, the returned buffer
/// is instead allocated from the system heap.
///
/// Passing `len = 0` returns a valid empty buffer without allocating any memory.
///
/// # Panics
///
/// This method panics if the determined layout is invalid.
pub fn alloc_io_buffer(len: usize) -> memory::io::IoBuffer {
    memory::io::IoBuffer::alloc_from_current(len, None)
}

/// Allocates a buffer that is suited for I/O operations.
///
/// Internally, this method tries to allocate a chunk from the executor's registered memory.
/// If no executor is available or no I/O memory can be allocated, the returned buffer
/// is instead allocated from the system heap.
///
/// Passing `len = 0` returns a valid empty buffer without allocating any memory.
///
/// # Panics
///
/// This method panics if the determined layout is invalid.
pub fn alloc_io_buffer_with_requirements(
    len: usize,
    requirements: memory::io::IoRequirements,
) -> memory::io::IoBuffer {
    memory::io::IoBuffer::alloc_from_current(len, Some(requirements))
}

/// Waits until a provided buffer group is ready to be used, meaning at least one buffer
/// has been successfully provided to the kernel.
///
/// Note that this helper only works for groups that have been allocated via an executor's
/// provided buffer groups, e.g. using [`crate::executor::Executor::provided_buffer_groups_mut`].
/// Passing any manually created group into this function will cause the future to never complete.
///
/// If the group is just created and immediately used as source for a multishot operation,
/// the operation will fail as none of the group's buffers are provided yet. The executor
/// will typically provide buffers automatically to the kernel before it enters I/O, meaning
/// if there is an I/O operation placed between group creation and usage (e.g. opening a file,
/// binding a socket, ...), then the group will be ready by the time it is needed. In other cases,
/// this helper can be used to ensure the group is ready before an operation is using it.
pub async fn await_group_ready(
    group: &rivio_uring::memory::provided_buffer::Group<crate::memory::io::IoMemory>,
) {
    // The executor re-provides buffers before every I/O, so yielding until at least
    // one buffer is provided is enough.
    std::future::poll_fn(|cx| {
        if group.has_provided_buffer() {
            Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use bytes::{Buf, BufMut};
    use rivio_uring::probe::UringOperation;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::enter(Error::Enter, "already entered")]
    #[case::io(Error::IO, "I/O")]
    #[case::unaligned(Error::Unaligned, "alignment")]
    #[case::invalid_write(Error::InvalidWrite, "write")]
    #[case::operation_not_supported(
        Error::OperationNotSupported(UringOperation::Nop),
        "not supported"
    )]
    #[test_log::test]
    fn test_error_display(#[case] err: Error, #[case] expected: &str) {
        assert!(
            err.to_string().contains(expected),
            "error display should contain {expected:?}, got: {err}"
        );
    }

    #[test_log::test]
    fn test_error_other_wraps() {
        let io_err = std::io::Error::other("test error");
        let err = Error::other(io_err);
        assert!(
            matches!(err, Error::Other(_)),
            "Error::other should produce Error::Other variant"
        );
    }

    #[test_log::test]
    fn test_error_equality() {
        assert_eq!(Error::IO, Error::IO, "IO == IO");
        assert_ne!(Error::IO, Error::Enter, "IO != Enter");
    }

    #[test_log::test]
    fn test_error_other_never_equal() {
        let e1 = Error::other(std::io::Error::other("a"));
        let e2 = Error::other(std::io::Error::other("b"));
        assert_ne!(e1, e2, "two Other errors should not be equal");
        // Other is never equal to anything, including IO
        assert_ne!(
            Error::other(std::io::Error::other("x")),
            Error::IO,
            "Other != IO"
        );
    }

    #[test_log::test]
    fn test_error_downcast_io_with_io_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file not found");
        let report = error_stack::Report::new(io_err).change_context(Error::IO);
        let result = Error::downcast_io(&report);
        assert!(
            result.is_some(),
            "downcast_io should find an io::Error in the report"
        );
    }

    #[test_log::test]
    fn test_error_downcast_io_with_other_error() {
        let io_err = std::io::Error::new(std::io::ErrorKind::BrokenPipe, "broken pipe");
        let report = error_stack::Report::new(Error::other(io_err));
        let result = Error::downcast_io(&report);
        assert!(
            result.is_some(),
            "downcast_io should find the wrapped io::Error in Other variant"
        );
    }

    #[test_log::test]
    fn test_error_downcast_io_returns_none_for_enter_error() {
        let report = error_stack::Report::new(Error::Enter);
        let result = Error::downcast_io(&report);
        assert!(
            result.is_none(),
            "downcast_io should return None when no io::Error is present"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "`spawn` called outside of an executor")]
    fn test_spawn_panics_outside_executor() {
        drop(spawn(async { 7u32 }));
    }

    #[test_log::test]
    fn test_spawn_inside_executor() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let handle = spawn(async { 7u32 });
                assert_eq!(handle.await, 7, "spawned task should return 7");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_alloc_io_buffer_returns_buffer() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let buf = alloc_io_buffer(128);
                assert!(
                    buf.remaining_mut() + buf.remaining() >= 128,
                    "buffer capacity should be at least 128 bytes"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_alloc_io_buffer_outside_executor() {
        let buf = alloc_io_buffer(64);
        assert!(
            buf.remaining_mut() + buf.remaining() >= 64,
            "buffer capacity should be at least 64 bytes"
        );
    }

    #[test_log::test]
    fn test_alloc_io_buffer_with_requirements() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let requirements = memory::io::IoRequirements::default();
                let buf = alloc_io_buffer_with_requirements(64, requirements);
                assert!(
                    buf.remaining_mut() + buf.remaining() >= 64,
                    "buffer capacity should be at least 64 bytes"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_alloc_io_buffer_zero_returns_empty() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let buf = alloc_io_buffer(0);
                assert_eq!(
                    buf.remaining(),
                    0,
                    "empty buffer should have no readable bytes"
                );
                assert_eq!(
                    buf.remaining_mut(),
                    0,
                    "empty buffer should have no writable space"
                );
                assert_eq!(
                    buf.as_ref(),
                    &[] as &[u8],
                    "empty buffer slice should be empty"
                );
                assert_eq!(buf.capacity(), 0, "empty buffer capacity should be zero");
                assert_eq!(
                    buf.allocated_len(),
                    0,
                    "empty buffer should have zero allocated length"
                );
                assert!(
                    !buf.is_io_memory(),
                    "empty buffer should not report as I/O memory"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_alloc_io_buffer_zero_outside_executor() {
        let buf = alloc_io_buffer(0);
        assert_eq!(
            buf.remaining(),
            0,
            "empty buffer should have no readable bytes"
        );
        assert_eq!(
            buf.remaining_mut(),
            0,
            "empty buffer should have no writable space"
        );
        assert_eq!(
            buf.as_ref(),
            &[] as &[u8],
            "empty buffer slice should be empty"
        );
        assert_eq!(buf.capacity(), 0, "empty buffer capacity should be zero");
        assert_eq!(
            buf.allocated_len(),
            0,
            "empty buffer should have zero allocated length"
        );
    }

    #[test_log::test]
    fn test_yield_now() {
        let executor = crate::utils::tests::make_executor();
        executor.block_on(yield_now()).unwrap();
    }

    #[test_log::test]
    fn test_await_group_ready_resolves_when_buffers_available() {
        let executor = crate::utils::tests::make_executor();
        executor
            .block_on(async {
                let group = executor
                    .provided_buffer_groups_mut()
                    .alloc_group(4 * 512, 512);
                group.mark_all_as_provided();
                await_group_ready(&group).await;
                assert!(
                    group.has_provided_buffer(),
                    "group should still have a provided buffer after await_group_ready"
                );
            })
            .unwrap();
    }

    #[derive(Debug)]
    struct NotAnIoError;
    impl std::fmt::Display for NotAnIoError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "not an io error")
        }
    }
    impl std::error::Error for NotAnIoError {}

    #[test_log::test]
    fn test_error_downcast_io_other_variant_no_io_error() {
        let report = error_stack::Report::new(Error::other(NotAnIoError));
        let result = Error::downcast_io(&report);
        assert!(
            result.is_none(),
            "downcast_io should return None when Other wraps a non-io::Error"
        );
    }
}
