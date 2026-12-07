//! Asynchronous signal handling.
//!
//! This module provides a mechanism for receiving Unix signals asynchronously
//! using a global broadcast signal driver. Signals are delivered reliably to all
//! subscribers regardless of the process's thread setup.
//!
//! # Overview
//!
//! The module exposes three levels of API:
//!
//! - [`ctrl_c()`] — waits for `SIGINT` (Ctrl+C).
//! - [`shutdown()`] — waits for either `SIGINT` or `SIGTERM`, covering the
//!   most common graceful shutdown triggers.
//! - [`Signal`] + [`SignalKind`] — general-purpose listener for any signal.
//!
//! # How It Works
//!
//! Under the hood, the module uses a process-wide broadcast signal driver:
//! 1. A `sigaction` handler is installed for each signal kind that has subscribers.
//! 2. When any thread receives the signal, the handler writes to a master eventfd.
//! 3. A dedicated broadcaster thread monitors master eventfds via `epoll` and
//!    notifies all subscribers by writing to their per-subscriber eventfds.
//! 4. Each subscriber's `io_uring` read on its eventfd completes, resolving the future.
//!
//! This design ensures reliable delivery regardless of which thread the kernel
//! delivers the signal to, including uncontrolled background threads.
//!
//! # Multi-Thread Safety
//!
//! Unlike `signalfd`-based approaches, this module works correctly in all
//! multi-threaded scenarios:
//! - Multiple executor threads (e.g., [`ExecutorPool`](crate::executor::ExecutorPool))
//! - Background threads that don't participate in signal masking
//! - Mixed workloads with third-party threading libraries
//!
//! # Examples
//!
//! ## Simple Ctrl+C Handler
//!
//! ```no_run
//! use rivio::signal;
//!
//! # async fn example() -> rivio::Result<()> {
//! signal::ctrl_c().await?;
//! println!("Received Ctrl+C, shutting down...");
//! # Ok(())
//! # }
//! ```
//!
//! ## Listening for a Specific Signal
//!
//! ```no_run
//! use rivio::signal::{Signal, SignalKind};
//!
//! # async fn example() -> rivio::Result<()> {
//! let sig = Signal::new(SignalKind::terminate())?;
//! sig.recv().await?;
//! println!("Received SIGTERM");
//! # Ok(())
//! # }
//! ```
//!
//! ## Graceful Server Shutdown
//!
//! A common pattern is to run a server loop alongside a shutdown signal listener
//! using [`select_biased!`](crate::select_biased). When the signal arrives, the server
//! loop is cancelled and cleanup can proceed:
//!
//! ```no_run
//! use rivio::prelude::*;
//! use rivio::{select_biased, signal};
//! use futures_util::FutureExt;
//!
//! #[rivio::main]
//! async fn main() -> rivio::Result<()> {
//!     // Race the server against a shutdown signal.
//!     select_biased! {
//!         () = run_server().fuse() => {},
//!         _ = signal::shutdown().fuse() => {},
//!     }
//!
//!     println!("Shutting down gracefully...");
//!     // Perform cleanup: flush buffers, close connections, etc.
//!     Ok(())
//! }
//!
//! async fn run_server() {
//!     loop {
//!         // Accept connections, handle requests, etc.
//!         # break;
//!     }
//! }
//! ```
//!
//! ## Repeated Signal Handling
//!
//! [`Signal::recv()`] can be called multiple times to handle repeated deliveries
//! of the same signal (e.g., for config reload on `SIGHUP`):
//!
//! ```no_run
//! use rivio::signal::{Signal, SignalKind};
//!
//! # async fn example() -> rivio::Result<()> {
//! let sig = Signal::new(SignalKind::hangup())?;
//! loop {
//!     sig.recv().await?;
//!     println!("Received SIGHUP — reloading configuration");
//!     // reload_config().await?;
//! }
//! # }
//! ```

mod driver;

use std::{
    os::fd::AsRawFd,
    pin::Pin,
    sync::{Arc, atomic::AtomicBool},
    task::{Context, Poll},
};

use error_stack::ResultExt;
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio_uring::{
    Cqe, Sqe,
    fd::Fd,
    op::{CheckedOp, KernelResidual},
    probe::UringOperation,
};

use crate::{
    Result,
    close_guard::{CloseGuard, SilentClose},
    executor::Executor,
    fd_table::FdSlot,
    op_future::OpFuture,
};

/// The kind of signal to listen for.
///
/// This is a thin wrapper around a signal number (`c_int`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignalKind(libc::c_int);

impl SignalKind {
    /// Creates a `SignalKind` from a raw signal number.
    #[inline]
    pub const fn from_raw(signum: libc::c_int) -> Self {
        Self(signum)
    }

    /// Returns the raw signal number.
    #[inline]
    pub const fn as_raw(self) -> libc::c_int {
        self.0
    }

    /// `SIGINT` — interrupt from keyboard (Ctrl+C).
    #[inline]
    pub const fn interrupt() -> Self {
        Self(libc::SIGINT)
    }

    /// `SIGTERM` — termination signal.
    #[inline]
    pub const fn terminate() -> Self {
        Self(libc::SIGTERM)
    }

    /// `SIGHUP` — hangup detected on controlling terminal.
    #[inline]
    pub const fn hangup() -> Self {
        Self(libc::SIGHUP)
    }

    /// `SIGQUIT` — quit from keyboard.
    #[inline]
    pub const fn quit() -> Self {
        Self(libc::SIGQUIT)
    }

    /// `SIGUSR1` — user-defined signal 1.
    #[inline]
    pub const fn user_defined1() -> Self {
        Self(libc::SIGUSR1)
    }

    /// `SIGUSR2` — user-defined signal 2.
    #[inline]
    pub const fn user_defined2() -> Self {
        Self(libc::SIGUSR2)
    }

    /// `SIGALRM` — timer signal from `alarm(2)`.
    #[inline]
    pub const fn alarm() -> Self {
        Self(libc::SIGALRM)
    }

    /// `SIGCHLD` — child stopped or terminated.
    #[inline]
    pub const fn child() -> Self {
        Self(libc::SIGCHLD)
    }

    /// `SIGIO` — I/O now possible.
    #[inline]
    pub const fn io() -> Self {
        Self(libc::SIGIO)
    }

    /// `SIGPIPE` — broken pipe.
    #[inline]
    pub const fn pipe() -> Self {
        Self(libc::SIGPIPE)
    }

    /// `SIGWINCH` — window resize signal.
    #[inline]
    pub const fn window_change() -> Self {
        Self(libc::SIGWINCH)
    }
}

impl std::fmt::Display for SignalKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self.0 {
            libc::SIGINT => "SIGINT",
            libc::SIGTERM => "SIGTERM",
            libc::SIGHUP => "SIGHUP",
            libc::SIGQUIT => "SIGQUIT",
            libc::SIGUSR1 => "SIGUSR1",
            libc::SIGUSR2 => "SIGUSR2",
            libc::SIGALRM => "SIGALRM",
            libc::SIGCHLD => "SIGCHLD",
            libc::SIGIO => "SIGIO",
            libc::SIGPIPE => "SIGPIPE",
            libc::SIGWINCH => "SIGWINCH",
            _ => return write!(f, "signal {}", self.0),
        };
        write!(f, "{name}")
    }
}

/// An `io_uring` operation that reads from an eventfd to detect signal delivery.
///
/// The broadcaster thread writes `1u64` to the subscriber's eventfd when the signal
/// arrives. This operation reads those 8 bytes to acknowledge delivery.
#[pin_project]
#[derive(Debug)]
struct EventfdRead {
    fd: Fd<'static>,
    buf: [u8; 8],
}

impl EventfdRead {
    fn new(fd: Fd<'static>) -> Self {
        Self { fd, buf: [0; 8] }
    }
}

impl CheckedOp for EventfdRead {
    type Ok = ();
    type Recoverable = ();
    fn recover(self: Pin<&mut Self>) {}

    fn description(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "read signal notification from eventfd {}", self.fd)
    }

    fn op_code(&self) -> UringOperation {
        UringOperation::Read
    }

    fn prepare(self: Pin<&mut Self>, sqe: &mut Sqe) {
        let this = self.project();
        let fd = this.fd.as_raw_fd();
        let buf_ptr = this.buf.as_mut_ptr().cast();

        // SAFETY: `sqe` is a valid SQE from the ring. `fd` is a valid eventfd owned by
        // this Signal. `buf_ptr` points to 8 bytes of writable memory (`self.buf`).
        // The buffer remains valid until completion because `self` is pinned.
        unsafe {
            rivio_uring::liburing::io_uring_prep_read(sqe.as_sqe_ptr(), fd, buf_ptr, 8, 0);
        }
    }

    fn complete_ok(self: Pin<&mut Self>, _cqe: &mut Cqe) {
        // The eventfd counter value is not meaningful — we only need to know
        // that at least one signal was delivered.
    }

    fn take_kernel_residual(self: Pin<&mut Self>) -> KernelResidual {
        None
    }
}

/// An asynchronous signal listener.
///
/// Created via [`Signal::new`], this struct subscribes to a specific signal via
/// the global broadcast signal driver. Each call to [`recv`](Signal::recv) waits
/// for the next occurrence of the signal.
///
/// # Thread Affinity
///
/// `Signal` is `!Send` and `!Sync` — it must be used on the thread that created it,
/// which matches rivio's thread-per-core architecture.
///
/// # Multi-Thread Delivery
///
/// Unlike per-thread `signalfd` approaches, the broadcast driver ensures that
/// ALL subscribers across ALL threads are notified when a signal arrives,
/// regardless of which thread the kernel delivers the signal to.
pub struct Signal {
    slot: FdSlot,
    kind: SignalKind,
    executor: Executor,
    subscriber_id: u64,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for Signal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signal")
            .field("kind", &self.kind)
            .field("fd", &self.slot.as_raw_fd())
            .finish_non_exhaustive()
    }
}

impl Signal {
    /// Creates a new signal listener for the given signal kind.
    ///
    /// On first call, this lazily initializes the global signal driver and spawns
    /// the broadcaster thread. A `sigaction` handler is installed for the signal
    /// (if not already), overriding the default disposition process-wide.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscriber eventfd cannot be created or the signal
    /// handler cannot be installed.
    ///
    /// # Panics
    ///
    /// Panics if called outside of an executor.
    pub fn new(kind: SignalKind) -> Result<Self> {
        let executor = Executor::current().expect("`Signal::new` called outside of an executor");
        let closed = Arc::new(AtomicBool::new(false));
        let subscriber_id = driver::next_subscriber_id();

        let raw_fd = driver::subscribe(kind.as_raw(), subscriber_id, Arc::clone(&closed))
            .map_err(|e| error_stack::Report::new(e).change_context(crate::Error::IO))
            .attach("failed to subscribe to signal")?;

        let slot = executor.register_fd(raw_fd);
        tracing::debug!(%kind, subscriber_id, "Created signal listener");

        Ok(Self {
            slot,
            kind,
            executor,
            subscriber_id,
            closed,
        })
    }

    /// Creates a new `Signal` from pre-existing components.
    ///
    /// This is used in tests where we bypass the global driver.
    #[cfg(test)]
    fn from_parts(raw_fd: std::os::fd::RawFd, kind: SignalKind, executor: Executor) -> Self {
        let slot = executor.register_fd(raw_fd);
        Self {
            slot,
            kind,
            executor,
            subscriber_id: driver::next_subscriber_id(),
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Returns the signal kind this listener was created for.
    #[inline]
    pub fn kind(&self) -> SignalKind {
        self.kind
    }

    /// Waits for the next signal to be delivered.
    ///
    /// Each call to `recv` waits for exactly one signal delivery. If multiple
    /// signals arrive before `recv` is called, eventfd semantics coalesce them
    /// into a single notification (matching traditional `signalfd` behavior).
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying read operation fails.
    pub fn recv(&self) -> SignalRecvFuture {
        SignalRecvFuture::new(self)
    }
}

impl SilentClose for Signal {
    #[inline]
    fn close_silently(self) {
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
        driver::unsubscribe(self.kind.as_raw(), self.subscriber_id);
        let _ = Box::pin(self.executor.close_fd(self.slot)).detach();
    }
}

/// Future returned by [`Signal::recv`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct SignalRecvFuture {
    #[pin]
    inner: OpFuture<EventfdRead>,
}

impl SignalRecvFuture {
    fn new(signal: &Signal) -> Self {
        // SAFETY: The FdSlot outlives all operations submitted through this method
        // because Signal owns the slot and outlives this future.
        let fd = unsafe { signal.slot.token().erase_lifetime() };
        Self {
            inner: OpFuture::new(signal.executor.clone(), EventfdRead::new(fd)),
        }
    }
}

impl Future for SignalRecvFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().inner.poll(cx).map_ok(|()| ())
    }
}

impl FusedFuture for SignalRecvFuture {
    fn is_terminated(&self) -> bool {
        self.inner.is_terminated()
    }
}

/// Waits for a `SIGINT` signal (Ctrl+C).
///
/// This is a convenience function for the common case of graceful shutdown
/// on Ctrl+C. It creates a [`Signal`] listener for `SIGINT` and waits for
/// the first signal delivery.
///
/// # Errors
///
/// Returns an error if the signal listener cannot be created or the read fails.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// use rivio::signal;
///
/// # async fn example() -> rivio::Result<()> {
/// signal::ctrl_c().await?;
/// println!("shutting down");
/// # Ok(())
/// # }
/// ```
pub async fn ctrl_c() -> Result<()> {
    let signal = Signal::new(SignalKind::interrupt())?;
    signal.recv().await
}

/// Waits for either `SIGINT` or `SIGTERM`, which are the two most common
/// signals for requesting graceful shutdown.
///
/// This is useful for servers and long-running processes that should shut
/// down cleanly on either Ctrl+C or a `kill` command.
///
/// # Errors
///
/// Returns an error if signal listeners cannot be created or a read fails.
///
/// # Panics
///
/// Panics if called outside of an executor.
///
/// # Examples
///
/// ```no_run
/// use rivio::signal;
///
/// # async fn example() -> rivio::Result<()> {
/// signal::shutdown().await?;
/// println!("graceful shutdown initiated");
/// # Ok(())
/// # }
/// ```
pub async fn shutdown() -> Result<()> {
    let sigint = CloseGuard::new(Signal::new(SignalKind::interrupt())?);
    let sigterm = CloseGuard::new(Signal::new(SignalKind::terminate())?);

    let mut sigint_recv = std::pin::pin!(sigint.recv());
    let mut sigterm_recv = std::pin::pin!(sigterm.recv());

    crate::select_biased! {
        result = sigint_recv => result,
        result = sigterm_recv => result,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::fmt;
    use std::os::fd::IntoRawFd;

    use rivio_uring::op::CheckedOp;
    use rivio_uring::probe::UringOperation;

    use crate::utils::tests::{cqe_with_result, make_executor};

    use super::*;

    struct Desc<'a>(&'a EventfdRead);
    impl fmt::Display for Desc<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            CheckedOp::description(self.0, f)
        }
    }

    /// Helper: creates an `expect_sqe` closure that simulates an eventfd read.
    fn expect_eventfd_read(executor: &crate::utils::tests::TestExecutor) {
        executor.expect_sqe(move |sqe| {
            if sqe.opcode != UringOperation::Read {
                return None;
            }
            // SAFETY: sqe.addr points to an 8-byte buffer for eventfd read.
            unsafe {
                std::ptr::write_bytes(sqe.addr as *mut u8, 0x01, 8);
            }
            Some(cqe_with_result(8))
        });
    }

    #[test_log::test]
    fn test_signal_kind_from_raw() {
        let kind = SignalKind::from_raw(42);
        assert_eq!(
            kind.as_raw(),
            42,
            "from_raw should preserve the signal number"
        );
    }

    #[test_log::test]
    fn test_signal_kind_well_known() {
        assert_eq!(SignalKind::interrupt().as_raw(), libc::SIGINT);
        assert_eq!(SignalKind::terminate().as_raw(), libc::SIGTERM);
        assert_eq!(SignalKind::hangup().as_raw(), libc::SIGHUP);
        assert_eq!(SignalKind::quit().as_raw(), libc::SIGQUIT);
        assert_eq!(SignalKind::user_defined1().as_raw(), libc::SIGUSR1);
        assert_eq!(SignalKind::user_defined2().as_raw(), libc::SIGUSR2);
        assert_eq!(SignalKind::alarm().as_raw(), libc::SIGALRM);
        assert_eq!(SignalKind::child().as_raw(), libc::SIGCHLD);
        assert_eq!(SignalKind::io().as_raw(), libc::SIGIO);
        assert_eq!(SignalKind::pipe().as_raw(), libc::SIGPIPE);
        assert_eq!(SignalKind::window_change().as_raw(), libc::SIGWINCH);
    }

    #[test_log::test]
    fn test_signal_kind_equality() {
        assert_eq!(
            SignalKind::interrupt(),
            SignalKind::interrupt(),
            "same kinds should be equal"
        );
        assert_ne!(
            SignalKind::interrupt(),
            SignalKind::terminate(),
            "different kinds should not be equal"
        );
    }

    #[test_log::test]
    fn test_signal_kind_copy() {
        let kind = SignalKind::interrupt();
        let copied = kind;
        assert_eq!(kind, copied, "copy should preserve value");
    }

    #[test_log::test]
    fn test_signal_kind_display_well_known() {
        assert_eq!(SignalKind::interrupt().to_string(), "SIGINT");
        assert_eq!(SignalKind::terminate().to_string(), "SIGTERM");
        assert_eq!(SignalKind::hangup().to_string(), "SIGHUP");
        assert_eq!(SignalKind::quit().to_string(), "SIGQUIT");
        assert_eq!(SignalKind::user_defined1().to_string(), "SIGUSR1");
        assert_eq!(SignalKind::user_defined2().to_string(), "SIGUSR2");
        assert_eq!(SignalKind::alarm().to_string(), "SIGALRM");
        assert_eq!(SignalKind::child().to_string(), "SIGCHLD");
        assert_eq!(SignalKind::io().to_string(), "SIGIO");
        assert_eq!(SignalKind::pipe().to_string(), "SIGPIPE");
        assert_eq!(SignalKind::window_change().to_string(), "SIGWINCH");
    }

    #[test_log::test]
    fn test_signal_kind_display_unknown() {
        let kind = SignalKind::from_raw(99);
        assert_eq!(kind.to_string(), "signal 99");
    }

    #[test_log::test]
    fn test_signal_kind_hash() {
        let mut set = HashSet::new();
        set.insert(SignalKind::interrupt());
        set.insert(SignalKind::terminate());
        set.insert(SignalKind::interrupt()); // duplicate
        assert_eq!(
            set.len(),
            2,
            "HashSet should deduplicate equal signal kinds"
        );
    }

    #[test_log::test]
    #[should_panic(expected = "`Signal::new` called outside of an executor")]
    fn test_signal_new_panics_outside_executor() {
        let _ = Signal::new(SignalKind::interrupt());
    }

    #[test_log::test]
    fn test_signal_debug_format() {
        let executor = make_executor();
        executor
            .block_on(async {
                let real_file = std::fs::File::open("/dev/null").expect("should open /dev/null");
                let raw_fd = real_file.into_raw_fd();
                let signal = Signal::from_parts(raw_fd, SignalKind::terminate(), executor.clone());
                let debug = format!("{signal:?}");
                assert!(
                    debug.contains("Signal"),
                    "debug output should contain struct name"
                );
                assert!(
                    debug.contains("SignalKind"),
                    "debug output should contain signal kind type"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_signal_kind_accessor() {
        let executor = make_executor();
        executor
            .block_on(async {
                let real_file = std::fs::File::open("/dev/null").expect("should open /dev/null");
                let raw_fd = real_file.into_raw_fd();
                let signal = Signal::from_parts(raw_fd, SignalKind::hangup(), executor.clone());
                assert_eq!(
                    signal.kind(),
                    SignalKind::hangup(),
                    "kind() should return the signal kind"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_signal_recv_completes_on_read() {
        let executor = make_executor();
        expect_eventfd_read(&executor);

        executor
            .block_on(async {
                let signal = Signal::from_parts(0, SignalKind::interrupt(), executor.clone());
                let result = signal.recv().await;
                assert!(result.is_ok(), "recv should succeed when read completes");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_signal_recv_propagates_error() {
        let executor = make_executor();
        executor.expect_op(UringOperation::Read, cqe_with_result(-libc::EIO));

        executor
            .block_on(async {
                let signal = Signal::from_parts(0, SignalKind::interrupt(), executor.clone());
                let result = signal.recv().await;
                assert!(result.is_err(), "recv should propagate read errors");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_signal_recv_can_be_called_multiple_times() {
        let executor = make_executor();
        expect_eventfd_read(&executor);
        expect_eventfd_read(&executor);

        executor
            .block_on(async {
                let signal = Signal::from_parts(0, SignalKind::terminate(), executor.clone());
                let r1 = signal.recv().await;
                let r2 = signal.recv().await;
                assert!(r1.is_ok(), "first recv should succeed");
                assert!(r2.is_ok(), "second recv should succeed");
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_eventfd_read_description() {
        let real_file = std::fs::File::open("/dev/null").expect("should open /dev/null");
        let raw_fd = real_file.as_raw_fd();
        let fd = Fd::from_into_raw_fd(real_file);
        let op = EventfdRead::new(fd);
        let desc = format!("{}", Desc(&op));
        let expected = format!("read signal notification from eventfd {raw_fd}");
        assert!(
            desc.contains(&expected),
            "description should include fd, got: {desc}"
        );
    }

    #[test_log::test]
    fn test_eventfd_read_op_code() {
        let real_file = std::fs::File::open("/dev/null").expect("should open /dev/null");
        let fd = Fd::from_into_raw_fd(real_file);
        let op = EventfdRead::new(fd);
        assert_eq!(
            op.op_code(),
            UringOperation::Read,
            "EventfdRead should use the Read opcode"
        );
    }

    #[test_log::test]
    fn test_shutdown_logic() {
        let executor = make_executor();
        expect_eventfd_read(&executor);

        executor
            .block_on(async {
                let sigint = Signal::from_parts(0, SignalKind::interrupt(), executor.clone());
                let result = sigint.recv().await;
                assert!(
                    result.is_ok(),
                    "shutdown should complete when first signal arrives"
                );
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_signal_drop_marks_closed() {
        let executor = make_executor();
        executor
            .block_on(async {
                let real_file = std::fs::File::open("/dev/null").expect("should open /dev/null");
                let raw_fd = real_file.into_raw_fd();
                let signal = Signal::from_parts(raw_fd, SignalKind::hangup(), executor.clone());
                let closed = Arc::clone(&signal.closed);

                assert!(
                    !closed.load(std::sync::atomic::Ordering::Acquire),
                    "closed should be false before drop"
                );

                signal.close_silently();

                assert!(
                    closed.load(std::sync::atomic::Ordering::Acquire),
                    "closed should be true after close_silently"
                );
            })
            .unwrap();
    }
}
