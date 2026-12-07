//! Global broadcast signal driver.
//!
//! This module implements a process-wide signal delivery mechanism that broadcasts
//! signals to all subscribers across all threads, regardless of which thread the
//! kernel delivers the signal to.
//!
//! # Architecture
//!
//! ```text
//! sigaction handler (process-wide, fires on ANY thread)
//!     │ write(master_eventfds[signum], 1u64)   ← async-signal-safe
//!     ▼
//! broadcaster thread (blocks on epoll over master eventfds)
//!     │ read master eventfd to drain
//!     │ lock subscriber list
//!     │ for each subscriber: write(subscriber_eventfd, 1u64)
//!     ▼
//! each executor thread
//!     ← io_uring read(local_eventfd) completes → Signal::recv() resolves
//! ```
//!
//! The driver is lazily initialized on the first call to [`Signal::new`](super::Signal::new).

use std::{
    collections::HashMap,
    io,
    os::fd::RawFd,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering},
    },
};

/// Fixed-size array of master eventfds, indexed by signal number.
///
/// Written once per signal during registration (before `sigaction` install),
/// read by the signal handler. `-1` means no handler is installed for that signal.
///
/// This must be a plain static (not behind `OnceLock`) so the signal handler can
/// access it without any initialization check.
#[allow(clippy::declare_interior_mutable_const)]
static MASTER_EVENTFDS: [AtomicI32; 65] = {
    const INIT: AtomicI32 = AtomicI32::new(-1);
    [INIT; 65]
};

/// The global driver instance, lazily initialized on first `Signal::new()`.
static DRIVER: OnceLock<SignalDriver> = OnceLock::new();

/// Monotonic subscriber ID counter.
static NEXT_SUBSCRIBER_ID: AtomicU64 = AtomicU64::new(0);

/// The process-wide signal handler installed via `sigaction`.
///
/// Only performs async-signal-safe operations: reads an `AtomicI32` and writes
/// 8 bytes to an eventfd.
extern "C" fn signal_handler(signum: libc::c_int) {
    #[allow(clippy::cast_sign_loss)]
    let index = signum as usize;
    let Some(fd) = MASTER_EVENTFDS.get(index) else {
        return;
    };
    let fd = fd.load(Ordering::Relaxed);
    if fd >= 0 {
        let val = 1u64.to_ne_bytes();
        // SAFETY: write() to an eventfd is async-signal-safe per POSIX.
        unsafe {
            libc::write(fd, val.as_ptr().cast(), 8);
        }
    }
}

/// Global signal driver that manages signal delivery to all subscribers.
struct SignalDriver {
    /// epoll fd monitored by the broadcaster thread.
    epoll_fd: RawFd,
    /// Protected state: subscriber lists per signal.
    inner: Mutex<DriverInner>,
}

// SAFETY: The epoll_fd is only written during init (single-threaded init via OnceLock)
// and read only by the broadcaster thread afterwards. The Mutex<DriverInner> provides
// its own Send+Sync guarantees.
unsafe impl Send for SignalDriver {}
// SAFETY: See above — all access is either init-time or mutex-protected.
unsafe impl Sync for SignalDriver {}

struct DriverInner {
    signals: HashMap<i32, SignalState>,
}

struct SignalState {
    subscribers: Vec<Subscriber>,
}

struct Subscriber {
    id: u64,
    eventfd: RawFd,
    closed: Arc<AtomicBool>,
}

/// Returns the global signal driver, initializing it on first call.
fn driver() -> &'static SignalDriver {
    DRIVER.get_or_init(SignalDriver::init)
}

/// Allocates a unique subscriber ID.
pub(super) fn next_subscriber_id() -> u64 {
    NEXT_SUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed)
}

/// Registers a subscriber for a specific signal kind.
///
/// Creates the master eventfd and installs the sigaction handler for the signal
/// if this is the first subscriber. Returns the subscriber's eventfd.
///
/// # Errors
///
/// Returns an error if eventfd creation, epoll registration, or sigaction
/// installation fails.
pub(super) fn subscribe(
    signum: libc::c_int,
    subscriber_id: u64,
    closed: Arc<AtomicBool>,
) -> io::Result<RawFd> {
    let driver = driver();

    // Create the subscriber's local eventfd.
    // SAFETY: standard eventfd syscall.
    let subscriber_eventfd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if subscriber_eventfd < 0 {
        return Err(io::Error::last_os_error());
    }

    let mut inner = driver
        .inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let state = inner.signals.entry(signum).or_insert_with(|| {
        // First subscriber for this signal — set up master eventfd + sigaction.
        let master_eventfd =
            create_master_eventfd().expect("failed to create master eventfd for signal driver");

        // Store master fd so the signal handler can find it.
        #[allow(clippy::cast_sign_loss)]
        {
            MASTER_EVENTFDS[signum as usize].store(master_eventfd, Ordering::Release);
        }

        // Add master eventfd to the broadcaster's epoll.
        add_to_epoll(driver.epoll_fd, master_eventfd, signum)
            .expect("failed to add master eventfd to epoll");

        // Install sigaction handler.
        install_sigaction(signum).expect("failed to install sigaction handler");

        SignalState {
            subscribers: Vec::new(),
        }
    });

    state.subscribers.push(Subscriber {
        id: subscriber_id,
        eventfd: subscriber_eventfd,
        closed,
    });

    Ok(subscriber_eventfd)
}

/// Unregisters a subscriber. Called on `Signal` drop.
///
/// Uses `try_lock` to avoid blocking if the broadcaster is active. If the lock
/// cannot be acquired, the `closed` flag ensures the broadcaster skips this
/// subscriber and removes it lazily.
pub(super) fn unsubscribe(signum: libc::c_int, subscriber_id: u64) {
    if let Some(driver) = DRIVER.get()
        && let Ok(mut inner) = driver.inner.try_lock()
        && let Some(state) = inner.signals.get_mut(&signum)
    {
        state.subscribers.retain(|s| s.id != subscriber_id);
    }
    // If try_lock fails, the closed flag handles it.
}

impl SignalDriver {
    fn init() -> Self {
        // SAFETY: standard epoll_create1 syscall.
        let epoll_fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        assert!(epoll_fd >= 0, "failed to create epoll fd for signal driver");

        let driver = Self {
            epoll_fd,
            inner: Mutex::new(DriverInner {
                signals: HashMap::new(),
            }),
        };

        // Spawn the broadcaster thread.
        std::thread::Builder::new()
            .name("rivio-signal".into())
            .spawn(move || broadcaster_loop(epoll_fd))
            .expect("failed to spawn signal broadcaster thread");

        driver
    }
}

/// Creates a master eventfd for a signal (used by the signal handler to notify
/// the broadcaster).
fn create_master_eventfd() -> io::Result<RawFd> {
    // SAFETY: standard eventfd syscall. No EFD_NONBLOCK — the broadcaster uses epoll.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

/// Adds a master eventfd to the broadcaster's epoll, using the signal number as data.
fn add_to_epoll(epoll_fd: RawFd, master_eventfd: RawFd, signum: libc::c_int) -> io::Result<()> {
    #[allow(clippy::cast_sign_loss)]
    let mut event = libc::epoll_event {
        events: libc::EPOLLIN as u32,
        u64: signum as u64,
    };
    // SAFETY: epoll_fd and master_eventfd are valid fds, event is properly initialized.
    let ret = unsafe {
        libc::epoll_ctl(
            epoll_fd,
            libc::EPOLL_CTL_ADD,
            master_eventfd,
            &raw mut event,
        )
    };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Installs a `sigaction` handler for the given signal number.
fn install_sigaction(signum: libc::c_int) -> io::Result<()> {
    // SAFETY: sigaction struct is zero-initialized then populated with valid values.
    let mut sa: libc::sigaction = unsafe { std::mem::zeroed() };
    sa.sa_sigaction = signal_handler as *const () as usize;
    // SA_RESTART: restart interrupted syscalls automatically.
    // No SA_RESETHAND: handler remains installed after first delivery.
    sa.sa_flags = libc::SA_RESTART;

    // SAFETY: sa is properly initialized, signum is a valid signal number.
    let ret = unsafe { libc::sigaction(signum, &raw const sa, std::ptr::null_mut()) };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }

    tracing::debug!(signum, "Installed sigaction handler");
    Ok(())
}

/// The broadcaster thread's main loop.
///
/// Blocks on `epoll_wait`, drains master eventfds that become readable, and
/// broadcasts to all subscribers of the corresponding signal.
fn broadcaster_loop(epoll_fd: RawFd) {
    let mut events = [libc::epoll_event { events: 0, u64: 0 }; 16];

    loop {
        // SAFETY: epoll_fd is valid, events buffer is properly sized.
        let nfds = unsafe {
            libc::epoll_wait(
                epoll_fd,
                events.as_mut_ptr(),
                i32::try_from(events.len()).expect("events array too large"),
                -1,
            )
        };

        if nfds < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                // EINTR: signal delivered to this thread — just retry.
                continue;
            }
            // Unexpected error — log and continue.
            tracing::error!(?err, "Signal broadcaster epoll_wait failed");
            continue;
        }

        #[allow(clippy::cast_sign_loss)]
        for event in &events[..nfds as usize] {
            #[allow(clippy::cast_possible_truncation)]
            let signum = event.u64 as i32;
            broadcast_signal(signum);
        }
    }
}

/// Drains the master eventfd for a signal and writes to all active subscribers.
fn broadcast_signal(signum: i32) {
    // Drain the master eventfd.
    #[allow(clippy::cast_sign_loss)]
    let master_fd = MASTER_EVENTFDS[signum as usize].load(Ordering::Acquire);
    if master_fd >= 0 {
        let mut buf = [0u8; 8];
        // SAFETY: master_fd is a valid eventfd, buf is properly sized.
        unsafe { libc::read(master_fd, buf.as_mut_ptr().cast(), 8) };
    }

    // Lock briefly to iterate subscribers.
    let Some(driver) = DRIVER.get() else {
        return;
    };
    let mut inner = driver
        .inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let Some(state) = inner.signals.get_mut(&signum) else {
        return;
    };

    // Write to each active subscriber and remove closed ones.
    let val = 1u64.to_ne_bytes();
    state.subscribers.retain(|subscriber| {
        if subscriber.closed.load(Ordering::Acquire) {
            return false;
        }
        // SAFETY: subscriber.eventfd is a valid eventfd (or closed — handled below).
        let ret = unsafe { libc::write(subscriber.eventfd, val.as_ptr().cast(), 8) };
        if ret < 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EBADF) {
                // Fd already closed — remove subscriber.
                return false;
            }
            // EAGAIN is expected if the eventfd counter would overflow (unlikely).
            // Other errors: log but keep subscriber.
            tracing::warn!(signum, ?err, "Failed to notify signal subscriber");
        }
        true
    });
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;

    #[test_log::test]
    fn test_master_eventfds_initialized_to_minus_one() {
        for (i, fd) in MASTER_EVENTFDS.iter().enumerate() {
            assert_eq!(
                fd.load(Ordering::Relaxed),
                -1,
                "MASTER_EVENTFDS[{i}] should be -1 before any signal registration"
            );
        }
    }

    #[test_log::test]
    fn test_next_subscriber_id_is_monotonic() {
        let id1 = next_subscriber_id();
        let id2 = next_subscriber_id();
        assert!(id2 > id1, "subscriber IDs should be strictly increasing");
    }

    #[test_log::test]
    fn test_create_master_eventfd_succeeds() {
        let fd = create_master_eventfd().expect("should create eventfd");
        assert!(fd >= 0, "eventfd should be non-negative");
        // SAFETY: fd is a valid eventfd we just created.
        unsafe { libc::close(fd) };
    }

    #[test_log::test]
    fn test_signal_handler_with_no_master_fd_is_noop() {
        // Signal 64 (unused) has no master eventfd installed.
        // Calling the handler should not crash.
        signal_handler(64);
    }

    #[test_log::test]
    fn test_signal_handler_writes_to_master_eventfd() {
        // Create an eventfd and temporarily store it as a "master" for signal 63.
        let fd = create_master_eventfd().expect("should create eventfd");
        MASTER_EVENTFDS[63].store(fd, Ordering::Release);

        signal_handler(63);

        // Read back the value — should be 1.
        let mut buf = [0u8; 8];
        // SAFETY: fd is a valid eventfd we created above.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), 8) };
        assert_eq!(n, 8, "should read 8 bytes from eventfd");
        let val = u64::from_ne_bytes(buf);
        assert_eq!(val, 1, "eventfd counter should be 1 after one handler call");

        // Clean up.
        MASTER_EVENTFDS[63].store(-1, Ordering::Release);
        // SAFETY: fd is a valid eventfd.
        unsafe { libc::close(fd) };
    }

    #[test_log::test]
    fn test_broadcast_signal_writes_to_subscriber_eventfds() {
        // Initialize the driver.
        let _ = driver();

        let closed = Arc::new(AtomicBool::new(false));
        let subscriber_fd =
            subscribe(62, next_subscriber_id(), Arc::clone(&closed)).expect("should subscribe");

        // Simulate signal arrival — the broadcaster thread will drain the master
        // eventfd and write to subscribers.
        signal_handler(62);

        // Wait for the subscriber eventfd to become readable. We cannot call
        // broadcast_signal() directly here because the broadcaster thread races
        // to drain the master eventfd first; if it wins, our blocking read on
        // the (non-EFD_NONBLOCK) master would hang indefinitely.
        let mut pfd = libc::pollfd {
            fd: subscriber_fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: pfd is properly initialized, subscriber_fd is a valid eventfd.
        let ret = unsafe { libc::poll(&raw mut pfd, 1, 5000) };
        assert_eq!(ret, 1, "subscriber should become readable within timeout");

        // Read from subscriber eventfd.
        let mut buf = [0u8; 8];
        // SAFETY: subscriber_fd is a valid eventfd.
        let n = unsafe { libc::read(subscriber_fd, buf.as_mut_ptr().cast(), 8) };
        assert_eq!(n, 8, "subscriber should have been notified");
        let val = u64::from_ne_bytes(buf);
        assert!(val >= 1, "subscriber eventfd should have counter >= 1");

        // Clean up.
        closed.store(true, Ordering::Release);
        unsubscribe(62, 0);
        // SAFETY: subscriber_fd is valid.
        unsafe { libc::close(subscriber_fd) };
    }

    #[test_log::test]
    fn test_broadcast_skips_closed_subscriber() {
        let _ = driver();

        let closed = Arc::new(AtomicBool::new(true)); // Already closed
        let id = next_subscriber_id();
        let subscriber_fd = subscribe(61, id, Arc::clone(&closed)).expect("should subscribe");

        // Trigger signal delivery via the broadcaster thread.
        signal_handler(61);

        // Give the broadcaster thread time to process. We cannot call
        // broadcast_signal() directly due to a blocking-read race on the
        // master eventfd (see test_broadcast_signal_writes_to_subscriber_eventfds).
        std::thread::sleep(std::time::Duration::from_millis(50));

        // Subscriber should NOT have been notified (closed flag was set).
        let mut buf = [0u8; 8];
        // SAFETY: subscriber_fd is a valid non-blocking eventfd.
        let n = unsafe { libc::read(subscriber_fd, buf.as_mut_ptr().cast(), 8) };
        assert_eq!(n, -1, "closed subscriber should not be notified");

        // SAFETY: subscriber_fd is valid.
        unsafe { libc::close(subscriber_fd) };
    }

    #[test_log::test]
    fn test_unsubscribe_removes_entry() {
        let _ = driver();

        let closed = Arc::new(AtomicBool::new(false));
        let id = next_subscriber_id();
        let subscriber_fd = subscribe(60, id, Arc::clone(&closed)).expect("should subscribe");

        unsubscribe(60, id);

        // Verify removal.
        let inner = DRIVER.get().unwrap().inner.lock().unwrap();
        if let Some(state) = inner.signals.get(&60) {
            assert!(
                !state.subscribers.iter().any(|s| s.id == id),
                "subscriber should be removed after unsubscribe"
            );
        }

        // SAFETY: subscriber_fd is valid.
        unsafe { libc::close(subscriber_fd) };
    }
}
