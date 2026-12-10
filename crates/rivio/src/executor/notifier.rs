//! Cross-thread executor wakeup notification via eventfd.
//!
//! Used to signal the executor's poll loop when an external event (e.g., a task completion on
//! another thread) requires attention. The executor keeps a [`Notifier`] and issues a read
//! operation against it before every `io_uring` poll cycle. Any thread holding a [`NotifierHandle`]
//! can write to the eventfd, which causes the in-flight read to complete and wakes the executor.

use std::{
    cell::Cell,
    mem::MaybeUninit,
    os::fd::AsRawFd,
    pin::Pin,
    task::{Context, Poll},
};

use futures_util::task::noop_waker_ref;
use pin_project::pin_project;
use rivio_uring::memory::{IntoStableRawSlice, boxed_slice::BoxedRawSlice, cursor::Cursor};
use rivio_uring::op::{UsingBufMut, using_buf_mut};

use crate::{
    Result,
    executor::WeakExecutor,
    fs::{File, file::ReadFuture},
    io::AsyncRead,
};

/// Object that can be used to notify the executor that tasks can be polled again.
///
/// Internally, this object holds an [eventfd] file descriptor.
/// A rivio executor always attempts to read from the file descriptor, meaning it gets
/// woken up whenever another entity writes into the file descriptor.
///
/// [eventfd]: https://www.man7.org/linux/man-pages/man2/eventfd.2.html
#[derive(derive_more::Debug)]
#[pin_project]
pub struct Notifier {
    file: Option<File>,
    #[debug(skip)]
    #[pin]
    read: Option<ReadFuture<'static, UsingBufMut<Cursor<BoxedRawSlice>>>>,
    /// Set to `true` when the eventfd read completes (indicating a foreign wake).
    /// Checked and cleared by the executor after each ring poll.
    triggered: Cell<bool>,
}

impl Notifier {
    /// Creates a new notifier for the given executor.
    #[inline]
    pub fn new(executor: WeakExecutor) -> Self {
        // SAFETY: ffi creates a valid file descriptor
        let file = unsafe {
            let raw_fd = libc::eventfd(0, libc::EFD_CLOEXEC);
            File::from_raw_fd_and_executor(executor, raw_fd)
        };
        Self {
            file: Some(file),
            read: None,
            triggered: Cell::new(false),
        }
    }

    /// Returns a notifier handle for this object.
    #[inline]
    pub fn handle(&self) -> NotifierHandle {
        NotifierHandle {
            fd: self
                .file
                .as_ref()
                .expect("notifier already shut down")
                .as_raw_fd(),
        }
    }

    /// Shuts down the notifier by enqueueing an async close for the underlying fd.
    ///
    /// This must be called instead of simply dropping the notifier to avoid
    /// `FdSlot` dropped without explicit close warnings. The close operation
    /// is submitted to the ring and will be completed by `drain_uring`.
    pub fn shutdown(self: Pin<&mut Self>) {
        let mut this = self.project();
        // Drop the in-flight read future first.
        this.read.set(None);

        // Take ownership of the file and close it. Detach ensures the close
        // completes asynchronously without awaiting.
        #[cfg(not(test))]
        if let Some(file) = this.file.take() {
            let _ = Box::pin(file.close()).detach();
        }
    }

    /// Registers the notifier, causing the executor to be woken up when [`NotifierHandle::wake`] is called.
    ///
    /// This method should always be called by the executor before it polls the underlying ``io_uring`` ring.
    /// Failing to do so might result in deadlocks.
    pub fn register(self: Pin<&mut Self>) -> Result<()> {
        let mut this = self.project();
        let mut cx = Context::from_waker(noop_waker_ref());
        let mut buffer = None;

        if let Some(read) = this.read.as_mut().as_pin_mut() {
            match read.poll(&mut cx) {
                // The previous read operation is complete, so issue a new one and reuse the buffer
                Poll::Ready(b) => {
                    this.triggered.set(true);
                    let mut buf = b?;
                    buf.reset();
                    buffer = Some(buf);
                }
                // The previous read operation is still in progress, so we are properly armed
                Poll::Pending => return Ok(()),
            }
        }

        // Create a new read operation, store it in the pinned slot, then poll once to arm it.
        let file = this.file.as_ref().expect("notifier already shut down");
        let read = file.read(
            0,
            using_buf_mut(buffer.unwrap_or_else(|| {
                Cursor::new(vec![MaybeUninit::uninit(); 8].into_stable_raw_slice())
            })),
        );
        // SAFETY: The file outlives the future because both are stored in this struct.
        // The future's lifetime parameter is purely phantom (the fd is erased to 'static
        // inside the concrete `read` implementation).
        this.read.set(Some(unsafe { std::mem::transmute(read) }));

        // Now poll through the pinned projection — the future is in its final location.
        let poll = this.read.as_mut().as_pin_mut().unwrap().poll(&mut cx);
        assert!(poll.is_pending());

        tracing::trace!(fd = file.as_raw_fd(), "Registered notifier for executor");
        Ok(())
    }

    /// Returns `true` if the notifier was triggered since the last call to this method.
    ///
    /// A trigger indicates that at least one cross-thread wake occurred via
    /// [`NotifierHandle::wake`]. The executor uses this to gate the foreign-wake scan.
    #[inline]
    pub fn was_triggered(&self) -> bool {
        self.triggered.replace(false)
    }
}

/// Handle to a notifier.
///
/// Objects of this type are handed out to tasks so they can wake the executor if necessary.
#[derive(Debug, Clone)]
pub struct NotifierHandle {
    fd: i32,
}

impl Default for NotifierHandle {
    fn default() -> Self {
        Self { fd: -1 }
    }
}

impl NotifierHandle {
    /// Wakes the underlying notifier.
    pub fn wake(&self) {
        let buf = 1u64.to_ne_bytes();
        // SAFETY: ffi, we intentionally ignore any errors because the notifier might already be gone
        let result = unsafe { libc::write(self.fd, buf.as_ptr().cast(), buf.len()) };
        if result > 0 {
            tracing::trace!(fd = self.fd, "Woke notifier for executor");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::NotifierHandle;

    #[test_log::test]
    fn test_notifier_handle_default_has_invalid_fd() {
        let handle = NotifierHandle::default();
        assert_eq!(
            handle.fd, -1,
            "default NotifierHandle should have an invalid fd"
        );
    }

    #[test_log::test]
    fn test_notifier_handle_wake_with_invalid_fd_does_not_panic() {
        let handle = NotifierHandle::default();
        handle.wake();
    }

    #[test_log::test]
    fn test_notifier_handle_wake_with_valid_fd() {
        // SAFETY: standard eventfd syscall with valid flags
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        assert!(fd >= 0, "eventfd creation failed");
        let handle = NotifierHandle { fd };
        handle.wake();
        // SAFETY: fd is a valid file descriptor opened above
        unsafe { libc::close(fd) };
    }
}
