//! Configuration for SQPOLL mode (`IORING_SETUP_SQPOLL`).

use std::time::Duration;

/// Configuration for SQPOLL mode.
///
/// SQPOLL dedicates a kernel thread to poll the submission queue, enabling
/// zero-syscall I/O under sustained load.  The kernel thread picks up SQEs
/// from shared memory without userspace needing to call `io_uring_enter`.
///
/// The `idle` timeout controls how long the kernel thread stays active after
/// it runs out of work.  Once idle for this duration the thread sleeps and
/// must be woken via `io_uring_enter(IORING_ENTER_SQ_WAKEUP)`.
///
/// # Privilege requirements
///
/// - **Without CPU affinity**: unprivileged since Linux 5.11.
/// - **With CPU affinity** ([`Sqpoll::cpu`]): requires `CAP_SYS_NICE`.
///
/// # Examples
///
/// ```no_run
/// use std::time::Duration;
/// use rivio_uring::{Sqpoll, Uring};
///
/// let mut uring = Uring::builder()
///     .sqpoll(&Sqpoll::new(Duration::from_millis(1000)))
///     .build()
///     .expect("failed to create SQPOLL ring");
///
/// assert!(uring.is_sqpoll());
/// ```
#[derive(Debug, Clone)]
pub struct Sqpoll {
    pub(crate) idle: Duration,
    pub(crate) cpu: Option<u32>,
}

impl Sqpoll {
    /// Creates a new SQPOLL configuration with the given idle timeout.
    ///
    /// The kernel poll thread will sleep after this duration of inactivity.
    /// Typical values range from 100ms to 1000ms.
    #[inline]
    pub fn new(idle: Duration) -> Self {
        Self { idle, cpu: None }
    }

    /// Pins the kernel poll thread to a specific CPU core.
    ///
    /// Sets `IORING_SETUP_SQ_AFF` in addition to `IORING_SETUP_SQPOLL`.
    /// Requires `CAP_SYS_NICE` on modern kernels.
    #[inline]
    #[must_use]
    pub fn cpu(mut self, cpu: u32) -> Self {
        self.cpu = Some(cpu);
        self
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test_log::test]
    fn test_new_stores_idle_duration() {
        let config = Sqpoll::new(Duration::from_millis(500));
        assert_eq!(config.idle, Duration::from_millis(500));
        assert_eq!(config.cpu, None);
    }

    #[test_log::test]
    fn test_cpu_stores_cpu_number() {
        let config = Sqpoll::new(Duration::from_millis(100)).cpu(3);
        assert_eq!(config.idle, Duration::from_millis(100));
        assert_eq!(config.cpu, Some(3));
    }
}
