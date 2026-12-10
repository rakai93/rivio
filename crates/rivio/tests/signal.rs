use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use rivio::executor::ExecutorPool;
use rivio::select_biased;
use rivio::signal::{Signal, SignalKind};
use rivio::time::Timer;

/// Single-thread signal delivery: raise SIGUSR1 and verify recv() completes.
#[test_log::test]
fn test_single_thread_signal_delivery() {
    ExecutorPool::builder()
        .num_threads(1)
        .thread_name("signal-single")
        .run(|_| async {
            let sig = Signal::new(SignalKind::user_defined1()).expect("should create signal");

            // Raise the signal from the same thread.
            // SAFETY: SIGUSR1 is a valid signal number.
            unsafe { libc::raise(libc::SIGUSR1) };

            // Give the broadcaster thread time to process.
            Timer::new(Duration::from_millis(50)).await.unwrap();

            let result = sig.recv().await;
            assert!(result.is_ok(), "recv should complete after raise");
        })
        .unwrap();
}

/// Multi-thread broadcast: all pool threads subscribe to the same signal,
/// one raise should wake ALL of them.
#[test_log::test]
fn test_multi_thread_broadcast() {
    let counter = Arc::new(AtomicUsize::new(0));

    ExecutorPool::builder()
        .num_threads(4)
        .thread_name("signal-multi")
        .run(|thread_index| {
            let counter = counter.clone();
            async move {
                let sig = Signal::new(SignalKind::user_defined2()).expect("should create signal");

                // Thread 0 sends the signal after a brief delay to let others subscribe.
                if thread_index == 0 {
                    Timer::new(Duration::from_millis(50)).await.unwrap();
                    // SAFETY: SIGUSR2 is a valid signal number, getpid is always safe.
                    unsafe { libc::kill(libc::getpid(), libc::SIGUSR2) };
                }

                // All threads wait for the signal with a timeout.
                let mut recv_fut = std::pin::pin!(sig.recv().fuse());
                let mut timeout_fut = std::pin::pin!(Timer::new(Duration::from_secs(2)).fuse());

                let timed_out = select_biased! {
                    result = recv_fut => {
                        assert!(
                            result.is_ok(),
                            "thread {thread_index} recv should succeed"
                        );
                        false
                    },
                    _ = timeout_fut => true,
                };

                assert!(
                    !timed_out,
                    "thread {thread_index} should receive signal within timeout"
                );
                counter.fetch_add(1, Ordering::Relaxed);
            }
        })
        .unwrap();

    assert_eq!(
        counter.load(Ordering::Relaxed),
        4,
        "all 4 threads should have received the signal"
    );
}

/// Background thread scenario: an uncontrolled thread (that doesn't mask
/// signals) exists. The signal should still be delivered to subscribers.
#[test_log::test]
fn test_signal_with_uncontrolled_background_thread() {
    let received = Arc::new(AtomicUsize::new(0));

    // Spawn an uncontrolled background thread that does NOT participate in
    // signal masking. This simulates a telemetry transport thread.
    let _background = std::thread::Builder::new()
        .name("uncontrolled-bg".into())
        .spawn(|| {
            std::thread::sleep(Duration::from_secs(5));
        })
        .unwrap();

    ExecutorPool::builder()
        .num_threads(2)
        .thread_name("signal-bg")
        .run(|thread_index| {
            let received = received.clone();
            async move {
                let sig = Signal::new(SignalKind::user_defined1()).expect("should create signal");

                if thread_index == 0 {
                    Timer::new(Duration::from_millis(50)).await.unwrap();
                    // Send signal to the entire process — any thread may catch it.
                    // SAFETY: valid signal number, getpid is safe.
                    unsafe { libc::kill(libc::getpid(), libc::SIGUSR1) };
                }

                let mut recv_fut = std::pin::pin!(sig.recv().fuse());
                let mut timeout_fut = std::pin::pin!(Timer::new(Duration::from_secs(2)).fuse());

                let timed_out = select_biased! {
                    result = recv_fut => {
                        assert!(result.is_ok());
                        false
                    },
                    _ = timeout_fut => true,
                };

                assert!(
                    !timed_out,
                    "thread {thread_index} should receive signal despite background thread"
                );
                received.fetch_add(1, Ordering::Relaxed);
            }
        })
        .unwrap();

    assert_eq!(
        received.load(Ordering::Relaxed),
        2,
        "both executor threads should have received the signal"
    );
}

/// Repeated signal delivery: subscribe once, raise twice, recv twice.
#[test_log::test]
fn test_repeated_signal_delivery() {
    ExecutorPool::builder()
        .num_threads(1)
        .thread_name("signal-repeat")
        .run(|_| async {
            let sig = Signal::new(SignalKind::user_defined2()).expect("should create signal");

            // First signal.
            // SAFETY: SIGUSR2 is valid.
            unsafe { libc::raise(libc::SIGUSR2) };
            Timer::new(Duration::from_millis(50)).await.unwrap();
            let r1 = sig.recv().await;
            assert!(r1.is_ok(), "first recv should succeed");

            // Second signal.
            // SAFETY: SIGUSR2 is valid.
            unsafe { libc::raise(libc::SIGUSR2) };
            Timer::new(Duration::from_millis(50)).await.unwrap();
            let r2 = sig.recv().await;
            assert!(r2.is_ok(), "second recv should succeed");
        })
        .unwrap();
}

/// Drop safety: create Signal, drop it, raise signal — no crash.
#[test_log::test]
fn test_signal_drop_then_raise_no_crash() {
    ExecutorPool::builder()
        .num_threads(1)
        .thread_name("signal-drop")
        .run(|_| async {
            // Create and immediately drop the signal listener.
            {
                let _sig = Signal::new(SignalKind::user_defined1()).expect("should create signal");
            }

            // Raise the signal after the subscriber is gone.
            // SAFETY: SIGUSR1 is valid.
            unsafe { libc::raise(libc::SIGUSR1) };

            // Give broadcaster time to attempt delivery to a dead subscriber.
            Timer::new(Duration::from_millis(100)).await.unwrap();
            // If we reach here without crashing, the test passes.
        })
        .unwrap();
}
