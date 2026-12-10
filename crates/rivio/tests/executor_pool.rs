use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rivio::executor::ExecutorPool;

#[test_log::test]
fn test_pool_runs_all_threads() {
    let counter = Arc::new(AtomicUsize::new(0));

    ExecutorPool::builder()
        .num_threads(4)
        .thread_name("integration-test")
        .run(|_| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        })
        .unwrap();

    assert_eq!(counter.load(Ordering::Relaxed), 4);
}

#[test_log::test]
fn test_pool_thread_names() {
    let names = Arc::new(Mutex::new(Vec::new()));

    ExecutorPool::builder()
        .num_threads(3)
        .thread_name("test-worker")
        .run(|_| {
            let names = names.clone();
            async move {
                let name = std::thread::current().name().unwrap_or("").to_owned();
                names.lock().unwrap().push(name);
            }
        })
        .unwrap();

    let mut collected = names.lock().unwrap().clone();
    collected.sort_unstable();
    // Index 0 runs on the calling thread (named by the test runner),
    // indices 1 and 2 run on spawned threads.
    assert!(
        collected.iter().any(|n| n == "test-worker-1"),
        "spawned thread 1 must be named test-worker-1"
    );
    assert!(
        collected.iter().any(|n| n == "test-worker-2"),
        "spawned thread 2 must be named test-worker-2"
    );
}

#[test_log::test]
fn test_pool_closure_receives_indices() {
    let indices = Arc::new(Mutex::new(Vec::new()));

    ExecutorPool::builder()
        .num_threads(4)
        .run(|index| {
            let indices = indices.clone();
            async move {
                indices.lock().unwrap().push(index);
            }
        })
        .unwrap();

    let mut collected = indices.lock().unwrap().clone();
    collected.sort_unstable();
    assert_eq!(collected, vec![0, 1, 2, 3]);
}

#[test_log::test]
fn test_pool_run_propagates_panic() {
    let result = ExecutorPool::builder()
        .num_threads(2)
        .run(|index| async move {
            assert!(index != 1, "intentional test panic");
        });

    assert!(result.is_err(), "pool must propagate thread panic as error");
}

#[test_log::test]
fn test_pool_run_collects_multiple_errors() {
    let result = ExecutorPool::builder()
        .num_threads(4)
        .run(|index| async move {
            assert!(index < 2, "thread {index} panicked");
        });

    assert!(
        result.is_err(),
        "pool must collect errors from panicked threads"
    );
    // Threads 2 and 3 both panic — both errors should be collected
    let report = result.unwrap_err();
    let contexts: Vec<_> = report.current_contexts().collect();
    assert_eq!(contexts.len(), 2, "both panicked threads must be reported");
}

#[test_log::test]
fn test_pool_single_thread() {
    let counter = Arc::new(AtomicUsize::new(0));

    ExecutorPool::builder()
        .num_threads(1)
        .run(|_| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        })
        .unwrap();

    assert_eq!(counter.load(Ordering::Relaxed), 1);
}

#[test_log::test]
fn test_pool_with_io_memory() {
    let counter = Arc::new(AtomicUsize::new(0));

    ExecutorPool::builder()
        .num_threads(2)
        .before(|builder| {
            builder.io_memory(4096);
        })
        .run(|_| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        })
        .unwrap();

    assert_eq!(counter.load(Ordering::Relaxed), 2);
}

#[test_log::test]
fn test_pool_pin_to_cores() {
    let counter = Arc::new(AtomicUsize::new(0));

    ExecutorPool::builder()
        .num_threads(2)
        .pin_to_cores(true)
        .run(|_| {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        })
        .unwrap();

    assert_eq!(counter.load(Ordering::Relaxed), 2);
}
