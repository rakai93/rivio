use std::time::Duration;

use rivio::blocking::{BlockingCompleter, blocking_handle};
use rivio::executor::Executor;
use rivio::spawn_blocking;

type Result<T> = std::result::Result<T, error_stack::Report<rivio::Error>>;

#[test_log::test]
fn test_spawn_blocking_computation() -> Result<()> {
    let executor = Executor::new()?;

    let result =
        executor.block_on(async { spawn_blocking(|| (0..1_000_000u64).sum::<u64>()).await })?;

    assert_eq!(result, Ok(499_999_500_000), "should compute correct sum");
    Ok(())
}

#[test_log::test]
fn test_spawn_blocking_with_sleep() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor.block_on(async {
        spawn_blocking(|| {
            std::thread::sleep(Duration::from_millis(10));
            "completed"
        })
        .await
    })?;

    assert_eq!(result, Ok("completed"));
    Ok(())
}

#[test_log::test]
fn test_blocking_handle_manual_thread() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor.block_on(async {
        let (handle, completer) = blocking_handle::<Vec<u8>>();

        std::thread::spawn(move || {
            let data = vec![1, 2, 3, 4, 5];
            completer.complete(data);
        });

        handle.await
    })?;

    assert_eq!(result, Ok(vec![1, 2, 3, 4, 5]));
    Ok(())
}

#[test_log::test]
fn test_multiple_concurrent_spawn_blocking() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor.block_on(async {
        let a = spawn_blocking(|| 10);
        let b = spawn_blocking(|| 20);
        let c = spawn_blocking(|| 30);

        a.await.unwrap() + b.await.unwrap() + c.await.unwrap()
    })?;

    assert_eq!(result, 60, "all three blocking tasks should complete");
    Ok(())
}

#[test_log::test]
fn test_spawn_blocking_captures_move_data() -> Result<()> {
    let executor = Executor::new()?;

    let large_data: Vec<u64> = (0..10_000).collect();
    let result = executor
        .block_on(async move { spawn_blocking(move || large_data.iter().sum::<u64>()).await })?;

    assert_eq!(result, Ok(49_995_000));
    Ok(())
}

#[test_log::test]
fn test_blocking_handle_completer_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<BlockingCompleter<i32>>();
    assert_send::<BlockingCompleter<String>>();
}

#[test_log::test]
fn test_blocking_handle_delayed_completion() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor.block_on(async {
        let (handle, completer) = blocking_handle::<u64>();

        std::thread::spawn(move || {
            // Simulate slow work — executor should block in poll_wait
            std::thread::sleep(Duration::from_millis(50));
            completer.complete(999);
        });

        handle.await
    })?;

    assert_eq!(
        result,
        Ok(999),
        "executor should wake from poll_wait when completer fires"
    );
    Ok(())
}
