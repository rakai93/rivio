use std::time::{Duration, Instant};

use rayon::iter::{IntoParallelIterator, ParallelIterator};
use rivio::executor::Executor;
use rivio_rayon::{par_iter, spawn_rayon, spawn_rayon_on};

type Result<T> = std::result::Result<T, error_stack::Report<rivio::Error>>;

#[test_log::test]
fn test_spawn_rayon_computation() -> Result<()> {
    let executor = Executor::new()?;

    let result =
        executor.block_on(async { spawn_rayon(|| (0..1_000_000u64).sum::<u64>()).await })?;

    assert_eq!(result, Ok(499_999_500_000), "should compute correct sum");
    Ok(())
}

#[test_log::test]
fn test_spawn_rayon_on_custom_pool() -> Result<()> {
    let executor = Executor::new()?;
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(2)
        .build()
        .expect("failed to build rayon threadpool");

    let result = executor.block_on(async {
        spawn_rayon_on(&pool, || {
            let data: Vec<u64> = (0..1000).collect();
            data.iter().sum::<u64>()
        })
        .await
    })?;

    assert_eq!(
        result,
        Ok(499_500),
        "should compute correct sum on custom pool"
    );
    Ok(())
}

#[test_log::test]
fn test_par_iter_collects_results() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor
        .block_on(async { par_iter((0..100u64).into_par_iter().map(|x| x * x)).await })?
        .unwrap();

    assert_eq!(result.len(), 100, "should collect all elements");
    assert_eq!(result[0], 0, "first element should be 0^2");
    assert_eq!(result[10], 100, "element at index 10 should be 10^2");
    assert_eq!(result[99], 9801, "last element should be 99^2");
    Ok(())
}

#[test_log::test]
fn test_multiple_concurrent_rayon_tasks() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor.block_on(async {
        let a = spawn_rayon(|| 10u64);
        let b = spawn_rayon(|| 20u64);
        let c = spawn_rayon(|| 30u64);

        a.await.unwrap() + b.await.unwrap() + c.await.unwrap()
    })?;

    assert_eq!(result, 60, "all three blocking tasks should complete");
    Ok(())
}

#[test_log::test]
fn test_spawn_rayon_does_not_block_executor() -> Result<()> {
    let executor = Executor::new()?;

    let result = executor.block_on(async {
        // Spawn slow rayon work
        let rayon_handle = spawn_rayon(|| {
            std::thread::sleep(Duration::from_millis(100));
            "rayon done"
        });

        // Meanwhile, do fast work on the executor
        let start = Instant::now();
        let fast_result = rivio::spawn(async { 42u64 }).await;
        let fast_elapsed = start.elapsed();

        // Fast work should complete nearly instantly, not blocked by rayon
        assert!(
            fast_elapsed < Duration::from_millis(50),
            "executor task took {:?}, should not be blocked by rayon work",
            fast_elapsed
        );
        assert_eq!(fast_result, 42, "spawned task should produce correct value");

        rayon_handle.await.unwrap()
    })?;

    assert_eq!(result, "rayon done", "rayon work should complete");
    Ok(())
}
