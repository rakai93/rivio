use std::{cell::Cell, future::ready, io::Write, rc::Rc, time::Duration};

use error_stack::ResultExt;
use rivio::uring::op::using_group;

use rivio::{Error, Result, executor::Executor, fs::File, io::AsyncRead, op_future::NopFuture};

#[test_log::test]
fn test_builder() -> Result<()> {
    let _ = Executor::builder()
        .io_memory(4096)
        .with_uring_builder(|builder| {
            builder.entries(16);
        })
        .build()?;
    Ok(())
}

#[test_log::test]
fn test_ready() -> Result<()> {
    let executor = Executor::new()?;
    let result = executor.block_on(ready(42))?;
    assert_eq!(result, 42);
    Ok(())
}

#[test_log::test]
fn test_pending_once() -> Result<()> {
    let executor = Executor::new()?;
    let result = executor.block_on(async {
        rivio::yield_now().await;
        42
    })?;
    assert_eq!(result, 42);
    Ok(())
}

#[test_log::test]
fn test_uring_op() -> Result<()> {
    let executor = Executor::new()?;
    executor
        .clone()
        .block_on(async { NopFuture::new(executor, ()).await })??;
    Ok(())
}

#[test_log::test]
fn test_spawn() -> Result<()> {
    let executor = Executor::new()?;
    let result = executor.clone().block_on(async {
        let future = ready(42);
        let handle = executor.spawn(future);
        handle.await
    })?;
    assert_eq!(result, 42);
    Ok(())
}

#[test_log::test]
fn test_spawn_outlives_main() -> Result<()> {
    let executor = Executor::new()?;
    let task_finished = Rc::new(Cell::new(false));
    let task_finished_clone = task_finished.clone();

    let result = executor.block_on(async {
        executor
            .spawn(async move {
                rivio::yield_now().await;
                task_finished_clone.set(true);
            })
            .detach();
        42
    })?;
    assert_eq!(result, 42);
    assert!(task_finished.get());

    Ok(())
}

#[test_log::test]
#[should_panic(expected = "expected panic")]
fn test_panic() {
    let executor = Executor::new().expect("failed to create executor");
    let _ = executor.block_on(async { panic!("expected panic") });
}

#[test_log::test]
fn test_already_installed() -> Result<()> {
    let executor = Executor::new()?;
    let result = executor
        .clone()
        .block_on(async { executor.block_on(ready(42)) })?
        .expect_err("expected an error");
    assert_eq!(result.current_context(), &Error::Enter);
    Ok(())
}

#[test_log::test]
fn test_send_waker() -> Result<()> {
    let (sender, receiver) = async_channel::bounded::<u8>(1);
    let executor = Executor::new()?;
    let handle = executor.block_on(async {
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1));
            sender.send_blocking(1).expect("failed to send item");
        });

        let result = receiver.recv().await.map_err(Error::other)?;
        assert_eq!(result, 1);

        Result::Ok(handle)
    })??;

    handle.join().map_err(std::panic::resume_unwind).unwrap();
    Ok(())
}

#[test_log::test]
fn test_provided_buffer_groups() -> Result<()> {
    let mut file = tempfile::NamedTempFile::new().change_context(Error::IO)?;
    file.write_all(b"foo").change_context(Error::IO)?;
    let path = file.path();

    let executor = Executor::new()?;
    executor.block_on(async {
        let group = executor.provided_buffer_groups_mut().alloc_group(32, 16);
        let file = File::open(path).await?;

        // 2 buffers are allocated, executing it 3 times must reuse one buffer
        for _ in 0..3 {
            let buffer = file.read(0, using_group(&group)).await?;
            assert_eq!(buffer.as_ref(), b"foo");
        }

        Ok(())
    })?
}
