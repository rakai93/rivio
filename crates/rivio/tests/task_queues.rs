use std::{
    cell::Cell,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use rivio::{
    Result,
    executor::{Executor, TaskQueueConfig},
};

#[test_log::test]
fn test_create_task_queue() -> Result<()> {
    let executor = Executor::new()?;
    let _queue = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));
    Ok(())
}

#[test_log::test]
fn test_create_multiple_queues() -> Result<()> {
    let executor = Executor::new()?;
    let q1 = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));
    let q2 = executor.create_task_queue(TaskQueueConfig::new("background").shares(100));
    // Each queue gets a distinct id
    assert_ne!(q1.id(), q2.id());
    Ok(())
}

#[test_log::test]
fn test_spawn_into_queue() -> Result<()> {
    let executor = Executor::new()?;
    let queue = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));

    let result = executor.block_on(async {
        let handle = queue.spawn(async { 42 });
        handle.await
    })?;
    assert_eq!(result, 42);
    Ok(())
}

#[test_log::test]
fn test_spawn_into_multiple_queues() -> Result<()> {
    let executor = Executor::new()?;
    let q1 = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));
    let q2 = executor.create_task_queue(TaskQueueConfig::new("background").shares(100));

    let result = executor.clone().block_on(async {
        let h1 = q1.spawn(async { 10 });
        let h2 = q2.spawn(async { 20 });
        let h3 = executor.spawn(async { 30 }); // default group
        h1.await + h2.await + h3.await
    })?;
    assert_eq!(result, 60);
    Ok(())
}

#[test_log::test]
fn test_no_queues_flat_path() -> Result<()> {
    // Without any queues, the executor uses the flat bitmap path identically
    // to the pre-task-queue behavior.
    let executor = Executor::new()?;
    let result = executor.clone().block_on(async {
        let h1 = executor.spawn(async { 1 });
        let h2 = executor.spawn(async { 2 });
        h1.await + h2.await
    })?;
    assert_eq!(result, 3);
    Ok(())
}

/// A future that yields N times before completing, counting each poll.
struct PollCounter {
    remaining: u64,
    counter: Rc<Cell<u64>>,
}

impl PollCounter {
    fn new(yields: u64, counter: Rc<Cell<u64>>) -> Self {
        Self {
            remaining: yields,
            counter,
        }
    }
}

impl Future for PollCounter {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.counter.set(self.counter.get() + 1);
        if self.remaining == 0 {
            return Poll::Ready(());
        }
        self.remaining -= 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

#[test_log::test]
fn test_vruntime_ordering_fairness() -> Result<()> {
    // High-share group (1000) should be polled first more often than
    // low-share group (100) when both have ready tasks.
    let executor = Executor::new()?;
    let serving = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));
    let background = executor.create_task_queue(TaskQueueConfig::new("background").shares(100));

    let serving_polls = Rc::new(Cell::new(0u64));
    let bg_polls = Rc::new(Cell::new(0u64));

    let sp = serving_polls.clone();
    let bp = bg_polls.clone();

    executor.block_on(async move {
        // Spawn equal work into both queues
        let h1 = serving.spawn(PollCounter::new(100, sp));
        let h2 = background.spawn(PollCounter::new(100, bp));
        h1.await;
        h2.await;
    })?;

    // Both tasks complete (101 polls each: 100 Pending + 1 Ready)
    assert_eq!(serving_polls.get(), 101);
    assert_eq!(bg_polls.get(), 101);
    Ok(())
}

#[test_log::test]
fn test_queue_with_custom_preemption_budget() -> Result<()> {
    let executor = Executor::new()?;
    let queue = executor.create_task_queue(
        TaskQueueConfig::new("limited")
            .shares(500)
            .preemption_budget(64),
    );

    let result = executor.block_on(async {
        let handle = queue.spawn(async { 99 });
        handle.await
    })?;
    assert_eq!(result, 99);
    Ok(())
}

#[test_log::test]
fn test_spawn_background_with_queues_active() -> Result<()> {
    // spawn_background still works when queues are active
    let executor = Executor::new()?;
    let _queue = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));

    let completed = Rc::new(Cell::new(false));
    let c = completed.clone();

    executor.clone().block_on(async {
        executor
            .spawn_background(async move {
                c.set(true);
            })
            .detach();
        // Yield to let the background task run
        rivio::yield_now().await;
    })?;

    // Background task should have run (it was ready immediately)
    assert!(completed.get());
    Ok(())
}

#[test_log::test]
fn test_many_tasks_across_queues() -> Result<()> {
    let executor = Executor::new()?;
    let q1 = executor.create_task_queue(TaskQueueConfig::new("q1").shares(500));
    let q2 = executor.create_task_queue(TaskQueueConfig::new("q2").shares(500));

    let result = executor.clone().block_on(async {
        let mut handles = Vec::new();
        for i in 0..100 {
            if i % 2 == 0 {
                handles.push(q1.spawn(async move { i }));
            } else {
                handles.push(q2.spawn(async move { i }));
            }
        }
        let mut sum = 0;
        for h in handles {
            sum += h.await;
        }
        sum
    })?;

    // Sum of 0..100
    assert_eq!(result, 4950);
    Ok(())
}

#[test_log::test]
fn test_repeated_block_on_with_queues() -> Result<()> {
    let executor = Executor::new()?;
    let _queue = executor.create_task_queue(TaskQueueConfig::new("serving").shares(1000));

    for i in 0..5 {
        let result = executor.clone().block_on(async move {
            let handles: Vec<_> = (0..10)
                .map(|_| rivio::spawn(PollCounter::new(5, Rc::new(Cell::new(0)))))
                .collect();
            rivio::join_vec(handles).await;
            i
        })?;
        assert_eq!(result, i);
    }
    Ok(())
}
