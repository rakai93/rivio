use std::pin::pin;
use std::task::Waker;
use std::time::{Duration, Instant};

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Op, Timeout, TimeoutFlags},
};

#[test_log::test]
fn test_timeout() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let duration = Duration::from_millis(10);
    let mut timeout = pin!(CheckedOpWrapper::new(Timeout::new(
        duration,
        0,
        TimeoutFlags::default()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            timeout.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };

    let started = Instant::now();
    ring.poll_wait()?;
    timeout.as_mut().take_result()?;
    assert!(started.elapsed() >= duration);

    Ok(())
}
