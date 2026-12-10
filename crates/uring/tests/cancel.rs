use std::pin::pin;
use std::task::Waker;
use std::time::Duration;

use rivio_uring::{
    Result, Uring,
    op::{Cancel, CancelFlags, CheckedOpState, CheckedOpWrapper, Op, Timeout, TimeoutFlags},
};

#[test_log::test]
fn test_cancel() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let mut timeout = pin!(CheckedOpWrapper::new(Timeout::new(
        Duration::from_secs(1),
        0,
        TimeoutFlags::default(),
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    let timeout_index = unsafe {
        ring.enqueue(
            timeout.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll()?;
    assert_eq!(timeout.state(), CheckedOpState::Submitted);

    let mut cancel = pin!(CheckedOpWrapper::new(Cancel::new(
        timeout_index,
        CancelFlags::default()
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            cancel.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    let err = timeout
        .as_mut()
        .take_result()
        .expect_err("expected an error");
    assert_eq!(
        err.error().current_context().raw_os_error(),
        Some(libc::ECANCELED)
    );
    cancel.as_mut().take_result()?;
    Ok(())
}
