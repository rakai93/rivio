use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    op::{CheckedOpWrapper, Close, Op},
};

#[test_log::test]
fn test_close() -> Result<()> {
    let waker = Waker::noop();
    let file = tempfile::tempfile()?;
    let fd = Fd::from_into_raw_fd(file);

    let mut ring = Uring::new()?;
    let mut open = pin!(CheckedOpWrapper::new(Close::new(fd)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            open.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    open.as_mut().take_result()?;
    Ok(())
}
