use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpWrapper, Nop, Op},
};

#[test_log::test]
fn test_nop() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let mut nop = pin!(CheckedOpWrapper::new(Nop));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            nop.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    nop.as_mut().take_result()?;
    Ok(())
}
