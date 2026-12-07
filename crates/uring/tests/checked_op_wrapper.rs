use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    op::{CheckedOpState, CheckedOpWrapper, Nop, Op},
};

#[test_log::test]
fn test_state() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;

    let mut nop = pin!(CheckedOpWrapper::new(Nop));
    assert_eq!(nop.state(), CheckedOpState::New);

    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            nop.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    assert_eq!(nop.state(), CheckedOpState::Submitted);

    ring.poll_wait()?;
    assert_eq!(nop.state(), CheckedOpState::Completed);

    nop.as_mut().take_result()?;
    assert_eq!(nop.state(), CheckedOpState::ResultTaken);

    Ok(())
}

#[test_log::test]
#[should_panic(expected = "operation is not yet complete")]
fn test_take_result_before_completion() {
    let waker = Waker::noop();
    let mut ring = Uring::new().unwrap();

    let mut nop = pin!(CheckedOpWrapper::new(Nop));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            nop.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )
        .unwrap()
    };
    let _ = nop.as_mut().take_result();
}

#[test_log::test]
#[should_panic(expected = "result was already taken")]
fn test_take_result_twice() {
    let waker = Waker::noop();
    let mut ring = Uring::new().unwrap();

    let mut nop = pin!(CheckedOpWrapper::new(Nop));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            nop.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )
        .unwrap()
    };
    ring.poll_wait().unwrap();

    nop.as_mut().take_result().unwrap();
    let _ = nop.as_mut().take_result();
}
