use std::os::unix::fs::MetadataExt;
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    op::{CheckedOpWrapper, Fallocate, FallocateMode, Op},
};

#[test_log::test]
fn test_fallocate() -> Result<()> {
    let waker = Waker::noop();
    let file = tempfile::tempfile()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut fallocate = pin!(CheckedOpWrapper::new(Fallocate::new(
        fd,
        FallocateMode::default(),
        0,
        16
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            fallocate.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    fallocate.as_mut().take_result()?;

    assert_eq!(file.metadata()?.size(), 16);
    Ok(())
}
