use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    op::{CheckedOpWrapper, Fsync, FsyncFlags, Op},
};

#[test_log::test]
fn test_fsync() -> Result<()> {
    let waker = Waker::noop();
    let file = tempfile::tempfile()?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut fsync = pin!(CheckedOpWrapper::new(Fsync::new(
        fd,
        FsyncFlags::default(),
        ..
    )));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            fsync.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    fsync.as_mut().take_result()?;
    Ok(())
}
