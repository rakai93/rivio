#![cfg(kernel_6_9)]

use std::io::{Read, Seek, SeekFrom, Write};
use std::pin::pin;
use std::task::Waker;

use rivio_uring::{
    Result, Uring,
    fd::Fd,
    op::{CheckedOpWrapper, Ftruncate, Op},
};

#[test_log::test]
fn test_ftruncate() -> Result<()> {
    let waker = Waker::noop();
    let mut file = tempfile::tempfile()?;
    file.write_all(b"foobar")?;
    let fd = Fd::from_into_raw_fd(file.try_clone().unwrap());

    let mut ring = Uring::new()?;
    let mut ftruncate = pin!(CheckedOpWrapper::new(Ftruncate::new(fd, 3)));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            ftruncate.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    ftruncate.as_mut().take_result()?;

    file.seek(SeekFrom::Start(0))?;
    let mut bytes = vec![];
    file.read_to_end(&mut bytes)?;
    assert_eq!(bytes, b"foo");
    Ok(())
}
