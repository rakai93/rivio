use std::mem::MaybeUninit;
use std::pin::pin;
use std::task::Waker;

use rivio_liburing_sys::io_uring_params;

use rivio_uring::{
    Result,
    memory::IntoStableRawSlice,
    op::{CheckedOpWrapper, Nop, Op},
    probe::UringOperation,
};

use rivio_uring::{Uring, UringBuilder};

#[test_log::test]
fn test_builder() -> Result<()> {
    // SAFETY: Zeroed `io_uring_params` is safe
    let mut params: io_uring_params = unsafe { std::mem::zeroed() };
    params.flags = 0;
    let _ = UringBuilder::<Uring>::default()
        .entries(1)
        .params(params)
        .edit_params(|params| params.features = 0)
        .build()?;
    Ok(())
}

#[test_log::test]
fn test_builder_too_many_entries() {
    let err = UringBuilder::<Uring>::default()
        .entries(u32::MAX)
        .build()
        .expect_err("expected an error");
    assert_eq!(
        err.current_context().kind(),
        std::io::ErrorKind::InvalidInput
    );
}

#[test_log::test]
fn test_debug() -> Result<()> {
    let ring = Uring::new()?;
    let debug = format!("{ring:?}");
    assert!(debug.contains("Uring"));
    assert!(debug.contains("io_uring_params"));
    assert!(debug.contains(&format!("{:?}", ring.params())));
    assert!(debug.contains("ring"));
    Ok(())
}

#[test_log::test]
fn test_probe() -> Result<()> {
    let mut ring = Uring::new()?;
    let mut probe = ring.probe()?;
    assert!(probe.opcode_supported(UringOperation::Readv));
    Ok(())
}

#[test_log::test]
fn test_register_buffer_via_builder() -> Result<()> {
    let mut builder = UringBuilder::<Uring>::default();
    builder.entries(1);
    builder.register_buffer(vec![MaybeUninit::uninit(); 128].into_stable_raw_slice());
    let mut _ring = builder.build()?;

    Ok(())
}

#[test_log::test]
fn test_register_buffer() -> Result<()> {
    let mut ring = UringBuilder::<Uring>::default().entries(1).build()?;

    let buffer1 = vec![MaybeUninit::uninit(); 128].into_stable_raw_slice();
    let _ = ring.register_buffer(buffer1)?;

    let buffer2 = vec![MaybeUninit::uninit(); 128].into_stable_raw_slice();
    let _ = ring.register_buffer(buffer2)?;
    Ok(())
}

#[test_log::test]
fn test_poll_wait_would_block() -> Result<()> {
    let mut ring = Uring::new()?;
    let err = ring.poll_wait().expect_err("expected an error");
    assert_eq!(err.current_context().kind(), std::io::ErrorKind::WouldBlock);
    Ok(())
}

#[test_log::test]
fn test_enqueue_and_poll() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = Uring::new()?;
    let mut op = pin!(CheckedOpWrapper::new(Nop));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )?
    };
    ring.poll_wait()?;
    op.as_mut().take_result()?;
    Ok(())
}

#[test_log::test]
fn test_enqueue_queue_full() -> Result<()> {
    let waker = Waker::noop();
    let mut ring = UringBuilder::<Uring>::default().entries(1).build()?;
    let mut op1 = pin!(CheckedOpWrapper::new(Nop));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    unsafe {
        ring.enqueue(
            op1.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )
        .unwrap()
    };
    let mut op2 = pin!(CheckedOpWrapper::new(Nop));
    // SAFETY: op is pinned on the stack and lives until poll completes.
    let err = unsafe {
        ring.enqueue(
            op2.as_mut().get_unchecked_mut() as *mut _ as *mut dyn Op,
            waker,
        )
    }
    .expect_err("expected an error");
    assert_eq!(
        err.current_context().kind(),
        std::io::ErrorKind::ResourceBusy
    );
    Ok(())
}
