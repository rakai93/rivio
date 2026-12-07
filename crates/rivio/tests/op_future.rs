use std::pin::pin;

use error_stack::ResultExt;
use rivio::try_join;
use rivio::uring::{op::AcceptFlags, probe::UringOperation};

use rivio::{Error, Result, net::TcpListener, op_future::NopFuture, prelude::Executor};

#[rivio::test(test = test_log::test)]
async fn test_nop_future_completes() -> Result<()> {
    let result = NopFuture::new(Executor::current().unwrap(), 42).await?;
    assert_eq!(result, 42, "NopFuture should resolve to the provided value");
    Ok(())
}

#[rivio::test(entries = 1, test = test_log::test)]
async fn test_no_sqe() -> Result<()> {
    let (result1, result2) = try_join! {
        NopFuture::new(Executor::current().unwrap(), 1),
        NopFuture::new(Executor::current().unwrap(), 2),
    }?;
    assert_eq!(result1, 1, "first NopFuture should resolve to 1");
    assert_eq!(result2, 2, "second NopFuture should resolve to 2");

    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_unsupported() -> Result<()> {
    let executor = Executor::current().unwrap();
    executor
        .probe_mut()
        .unwrap()
        .unsupport_opcode(UringOperation::Nop);
    let nop = NopFuture::new(executor.clone(), 1);
    let error = nop.await.expect_err("expected an error");
    assert_eq!(
        error.current_context(),
        &Error::OperationNotSupported(UringOperation::Nop),
        "error context should be OperationNotSupported for the Nop opcode"
    );
    Ok(())
}

#[rivio::test(test = test_log::test)]
async fn test_cancel_on_drop() -> Result<()> {
    let file = tempfile::tempdir().change_context(Error::IO)?;
    let path = file.path().join("socket");

    let listener = TcpListener::bind(path).await?;
    let mut accept_future = pin!(listener.accept(AcceptFlags::default()));
    let poll_result =
        std::future::poll_fn(|cx| std::task::Poll::Ready(accept_future.as_mut().poll(cx))).await;
    assert!(
        poll_result.is_pending(),
        "accept should be pending while no connection is established"
    );
    rivio::yield_now().await;
    Ok(())
}
