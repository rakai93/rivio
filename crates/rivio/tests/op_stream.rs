use rivio::{Result, op_future::NopFuture, prelude::Executor};

#[rivio::test(test = test_log::test)]
async fn test_nop_stream_completes_via_block_on() -> Result<()> {
    // Verify basic executor + op lifecycle works end-to-end
    let result = NopFuture::new(Executor::current().unwrap(), 99).await?;
    assert_eq!(result, 99, "NopFuture should resolve to the provided value");
    Ok(())
}
