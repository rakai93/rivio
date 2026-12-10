/// Verifies that `#[rivio::test]` works with io_memory configuration.
#[rivio::test(io_memory = 4096)]
async fn test_with_io_memory() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}

fn main() {}
