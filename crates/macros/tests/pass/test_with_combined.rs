/// Verifies that `#[rivio::test]` works with combined attributes.
#[rivio::test(io_memory = 4096, test = test_log::test)]
async fn test_with_combined() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}

fn main() {}
