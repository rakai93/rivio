/// Verifies that `#[rivio::test]` works with a Result return type.
#[rivio::test]
async fn test_with_result() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}

fn main() {}
