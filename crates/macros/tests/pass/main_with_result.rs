/// Verifies that `#[rivio::main]` works with a Result return type.
#[rivio::main]
async fn main() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}
