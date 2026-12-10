/// Verifies that `#[rivio::main]` works with the entries attribute.
#[rivio::main(entries = 64)]
async fn main() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}
