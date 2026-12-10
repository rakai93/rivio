/// Verifies that `#[rivio::main]` works with builder configuration.
#[rivio::main(io_memory = 65536)]
async fn main() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}
