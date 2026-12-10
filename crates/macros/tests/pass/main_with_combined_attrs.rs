/// Verifies that `#[rivio::main]` works with combined attributes.
#[rivio::main(io_memory = 65536, entries = 128)]
async fn main() -> rivio::Result<()> {
    rivio::yield_now().await;
    Ok(())
}
