/// Verifies that `#[rivio::main]` cannot be applied to a non-async function.
fn main() {}

#[rivio::main]
fn not_async() -> rivio::Result<()> {
    Ok(())
}
