/// Verifies that `#[rivio::main]` cannot be applied to a function with arguments.
fn main() {}

#[rivio::main]
async fn with_args(x: i32) -> rivio::Result<()> {
    let _ = x;
    Ok(())
}
