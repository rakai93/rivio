/// Verifies that unknown attributes produce a compile error.
fn main() {}

#[rivio::main(unknown = 42)]
async fn bad_attr() -> rivio::Result<()> {
    Ok(())
}
