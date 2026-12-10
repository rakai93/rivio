/// Verifies that `#[rivio::pool]` rejects functions with a return type.
fn main() {}

#[rivio::pool(num_threads = 2)]
async fn with_return() -> i32 {
    0
}
