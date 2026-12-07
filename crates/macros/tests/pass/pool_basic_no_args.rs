/// Verifies that `#[rivio::pool]` works with no function parameters.
#[rivio::pool(num_threads = 1)]
async fn main() {}
