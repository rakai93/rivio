/// Verifies that `#[rivio::pool]` cannot be applied to a non-async function.
fn main() {}

#[rivio::pool(num_threads = 2)]
fn not_async() {}
