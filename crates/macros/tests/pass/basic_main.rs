/// Verifies that `#[rivio::main]` works with a void async function.
#[rivio::main]
async fn main() {
    rivio::yield_now().await;
}
