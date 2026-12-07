/// Verifies that `#[rivio::test]` works with a void async function.
#[rivio::test]
async fn basic_test() {
    rivio::yield_now().await;
}

fn main() {}
