/// Verifies that `#[rivio::test]` works with a custom test attribute.
#[rivio::test(test = test_log::test)]
async fn test_with_custom_test_attr() {
    rivio::yield_now().await;
}

fn main() {}
