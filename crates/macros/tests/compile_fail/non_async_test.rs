/// Verifies that `#[rivio::test]` cannot be applied to a non-async function.
fn main() {}

#[rivio::test]
fn not_async() {
    assert_eq!(1 + 1, 2);
}
