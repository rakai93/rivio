/// Verifies that unknown attributes produce a compile error.
fn main() {}

#[rivio::pool(unknown = 42)]
async fn bad_attr() {}
