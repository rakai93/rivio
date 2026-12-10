/// Verifies that `#[rivio::main(before = ...)]` works with a before hook.
use rivio::executor::ExecutorBuilder;

fn setup(builder: &mut ExecutorBuilder) -> String {
    builder.io_memory(4096);
    String::from("hello")
}

#[rivio::main(before = setup)]
async fn main(greeting: String) -> rivio::Result<()> {
    assert_eq!(greeting, "hello");
    rivio::yield_now().await;
    Ok(())
}
