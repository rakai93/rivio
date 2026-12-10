/// Verifies that `#[rivio::pool]` works with a `before` hook configuring I/O memory.
use rivio::executor::ExecutorBuilder;

fn setup(builder: &mut ExecutorBuilder) {
    builder.io_memory(4096);
}

#[rivio::pool(num_threads = 1, before = setup)]
async fn main() {}
