/// Verifies that `#[rivio::pool]` works with a `before` hook for per-executor configuration.
use rivio::executor::ExecutorBuilder;

fn setup(builder: &mut ExecutorBuilder) {
    builder.io_memory(4096);
}

#[rivio::pool(num_threads = 1, before = setup)]
async fn main(thread_index: usize) {
    let _ = thread_index;
}
