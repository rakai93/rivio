/// Verifies that `#[rivio::pool]` works with all builder attributes combined.
use rivio::executor::ExecutorBuilder;

fn setup(builder: &mut ExecutorBuilder) {
    builder.io_memory(4096);
    builder.with_uring_builder(|b| {
        b.entries(64);
    });
}

#[rivio::pool(num_threads = 1, thread_name = "worker", pin_to_cores, before = setup)]
async fn main(idx: usize) {
    let _ = idx;
}
