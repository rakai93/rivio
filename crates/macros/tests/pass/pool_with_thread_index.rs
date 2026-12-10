/// Verifies that `#[rivio::pool]` works with a thread index parameter.
#[rivio::pool(num_threads = 1)]
async fn main(thread_index: usize) {
    let _ = thread_index;
}
