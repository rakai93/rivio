/// Verifies that `#[rivio::pool]` works with a `before_pool` hook for pool-level
/// configuration and data passing.
use rivio::executor::ExecutorPoolBuilder;

#[derive(Clone)]
struct Config {
    greeting: String,
}

fn setup(builder: &mut ExecutorPoolBuilder) -> Config {
    builder.pin_to_cores(true);
    Config {
        greeting: String::from("hello"),
    }
}

#[rivio::pool(num_threads = 1, before_pool = setup)]
async fn main(thread_index: usize, config: Config) {
    let _ = thread_index;
    assert_eq!(config.greeting, "hello", "before_pool hook return value must reach each thread");
}
