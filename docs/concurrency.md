# Concurrency Combinators

Primitives for composing multiple futures concurrently without spawning tasks.

## Overview

rivio provides two categories of concurrency combinators:

| Category | Fixed (heterogeneous) | Dynamic (homogeneous) |
|----------|----------------------|----------------------|
| **Race** (first wins) | `select!`, `select_biased!` | `select_vec` |
| **Join** (all complete) | `join!`, `try_join!` | `join_vec`, `try_join_vec` |

**Fixed** combinators accept a compile-time-known set of futures with different
types. **Dynamic** combinators accept a `Vec<F>` of same-typed futures whose
count is determined at runtime.

All combinators poll futures inline — they do not spawn tasks or allocate on the
executor's task list. This makes them ideal for bounded concurrent work where the
overhead of task spawning is unnecessary.

## When to Use What

| Scenario | Combinator |
|----------|-----------|
| Race 2-3 heterogeneous futures | `select!` / `select_biased!` |
| Race N homogeneous futures from a collection | `select_vec` |
| Await all results from 2-3 heterogeneous futures | `join!` |
| Await all results, short-circuit on error | `try_join!` |
| Await N results from a runtime-sized collection | `join_vec` / `try_join_vec` |
| Spawn tasks and collect results in completion order | [`TaskSet`](executor.md) |

## Macros (Re-exported from futures_util)

### `join!` — Await All

Polls multiple futures concurrently and returns all results as a tuple:

```rust
use rivio::prelude::*;
use rivio::join;

#[rivio::main]
async fn main() {
    let (a, b) = join!(async { 1 }, async { 2 });
    assert_eq!(a + b, 3);
}
```

### `try_join!` — Await All, Short-Circuit on Error

Like `join!` but for fallible futures. Returns `Err` immediately if any branch
fails:

```rust
use rivio::prelude::*;
use rivio::try_join;

#[rivio::main]
async fn main() {
    let result = try_join!(
        async { Ok::<_, &str>(1) },
        async { Ok::<_, &str>(2) }
    );
    assert_eq!(result, Ok((1, 2)));
}
```

### `select!` — Race with Fairness

Polls multiple futures concurrently and resolves to the result of the first
to complete. Uses **randomized** polling order to prevent starvation. Requires
futures to implement `FusedFuture` (use `.fuse()`):

```rust
use rivio::prelude::*;
use rivio::select;
use futures_util::FutureExt;

#[rivio::main]
async fn main() {
    let value = select! {
        val = async { 42 }.fuse() => val,
        val = std::future::pending::<i32>().fuse() => val,
    };
    assert_eq!(value, 42);
}
```

### `select_biased!` — Race with Priority

Like `select!` but polls branches **in declaration order**. The first branch
always has priority — use this when you intentionally want a specific branch to
win when multiple are ready simultaneously:

```rust
use rivio::prelude::*;
use rivio::select_biased;
use futures_util::FutureExt;

#[rivio::main]
async fn main() {
    let value = select_biased! {
        val = async { "first" }.fuse() => val,
        val = async { "second" }.fuse() => val,
    };
    assert_eq!(value, "first");
}
```

### `FusedFuture` and `FusedStream`

All named futures and streams in rivio implement `FusedFuture` / `FusedStream`
where applicable. This means they work directly with `select!` and
`select_biased!` without additional wrapping.

For unnamed futures returned by `async fn` (e.g. `signal::shutdown()`), call
`.fuse()` from `futures_util::FutureExt` to satisfy the `FusedFuture` bound:

```rust
use futures_util::FutureExt;

let mut shutdown = rivio::signal::shutdown().fuse();
```

## Dynamic Collection Functions

### `select_vec` — Race a Vec of Futures

Polls all futures in the vector concurrently and returns the first to complete
along with its index. Uses **round-robin** polling order for fairness.

Remaining futures are dropped (cancelled) when the winner resolves:

```rust
use rivio::prelude::*;
use rivio::select_vec;
use std::future::ready;

#[rivio::main]
async fn main() {
    let futures = vec![ready(10), ready(20), ready(30)];
    let (index, value) = select_vec(futures).await;
    // The first polled future wins (round-robin starts at 0)
    assert_eq!(index, 0);
    assert_eq!(value, 10);
}
```

### `join_vec` — Await a Vec of Futures

Polls all futures concurrently and returns results in **input order** once all
complete:

```rust
use rivio::prelude::*;
use rivio::join_vec;
use std::future::ready;

#[rivio::main]
async fn main() {
    let futures = vec![ready(1), ready(2), ready(3)];
    let results = join_vec(futures).await;
    assert_eq!(results, vec![1, 2, 3]);
}
```

### `try_join_vec` — Await a Vec, Short-Circuit on Error

Like `join_vec` but for fallible futures. Returns `Err` immediately on the first
failure, dropping (cancelling) remaining futures:

```rust
use rivio::prelude::*;
use rivio::try_join_vec;
use std::future::ready;

#[rivio::main]
async fn main() {
    let futures = vec![ready(Ok(1)), ready(Ok(2)), ready(Ok(3))];
    let result: Result<Vec<i32>, &str> = try_join_vec(futures).await;
    assert_eq!(result, Ok(vec![1, 2, 3]));
}
```

## Cancellation Semantics

When a combinator resolves before all branches complete (e.g., `select!`,
`select_vec`, or `try_join_vec` on error), remaining futures are **dropped**.
