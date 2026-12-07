# Coding Guidelines

All code — new or modified — MUST conform to these guidelines.

## Good practices

* Avoid functions that simply forward calls without providing benefit
* Prefer `assert_eq!` over `assert!` for better failure messages
* Always add useful messages to `assert!` and `assert_eq!`
* Prefer `expect` over `unwrap`, except for obvious cases
* If a closure does not outlive the current scope, borrow instead of cloning into it
* Move `use` imports to the module top — never import in function bodies unless necessary
* Never clone to satisfy the borrow checker — restructure lifetimes or scopes instead
* Use `#[must_use]` on futures and functions where ignoring the return value is almost certainly a bug
* Only use fully qualified trait method syntax (`Trait::method(&x)`) when required for disambiguation — prefer method call syntax (`x.method()`) otherwise

## Concurrency primitives

Use rivio's re-exported primitives instead of `futures_util`:

| Use | Instead of |
|-----|-----------|
| `rivio::select!` / `rivio::select_biased!` | `futures_util::future::select` |
| `rivio::select_vec` | — |
| `rivio::join!` | `futures_util::future::join` / `join3` / `join4` / … |
| `rivio::join_vec` | `futures_util::future::join_all` |
| `rivio::try_join!` | `futures_util::try_join!` |
| `rivio::try_join_vec` | `futures_util::future::try_join_all` |

Other `futures_util` traits (`StreamExt`, `SinkExt`, `FutureExt`, `FusedFuture`, etc.) remain fine to import directly.

## Dependency management

Version requirements in `Cargo.toml` must be as flexible as possible:

* **Major version > 0**: require only the major — e.g. `dependency = "1"`
* **Major version = 0**: require major and minor — e.g. `dependency = "0.3"`
* **Bugfix exception**: minimum-patch constraint — e.g. `dependency = "1.4.>=2"` or `dependency = ">=0.3.5, <0.4"`
* Path and git dependencies are exempt from the version-flexibility rule
* **Default features**: always specify `default-features = false` and selectively enable
  only the features actually required. If a dependency offers both `alloc` and `std`, prefer `std`.
  Model dependency feature activation through crate features where appropriate (e.g. `my_feature = ["dep/feature"]`)

## Naming conventions

* **Omit `get_` prefix** on accessors: `fn state()` not `fn get_state()`. Exception: `get_ref()`/`get_mut()` following `std` convention
* **Conversion prefixes**: `as_` (free, borrowed→borrowed), `to_` (expensive, borrowed→owned), `into_` (consuming, owned→owned)
* **Fallible constructors**: `try_` prefix (e.g. `try_new`, `try_from`)
* **Iterator methods**: `iter()`, `iter_mut()`, `into_iter()`
* **Word order**: verb-object-error (`ParseIntError`, not `IntParseError`)
* **No ephemeral references**: never use issue numbers or local list indices (e.g. `P2`, `step 3`) in symbol names, comments, or commit messages — they are meaningless later

## Type design

* **Keep struct fields private** — expose through methods. Exception: user-written config structs may have public fields
* **Don't place trait bounds on data structures** — put them on `impl` blocks instead, unless required for the struct definition itself
* **Keep trait constraints minimal and consistent** — only require what's needed for that impl block. Avoid different constraints across impl blocks for the same type unless there's a clear reason
* **Prefer trait implementations** over free functions (integrates with language: for loops, `?`, etc.)
* **Use newtypes** for semantically different values of the same primitive type
* **Avoid `bool` parameters** — use a two-variant enum when meaning is unclear at call site
* **Implement `Debug`** on user-facing public types. Internal future wrappers don't need it. Use `#[derive(Debug)]` or manual impl with `.finish_non_exhaustive()`. Avoid `derive_more::Debug` (bloats coverage)
* **Implement `FusedFuture`/`FusedStream`** only when terminal state can be deduced from existing internal state (e.g., an `Option` being `None`, an enum variant, or a flag that already exists for drop/cancellation logic). Do NOT add a `terminated: bool` field solely for this purpose — callers needing fused behavior should use `.fuse()` or require `F: FusedFuture` as a bound
* **Avoid manual `Unpin` impls** — use `#[pin_project]` for pin projection. Exception: when `Unpin` is required by a trait bound
* **Avoid boxing** (`Box`, `Rc`, `LocalBoxFuture`, etc.) unless justified: `Box` for large structs to reduce stack size, `Rc` for shared ownership, `LocalBoxFuture` when futures cannot be named (async fn in trait)
* **Builder pattern** when >3-4 parameters or many optional ones. Entry: `Type::builder()`. Setters: `&mut self` → `&mut Self`. Terminal: `build(&mut self) -> Result<Type>`
* **Seal traits** that must not be implemented outside the crate — use private supertrait pattern:

```rust
trait TlsPolicySealed {
    async fn wrap_stream(&self, ...) -> Result<WrappedStream, Report<ConnectError>>;
}

/// This trait is sealed — it cannot be implemented outside this crate.
#[allow(private_bounds)]
pub trait TlsPolicy: TlsPolicySealed {}
```

## Function design

* **Single responsibility** — if you need "and" to describe it, split
* **Keep functions short** — aim for 30-50 lines; beyond 100 is a strong signal to refactor
* **Limit parameters** — more than 4-5 suggests a config struct or builder
* **Prefer early returns** — handle error cases first, keep happy path unindented
* **Expression-oriented style**: `let x = if cond { a } else { b };` over mutable variable + if/else
* **Return `Result` for operations that can fail** — reserve `Option` for "not found" semantics

## Error handling

* **Use `thiserror`** for crate-level error types with matchable variants
* **Use `error_stack`** for rich context and propagation
* **Never use `String` as an error type** in library code
* **Propagate or log, never both** — an `Err` is either bubbled up with `?` or handled and logged at the call site
* **`.change_context()` only at layer boundaries** — use it when the logical domain changes (e.g. `io::Error` → `crate::Error::IO`), not on every `?`; over-wrapping creates verbose, hard-to-read error chains
* **`.attach()` for situational detail** — add it when the error alone is too generic to identify what failed at this call site; skip it when the error type or the operation description already carries sufficient context
* **Bare `?` is fine** — not every propagation needs wrapping; leave it when the error already says enough
* **Log only when handling** — a function that propagates with `?` must not also log
* **Error messages**: lowercase, no trailing punctuation, no "Error:" prefix

```rust
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to establish a connection")]
    ConnectError,
    #[error("invalid configuration")]
    InvalidConfiguration,
}
pub type Result<T> = std::result::Result<T, error_stack::Report<Error>>;
```

## Panics vs errors

* **No panics in production code** — return `Result` instead. Exceptions: `todo!` with a proper explanation of what needs implementing, and `unreachable!` for provably dead branches
* `Result` for **expected failure modes** — external input, system state, I/O
* State machines driven by external input (TLS, protocol parsing) must return errors for unexpected states, not panic

```rust
// Good: invariant violation
CheckedOpState::ResultTaken => panic!("result was already taken"),

// Bad: panic for external input
ConnectionState::PeerClosed => panic!("unexpected state"),  // should be Err(...)
```

Every public function that can panic must have a `# Panics` doc section classifying the panic as either "Framework bug" (indicates a bug if reached) or "User precondition" (caller must uphold).

## Instrumentation

Use `tracing` for all runtime observability. Level semantics:

* **`error!`** — non-recoverable scenarios (operation cannot proceed)
* **`warn!`** — unexpected but recoverable cases
* **`info!`** — control flow observable by users (connections opened/closed, server started)
* **`debug!`** — developer debugging (may include internal state, parameters, decisions)
* **`trace!`** — everything including internal values, pointer addresses, buffer contents

Message style: upper-case start, precise wording, no trailing punctuation. Format values using `Display` impls and helpers for human-readable output (e.g. comma-separated items, not `Debug` representations of `Vec`). Exception: `debug!`/`trace!` levels may use `Debug` impls and show raw data.

## Unsafe code

* Every `unsafe` block must have a `// SAFETY:` comment explaining **why** the usage is sound
* `// SAFETY: ffi` alone is insufficient. For io_uring FFI, document: SQE validity, fd validity, buffer pointer + size correctness, and lifetime guarantees
* `unsafe fn` must have a `# Safety` doc section listing all invariants the caller must uphold
* Never write `// SAFETY: ... TODO ...`
* **Minimize unsafe surface area**: keep the block as small as possible. Validate inputs before entering the block
* **Encapsulate behind safe APIs**: private fields + public safe methods

```rust
// Good
// SAFETY: `sqe` is a valid SQE from the ring. `fd_val` is a valid fd
// from our Fd abstraction. `buf` points to `capacity` bytes of writable
// memory. The pointer remains valid because we do not advance until completion.
unsafe { io_uring_prep_read(sqe.as_sqe_ptr(), fd_val, buf, capacity, offset) };

// Bad
// SAFETY: ffi
unsafe { io_uring_prep_read(sqe.as_sqe_ptr(), fd_val, buf, capacity, offset) };
```

## Type conversions and casts

* Prefer `From`/`TryFrom` over `as` casts
* When `as` is required (e.g. FFI), use `.cast()` for pointer casts and document why truncation is safe
* **`#[allow]` for pointer/arithmetic lints**: always add an inline comment explaining why. Keep scope narrow — annotate only the affected statement, never an entire function

```rust
#[allow(clippy::cast_possible_truncation)]
let len = buffer.len() as u32; // io_uring buffers are limited to u32::MAX
```

## Layer boundaries

Each crate owns specific concepts — do not cross boundaries:

* **rivio-uring** knows nothing about executors, tasks, or wakers
* **rivio** owns executor, task system, futures, I/O types — should not leak rivio-uring internals to users
* **rivio-http / rivio-ktls** consume rivio APIs without reaching into rivio-uring

When placing new functionality, ask: "Which layer owns this concept?" (e.g. a generic `write_all` helper belongs on the I/O trait, not on `DioFile`)

## API design

* Do not expose internal types (e.g. `OpFuture`, `OpRef`) in user-facing APIs
* Choose visibility deliberately: `pub` for public API, `pub(crate)` for internal helpers, private for everything else
* Prefer `pub(crate)` over `#[doc(hidden)] pub`. If `#[doc(hidden)]` is genuinely needed (e.g. macro internals), add a comment explaining why
* Error messages must be understandable without internal implementation knowledge
* Avoid surprising defaults — require parameters with no meaningful default
* Functions returning `Result` must have a `# Errors` doc section — do not suppress `clippy::missing_errors_doc`
* **Accept generics** at public boundaries (not internal helpers): `impl AsRef<Path>` over `&Path`, `impl Into<String>` over `String`
* **Return concrete types** when possible — avoid `Box<dyn Trait>` or `impl Trait` if the type can be named
* **Features must be additive** — enabling a feature never removes functionality. Name features positively (`tls`, `http2`) not negatively (`no-default`)

## Code organization

* Place new methods adjacent to related existing code
* Keep `impl` blocks for the same type grouped together
* **Struct ordering**: primary public type first, then secondary public types, then private helpers
* Avoid introducing newtype wrappers or traits that merely mirror existing abstractions (e.g. a trait identical to `Future + Unpin`)
* **No glob imports** in production code (except `use super::*` in test modules). Always import items explicitly
* **Import symbols, not paths** — `use std::rc::Rc;` then use `Rc` in code. Exceptions: (1) import the module when the containing module context matters for readability, especially from `std` (`use std::fmt;` → `fmt::Debug`, `use std::str;` → `str::from_utf8`, `use std::process;` → `process::id()`), (2) use the full path inline for symbols used only once or twice in `#[cfg(...)]`-gated code (if used more, add a cfg-gated import)
* **Re-exports** in prelude modules for common types
* **Import organization**:
  1. Standard library (`use std::...`)
  2. External crates (alphabetically)
  3. Internal crate imports (`use crate::...`)
  4. Relative imports (`use super::...`)

  Within each group, `#[cfg(...)]`-gated imports come after ungated ones, separated by a **blank line** (acts as a rustfmt barrier):

```rust
use std::os::fd::{AsRawFd, RawFd};

#[cfg(kernel_6_1)]
use std::fmt::Debug;

use rivio_uring::fd::Fd;
use rivio_uring::op::{IntoReadKind, IntoWriteKind, ReadKind, WriteKind};

#[cfg(kernel_6_1)]
use rivio_uring::op::{ProvidedBufferSource, UsingGroup};

use crate::executor::Executor;
use crate::fs::file::{ReadFuture, WriteFuture};

#[cfg(kernel_6_1)]
use crate::fs::file::ReadManyStream;
```

## Documentation

### Rustdoc conventions

* **Every public item** must have a doc comment
* **Summary line**: first line is a complete sentence — appears in module listings
* **Required doc sections** (where applicable): `# Examples`, `# Errors`, `# Panics`, `# Safety`
* **Use `[`TypeName`]`** for cross-references
* **Hide boilerplate** in doc examples with `#` prefix lines
* **Module-level docs** (`//!`) should explain purpose, list key types, show quick-start example
* **Don't over-document trivial items** — one-line summary suffices for obvious getters

### Doc examples must be executable

* Default to plain `` ```rust `` — compile and execute
* Only use `no_run` if the example compiles but cannot execute in test (e.g. binds a port)
* Never use `ignore` — fix the example instead
* Include all necessary setup so examples are self-contained

### Documentation maintenance

* When adding a feature/module, update relevant `docs/*.md` file
* When changing behavior, update corresponding documentation
* When adding examples, link them in the relevant doc's "Example Binaries" section
* New doc files must be added to `docs/README.md` index
* Keep code examples in documentation accurate — they must reflect current API signatures

## Testing

### `#[rivio::main]` and `#[rivio::test]` macros

* **`#[rivio::main]`** — use in all doc examples, `docs/` files, and binary examples
* **`#[rivio::test]`** — use in integration tests and doc examples showing tests. Accepts `test = test_log::test`
* **Exemption**: Unit tests using mock executor (`make_executor()`) do NOT use `#[rivio::test]`
* Both accept `io_memory = N` and `entries = N`. `#[rivio::main]` also supports `before = fn_path` (pre-build setup returning a value passed to the async function)

```rust
// Bad: manual executor in an example
fn main() {
    let executor = Executor::new().unwrap();
    executor.block_on(async { ... }).unwrap();
}
```

### Test organization

* **Unit tests** in `#[cfg(test)] mod tests { }` at the end of the source file
* **Integration tests** in `crates/<crate>/tests/` — public API only
* **Shared test utilities** in feature-gated modules via `#[cfg(any(test, feature = "testing"))]`
* **One concept per test** — if a name needs "and", split it

### Test naming

* Descriptive: `test_<action>_<scenario>_<expected>` (the `test_` prefix is optional)
* Do NOT repeat outer module name in the function name

### Test style

* Use `#[test_log::test]` instead of `#[test]`
* Use `#[rstest::rstest]` with `#[case::name(...)]` for parameterized tests
* `unwrap()` and `expect()` are acceptable in tests
* Structure: **Arrange → Act → Assert** with blank lines between
* Prefer `assert_eq!` / `assert_matches!` over `assert!(x == y)`

### Kernel-version-specific tests

* Kernel-gated tests live in submodules named `since_kernel_x_y` or `before_kernel_x_y`
* **No `#[cfg(kernel_*)]`** on individual test functions — gate the entire submodule. If a test differs across kernel versions, duplicate it into both submodules
* **No range gates** like `#[cfg(all(kernel_x_y, not(kernel_a_b)))]` — use only `kernel_x_y` or `not(kernel_x_y)`
* No other nested submodules in test modules

```rust
#[cfg(test)]
mod tests {
    #[test_log::test]
    fn test_basic_behavior() { /* ... */ }

    #[cfg(kernel_6_0)]
    mod since_kernel_6_0 {
        use super::*;
        #[test_log::test]
        fn test_interval_multishot_tick() { /* ... */ }
    }

    #[cfg(not(kernel_6_0))]
    mod before_kernel_6_0 {
        use super::*;
        #[test_log::test]
        fn test_interval_polling_fallback() { /* ... */ }
    }
}
```

### CI maintenance

When adding a new kernel milestone to `rivio-kernel-cfg`, also add a corresponding clippy step to `.github/workflows/rust.yml`.

### Compile-fail tests

Use `trybuild` to verify invalid usage produces compilation errors. Important for: type-state patterns, lifetime correctness, invalid feature flag combinations, `!Send`/`!Sync` enforcement.

Tests live in `tests/compile_fail/` with `.stderr` files for expected output.

### Property-based tests

Use `proptest` for testing invariants over wide input ranges. Good candidates: buffer operations, serialization roundtrips, arithmetic functions, data structure invariants.

Property tests live in `tests/proptest.rs` files.
