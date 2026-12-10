//! Compile-checks code examples in the architecture documentation.
//!
//! This crate exists solely to run doctests against the markdown files in `docs/`.
//! It depends on all workspace crates so that examples can reference any public API.
//!
//! Blocks marked ` ```rust,no_run ` are compiled (but not executed) by `cargo test --doc`.
//! Blocks marked ` ```rust,ignore ` are skipped entirely.
//!
//! Run with:
//! ```sh
//! cargo test -p rivio-doctest --doc
//! ```

#[cfg(doctest)]
mod doc_examples {
    doc_comment::doctest!("../../../docs/architecture.md");
    doc_comment::doctest!("../../../docs/io-uring-operations.md");
    doc_comment::doctest!("../../../docs/async-bridge.md");
    doc_comment::doctest!("../../../docs/executor.md");
    doc_comment::doctest!("../../../docs/memory.md");
    doc_comment::doctest!("../../../docs/filesystem.md");
    doc_comment::doctest!("../../../docs/networking.md");
    doc_comment::doctest!("../../../docs/tls.md");
    doc_comment::doctest!("../../../docs/http.md");
    doc_comment::doctest!("../../../docs/timers-signals.md");
}
