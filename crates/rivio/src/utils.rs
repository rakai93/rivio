//! Internal utility types and adapters used across the rivio crate.
//!
//! This module is not part of the public API. The submodules provide:
//!
//! - [`PowerOfTwo`] — a numeric newtype that guarantees its value is a non-zero power of
//!   two, used for alignment and block-size constraints throughout the crate.
//! - [`tests`] (gated by the `testing` feature) — shared test utilities such as `make_executor`
//!   and `cqe_with_result` used by unit tests across the crate.

pub mod buf_reader;
pub mod buf_writer;
mod local_futures_ordered_bounded;
mod local_futures_unordered_bounded;
mod power_of_two;
pub(crate) mod tagged_ptr;
#[cfg(any(test, feature = "testing"))]
pub mod tests;

pub use local_futures_ordered_bounded::LocalFuturesOrderedBounded;
pub use local_futures_unordered_bounded::LocalFuturesUnorderedBounded;
pub use power_of_two::PowerOfTwo;
