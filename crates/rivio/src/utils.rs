//! Utility types and adapters used across the rivio crate.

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
