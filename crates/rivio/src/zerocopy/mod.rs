//! Zero-copy data transfer primitives.
//!
//! This module groups operations that move data between file descriptors
//! without copying through user space. Available primitives depend on
//! kernel version.

#[cfg(kernel_5_7)]
pub(crate) mod splice;

#[cfg(kernel_5_7)]
pub use splice::{SendfileFuture, SpliceFuture, sendfile, splice, splice_all};

#[cfg(kernel_5_7)]
pub(crate) mod tee;

#[cfg(kernel_5_7)]
pub use tee::{TeeFuture, tee, tee_all};
