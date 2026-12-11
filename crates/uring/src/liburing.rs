//! Wrapper around the [`rivio_liburing_sys`] crate that mocks some FFI functions for unit testing.
//!
//! Other modules in this crate should always use this wrapper when importing stuff from [`rivio_liburing_sys`]
//! as all relevant FFI functions are mocked for unittests.

mod tests;

#[mockall_double::double]
use tests::rivio_liburing_sys as rivio_liburing_sys_impl;

pub use rivio_liburing_sys_impl::*;
