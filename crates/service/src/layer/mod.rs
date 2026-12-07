//! Layer trait and composition primitives.
//!
//! A [`Layer`] transforms one service into another, typically by wrapping it with
//! additional behavior (timeout, concurrency limiting, etc.).
//!
//! Layers compose via [`Stack`]: applying layer A then layer B produces a stack that
//! first wraps a service with A, then wraps the result with B.
//!
//! # Examples
//!
//! ```
//! use rivio_service::layer::{Identity, Layer, Stack};
//!
//! // Identity does nothing — useful as a starting point.
//! let layer = Identity;
//! let svc = layer.layer(42_u32); // passes through unchanged
//! assert_eq!(svc, 42);
//! ```

#[cfg(feature = "concurrency-limit")]
pub mod concurrency_limit;
#[cfg(feature = "filter")]
pub mod filter;
#[cfg(feature = "load-shed")]
pub mod load_shed;
#[cfg(feature = "rate-limit")]
pub mod rate_limit;
#[cfg(feature = "retry")]
pub mod retry;
#[cfg(feature = "spawn")]
pub mod spawn;
#[cfg(feature = "spawn")]
pub mod spawn_into;
#[cfg(feature = "timeout")]
pub mod timeout;

#[cfg(feature = "concurrency-limit")]
pub use concurrency_limit::{ConcurrencyLimitLayer, ConcurrencyLimitService};
#[cfg(feature = "filter")]
pub use filter::{FilterLayer, FilterService};
#[cfg(feature = "load-shed")]
pub use load_shed::{LoadShedLayer, LoadShedService};
#[cfg(feature = "rate-limit")]
pub use rate_limit::{RateLimitLayer, RateLimitService};
#[cfg(feature = "retry")]
pub use retry::{RetryLayer, RetryService};
#[cfg(feature = "spawn")]
pub use spawn::{SpawnLayer, SpawnService};
#[cfg(feature = "spawn")]
pub use spawn_into::{SpawnIntoLayer, SpawnIntoService};
#[cfg(feature = "timeout")]
pub use timeout::{TimeoutLayer, TimeoutService};

/// A composable transformation applied to a service.
///
/// Layers are the primary mechanism for adding middleware behavior. A layer
/// consumes itself to wrap an existing service, producing a new service.
///
/// # Examples
///
/// ```
/// use rivio_service::layer::Layer;
///
/// struct LogLayer;
/// struct Logged<S> { inner: S }
///
/// impl<S> Layer<S> for LogLayer {
///     type Service = Logged<S>;
///
///     fn layer(self, inner: S) -> Self::Service {
///         Logged { inner }
///     }
/// }
///
/// let _wrapped = LogLayer.layer("my_service");
/// ```
pub trait Layer<S> {
    /// The wrapped service type produced by this layer.
    type Service;

    /// Wraps the given service with this layer's behavior, consuming the layer.
    fn layer(self, inner: S) -> Self::Service;
}

/// The identity layer — passes services through unmodified.
///
/// Useful as the starting point for [`ServiceBuilder`](crate::ServiceBuilder)
/// and as a no-op layer in generic contexts.
#[derive(Debug, Clone, Copy, Default)]
pub struct Identity;

impl<S> Layer<S> for Identity {
    type Service = S;

    fn layer(self, inner: S) -> S {
        inner
    }
}

/// A composition of two layers: applies `Inner` first, then `Outer`.
///
/// Given a service `S`:
/// - `Inner` wraps `S` to produce `Inner::Service`
/// - `Outer` wraps `Inner::Service` to produce the final service
///
/// This means the outer layer is the first to see requests and the last to see
/// responses (onion model).
#[derive(Debug, Clone, Copy)]
pub struct Stack<Inner, Outer> {
    inner: Inner,
    outer: Outer,
}

impl<Inner, Outer> Stack<Inner, Outer> {
    /// Creates a new stack composing two layers.
    pub fn new(inner: Inner, outer: Outer) -> Self {
        Self { inner, outer }
    }
}

impl<S, Inner, Outer> Layer<S> for Stack<Inner, Outer>
where
    Inner: Layer<S>,
    Outer: Layer<Inner::Service>,
{
    type Service = Outer::Service;

    fn layer(self, service: S) -> Self::Service {
        let inner_svc = self.inner.layer(service);
        self.outer.layer(inner_svc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_identity_passes_through() {
        let svc = Identity.layer(42_u32);
        assert_eq!(svc, 42);
    }

    #[test]
    fn test_stack_applies_inner_then_outer() {
        struct AddOne;
        struct MulTwo;

        impl Layer<u32> for AddOne {
            type Service = u32;
            fn layer(self, inner: u32) -> u32 {
                inner + 1
            }
        }

        impl Layer<u32> for MulTwo {
            type Service = u32;
            fn layer(self, inner: u32) -> u32 {
                inner * 2
            }
        }

        // Stack applies inner (AddOne) first, then outer (MulTwo).
        let stack = Stack::new(AddOne, MulTwo);
        let result = stack.layer(5_u32);
        assert_eq!(result, 12, "should be (5 + 1) * 2 = 12");
    }
}
