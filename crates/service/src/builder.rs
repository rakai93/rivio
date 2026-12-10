//! Ergonomic builder for composing layers onto a service.
//!
//! [`ServiceBuilder`] accumulates layers and applies them to a service in one step.
//! Layers are applied inside-out: the last layer added is the outermost wrapper
//! (first to see requests, last to see responses).
//!
//! # Examples
//!
//! ```
//! use std::future;
//! use std::time::Duration;
//!
//! use rivio_service::{Service, ServiceBuilder, service_fn};
//!
//! #[rivio::main]
//! async fn main() {
//!     let svc = ServiceBuilder::new()
//!         .service(service_fn(|x: u32| future::ready(Ok::<_, &str>(x))));
//!
//!     let work = svc.call(1).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 1);
//! }
//! ```

#[cfg(any(feature = "timeout", feature = "rate-limit"))]
use std::time::Duration;

use crate::layer::{Identity, Layer, Stack};

/// A builder that accumulates [`Layer`]s and applies them to a service.
///
/// Layers are applied inside-out: the first layer added wraps the service directly,
/// and subsequent layers wrap the result. This means the last layer added is the
/// outermost middleware.
///
/// # Examples
///
/// ```
/// use std::future;
///
/// use rivio_service::{Service, ServiceBuilder, service_fn};
///
/// #[rivio::main]
/// async fn main() {
///     let svc = ServiceBuilder::new()
///         .service(service_fn(|x: u32| future::ready(Ok::<_, &str>(x * 2))));
///
///     let work = svc.call(5).await.unwrap();
///     assert_eq!(work.await.unwrap(), 10);
/// }
/// ```
#[derive(Debug, Clone)]
pub struct ServiceBuilder<L> {
    layer: L,
}

impl ServiceBuilder<Identity> {
    /// Creates a new builder with no layers.
    pub fn new() -> Self {
        Self { layer: Identity }
    }
}

impl Default for ServiceBuilder<Identity> {
    fn default() -> Self {
        Self::new()
    }
}

impl<L> ServiceBuilder<L> {
    /// Adds a layer to the builder.
    ///
    /// The new layer will wrap whatever the current stack produces. Layers are
    /// applied inside-out: this layer becomes the new outermost wrapper.
    pub fn layer<T>(self, layer: T) -> ServiceBuilder<Stack<L, T>> {
        ServiceBuilder {
            layer: Stack::new(self.layer, layer),
        }
    }

    /// Applies all accumulated layers to the given service, producing the final
    /// wrapped service.
    pub fn service<S>(self, service: S) -> L::Service
    where
        L: Layer<S>,
    {
        self.layer.layer(service)
    }

    /// Adds a concurrency limit layer.
    #[cfg(feature = "concurrency-limit")]
    pub fn concurrency_limit(
        self,
        max_in_flight: usize,
    ) -> ServiceBuilder<Stack<L, crate::layer::ConcurrencyLimitLayer>> {
        self.layer(crate::layer::ConcurrencyLimitLayer::new(max_in_flight))
    }

    /// Adds a timeout layer.
    #[cfg(feature = "timeout")]
    pub fn timeout(
        self,
        duration: Duration,
    ) -> ServiceBuilder<Stack<L, crate::layer::TimeoutLayer>> {
        self.layer(crate::layer::TimeoutLayer::new(duration))
    }

    /// Adds a load-shed layer.
    #[cfg(feature = "load-shed")]
    pub fn load_shed(self) -> ServiceBuilder<Stack<L, crate::layer::LoadShedLayer>> {
        self.layer(crate::layer::LoadShedLayer)
    }

    /// Adds a spawn layer.
    #[cfg(feature = "spawn")]
    pub fn spawn(self) -> ServiceBuilder<Stack<L, crate::layer::SpawnLayer>> {
        self.layer(crate::layer::SpawnLayer)
    }

    /// Adds a filter layer with the given predicate.
    #[cfg(feature = "filter")]
    pub fn filter<P>(self, predicate: P) -> ServiceBuilder<Stack<L, crate::layer::FilterLayer<P>>> {
        self.layer(crate::layer::FilterLayer::new(predicate))
    }

    /// Adds a rate-limit layer.
    #[cfg(feature = "rate-limit")]
    pub fn rate_limit(
        self,
        rate: usize,
        per: Duration,
    ) -> ServiceBuilder<Stack<L, crate::layer::RateLimitLayer>> {
        self.layer(crate::layer::RateLimitLayer::new(rate, per))
    }

    /// Adds a retry layer with the given policy.
    #[cfg(feature = "retry")]
    pub fn retry<P>(self, policy: P) -> ServiceBuilder<Stack<L, crate::layer::RetryLayer<P>>> {
        self.layer(crate::layer::RetryLayer::new(policy))
    }

    /// Adds a request mapping layer.
    pub fn map_request<F>(self, f: F) -> ServiceBuilder<Stack<L, crate::util::MapRequestLayer<F>>> {
        self.layer(crate::util::MapRequestLayer::new(f))
    }

    /// Adds a response mapping layer.
    pub fn map_response<F>(
        self,
        f: F,
    ) -> ServiceBuilder<Stack<L, crate::util::MapResponseLayer<F>>> {
        self.layer(crate::util::MapResponseLayer::new(f))
    }

    /// Adds an error mapping layer.
    pub fn map_error<F>(self, f: F) -> ServiceBuilder<Stack<L, crate::util::MapErrorLayer<F>>> {
        self.layer(crate::util::MapErrorLayer::new(f))
    }
}
