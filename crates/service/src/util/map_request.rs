//! Transform requests before passing to the inner service.
//!
//! [`MapRequestService`] applies a function to each request before forwarding it.
//!
//! # Examples
//!
//! ```
//! use std::future;
//!
//! use rivio_service::Service;
//! use rivio_service::service_fn;
//! use rivio_service::util::MapRequestLayer;
//! use rivio_service::layer::Layer;
//!
//! #[rivio::main]
//! async fn main() {
//!     let inner = service_fn(|x: u64| future::ready(Ok::<_, &str>(x)));
//!     let svc = MapRequestLayer::new(|x: u32| u64::from(x)).layer(inner);
//!
//!     let work = svc.call(42_u32).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 42_u64);
//! }
//! ```

use crate::Service;
use crate::layer::Layer;

/// A service that transforms requests before passing them to the inner service.
#[derive(Debug, Clone)]
pub struct MapRequestService<S, F> {
    inner: S,
    f: F,
}

impl<S, F> MapRequestService<S, F> {
    /// Creates a new `MapRequestService` wrapping the given service.
    pub fn new(inner: S, f: F) -> Self {
        Self { inner, f }
    }
}

impl<S, F, R1, R2> Service<R1> for MapRequestService<S, F>
where
    S: Service<R2>,
    F: Fn(R1) -> R2,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    async fn call(&self, request: R1) -> Result<Self::Future, Self::Error> {
        self.inner.call((self.f)(request)).await
    }
}

/// A layer that applies [`MapRequestService`].
#[derive(Debug, Clone)]
pub struct MapRequestLayer<F> {
    f: F,
}

impl<F> MapRequestLayer<F> {
    /// Creates a new `MapRequestLayer` with the given mapping function.
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<S, F> Layer<S> for MapRequestLayer<F> {
    type Service = MapRequestService<S, F>;

    fn layer(self, inner: S) -> Self::Service {
        MapRequestService::new(inner, self.f)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_maps_request() {
        let svc = MapRequestLayer::new(|x: u32| x * 2)
            .layer(service_fn(|x: u32| future::ready(Ok::<_, ()>(x))));

        let work = svc.call(5).await.unwrap();
        assert_eq!(work.await.unwrap(), 10);
    }
}
