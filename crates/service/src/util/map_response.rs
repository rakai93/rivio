//! Transform responses produced by the inner service.
//!
//! [`MapResponseService`] applies a function to successful responses from the work
//! future. The admission phase is unaffected.
//!
//! # Examples
//!
//! ```
//! use std::future;
//!
//! use rivio_service::Service;
//! use rivio_service::service_fn;
//! use rivio_service::util::MapResponseLayer;
//! use rivio_service::layer::Layer;
//!
//! #[rivio::main]
//! async fn main() {
//!     let inner = service_fn(|x: u32| future::ready(Ok::<_, &str>(x)));
//!     let svc = MapResponseLayer::new(|x: u32| x * 2).layer(inner);
//!
//!     let work = svc.call(21).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 42);
//! }
//! ```

use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use pin_project::pin_project;

use crate::Service;
use crate::layer::Layer;

/// A service that transforms responses from the inner service's work future.
#[derive(Debug, Clone)]
pub struct MapResponseService<S, F> {
    inner: S,
    f: Rc<F>,
}

impl<S, F> MapResponseService<S, F> {
    /// Creates a new `MapResponseService` wrapping the given service.
    pub fn new(inner: S, f: F) -> Self {
        Self {
            inner,
            f: Rc::new(f),
        }
    }
}

impl<S, F, R, Res2> Service<R> for MapResponseService<S, F>
where
    S: Service<R>,
    F: Fn(S::Response) -> Res2,
{
    type Response = Res2;
    type Error = S::Error;
    type Future = Future<S::Future, F>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        let fut = self.inner.call(request).await?;
        Ok(Future {
            inner: fut,
            f: self.f.clone(),
        })
    }
}

/// The work future for [`MapResponseService`]. Applies the mapping on success.
#[pin_project]
pub struct Future<Fut, F> {
    #[pin]
    inner: Fut,
    f: Rc<F>,
}

impl<Fut, F, Res, Res2, Err> std::future::Future for Future<Fut, F>
where
    Fut: std::future::Future<Output = Result<Res, Err>>,
    F: Fn(Res) -> Res2,
{
    type Output = Result<Res2, Err>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        this.inner.poll(cx).map(|r| r.map(|res| (this.f)(res)))
    }
}

/// A layer that applies [`MapResponseService`].
#[derive(Debug, Clone)]
pub struct MapResponseLayer<F> {
    f: F,
}

impl<F> MapResponseLayer<F> {
    /// Creates a new `MapResponseLayer` with the given mapping function.
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<S, F> Layer<S> for MapResponseLayer<F> {
    type Service = MapResponseService<S, F>;

    fn layer(self, inner: S) -> Self::Service {
        MapResponseService::new(inner, self.f)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_maps_response() {
        let svc = MapResponseLayer::new(|x: u32| x * 2)
            .layer(service_fn(|x: u32| future::ready(Ok::<_, ()>(x))));

        let work = svc.call(5).await.unwrap();
        assert_eq!(work.await.unwrap(), 10);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_passes_through_errors() {
        let svc = MapResponseLayer::new(|x: ()| x)
            .layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let work = svc.call(()).await.unwrap();
        let result: Result<(), &str> = work.await;
        assert_eq!(result, Err("fail"));
    }
}
