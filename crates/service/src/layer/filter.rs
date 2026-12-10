//! Predicate-based request filtering layer.
//!
//! [`FilterService`] evaluates a predicate on each request before passing it to
//! the inner service. Requests that fail the predicate are rejected immediately
//! with [`Error::Rejected`].

use std::pin::Pin;
use std::task::{Context, Poll};

use pin_project::pin_project;

use crate::Service;
use crate::layer::Layer;

/// A service that filters requests based on a predicate.
#[derive(Debug, Clone)]
pub struct FilterService<S, P> {
    inner: S,
    predicate: P,
}

impl<S, P> FilterService<S, P> {
    /// Creates a new `FilterService` with the given predicate.
    pub fn new(inner: S, predicate: P) -> Self {
        Self { inner, predicate }
    }
}

impl<R, S, P> Service<R> for FilterService<S, P>
where
    S: Service<R>,
    P: Fn(&R) -> bool,
{
    type Response = S::Response;
    type Error = Error<S::Error>;
    type Future = Future<S::Future>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        if !(self.predicate)(&request) {
            tracing::debug!("Filter rejected request");
            return Err(Error::Rejected);
        }
        let fut = self.inner.call(request).await.map_err(Error::Inner)?;
        Ok(Future(fut))
    }
}

/// The work future for [`FilterService`]. Maps inner errors to [`Error::Inner`].
#[pin_project]
pub struct Future<F>(#[pin] F);

impl<F, Res, Err> std::future::Future for Future<F>
where
    F: std::future::Future<Output = Result<Res, Err>>,
{
    type Output = Result<Res, Error<Err>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().0.poll(cx).map(|r| r.map_err(Error::Inner))
    }
}

/// Error type for [`FilterService`].
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error<E> {
    /// The request was rejected by the filter predicate.
    #[error("request rejected")]
    Rejected,

    /// The inner service returned an error.
    #[error(transparent)]
    Inner(E),
}

/// A layer that applies [`FilterService`].
#[derive(Debug, Clone)]
pub struct FilterLayer<P> {
    predicate: P,
}

impl<P> FilterLayer<P> {
    /// Creates a new `FilterLayer` with the given predicate.
    pub fn new(predicate: P) -> Self {
        Self { predicate }
    }
}

impl<S, P> Layer<S> for FilterLayer<P> {
    type Service = FilterService<S, P>;

    fn layer(self, inner: S) -> Self::Service {
        FilterService::new(inner, self.predicate)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_passes_matching_requests() {
        let svc = FilterLayer::new(|x: &u32| *x > 0)
            .layer(service_fn(|x: u32| future::ready(Ok::<_, &str>(x))));

        let work = svc.call(5).await.unwrap();
        assert_eq!(work.await.unwrap(), 5);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_rejects_non_matching_requests() {
        let svc = FilterLayer::new(|x: &u32| *x > 0)
            .layer(service_fn(|x: u32| future::ready(Ok::<_, &str>(x))));

        let result = svc.call(0).await;
        assert!(matches!(result, Err(Error::Rejected)));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_propagates_inner_error() {
        let svc = FilterLayer::new(|_: &()| true)
            .layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let work = svc.call(()).await.unwrap();
        let result = work.await;
        assert!(matches!(result, Err(Error::Inner("fail"))));
    }
}
