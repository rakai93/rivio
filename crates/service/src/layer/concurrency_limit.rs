//! Concurrency-limiting layer using a semaphore.
//!
//! [`ConcurrencyLimitService`] bounds the number of requests being processed
//! concurrently. When the limit is reached, additional calls to the service will
//! await until a permit becomes available.
//!
//! The semaphore permit is acquired during the admission phase (step 1) and held
//! for the entire duration of the work future (step 2). The permit is released
//! when the work future completes or is dropped.

use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use pin_project::pin_project;

use rivio::sync::{OwnedSemaphoreGuard, Semaphore};

use crate::Service;
use crate::layer::Layer;

/// A service that limits the number of concurrent in-flight requests.
pub struct ConcurrencyLimitService<S> {
    inner: S,
    semaphore: Rc<Semaphore>,
}

impl<S> ConcurrencyLimitService<S> {
    /// Creates a new `ConcurrencyLimitService` with the given semaphore.
    pub fn new(inner: S, semaphore: Rc<Semaphore>) -> Self {
        Self { inner, semaphore }
    }
}

impl<R, S> Service<R> for ConcurrencyLimitService<S>
where
    S: Service<R>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Future<S::Future>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        let available = self.semaphore.available_permits();
        if available == 0 {
            tracing::trace!(
                available_permits = available,
                "Concurrency limit reached, waiting for permit"
            );
        }
        let guard = self.semaphore.clone().acquire_owned().await;
        tracing::trace!("Concurrency limit permit acquired");
        let inner_fut = self.inner.call(request).await?;
        Ok(Future {
            inner: inner_fut,
            _guard: guard,
        })
    }
}

/// The work future for [`ConcurrencyLimitService`].
///
/// Holds a semaphore permit that is released when this future completes or is dropped.
#[pin_project]
pub struct Future<F> {
    #[pin]
    inner: F,
    _guard: OwnedSemaphoreGuard,
}

impl<F, Res, Err> std::future::Future for Future<F>
where
    F: std::future::Future<Output = Result<Res, Err>>,
{
    type Output = Result<Res, Err>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().inner.poll(cx)
    }
}

/// A layer that applies [`ConcurrencyLimitService`].
#[derive(Debug, Clone)]
pub struct ConcurrencyLimitLayer {
    max_in_flight: usize,
}

impl ConcurrencyLimitLayer {
    /// Creates a new layer that limits concurrency to `max_in_flight` requests.
    pub fn new(max_in_flight: usize) -> Self {
        Self { max_in_flight }
    }
}

impl<S> Layer<S> for ConcurrencyLimitLayer {
    type Service = ConcurrencyLimitService<S>;

    fn layer(self, inner: S) -> Self::Service {
        ConcurrencyLimitService::new(inner, Rc::new(Semaphore::new(self.max_in_flight)))
    }
}

#[cfg(test)]
mod tests {
    use std::future;
    use std::rc::Rc;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_permits_concurrent_up_to_limit() {
        let svc =
            ConcurrencyLimitLayer::new(2).layer(service_fn(|_: ()| future::ready(Ok::<_, ()>(()))));

        // Both calls succeed immediately (limit = 2).
        let f1 = svc.call(()).await.unwrap();
        let f2 = svc.call(()).await.unwrap();
        f1.await.unwrap();
        f2.await.unwrap();
    }

    #[rivio::test(test = test_log::test)]
    async fn test_releases_permit_on_future_drop() {
        let semaphore = Rc::new(Semaphore::new(1));
        let svc = ConcurrencyLimitService::new(
            service_fn(|_: ()| future::ready(Ok::<_, ()>(()))),
            semaphore.clone(),
        );

        assert_eq!(semaphore.available_permits(), 1);

        let fut = svc.call(()).await.unwrap();
        assert_eq!(semaphore.available_permits(), 0);

        drop(fut);
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_releases_permit_on_future_completion() {
        let semaphore = Rc::new(Semaphore::new(1));
        let svc = ConcurrencyLimitService::new(
            service_fn(|_: ()| future::ready(Ok::<_, ()>(()))),
            semaphore.clone(),
        );

        let fut = svc.call(()).await.unwrap();
        assert_eq!(semaphore.available_permits(), 0);

        let _ = fut.await;
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_propagates_inner_error() {
        let svc = ConcurrencyLimitLayer::new(1)
            .layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let work = svc.call(()).await.unwrap();
        let Err(e) = work.await else {
            panic!("expected error")
        };
        assert_eq!(e, "fail");
    }
}
