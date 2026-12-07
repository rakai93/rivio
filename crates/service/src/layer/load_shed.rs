//! Load-shedding layer that rejects requests when the service is busy.
//!
//! [`LoadShedService`] polls the inner service's admission exactly once. If the
//! inner service would block (returns `Pending`), the request is immediately
//! rejected with [`Error::Overloaded`]. This provides a non-blocking "try" semantic.
//!
//! Unlike timeout-based shedding, this layer does not wait at all — it tests
//! instantaneous availability.

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::FutureExt;
use pin_project::pin_project;

use crate::Service;
use crate::layer::Layer;

/// A service that rejects requests when the inner service would block.
#[derive(Debug, Clone)]
pub struct LoadShedService<S> {
    inner: S,
}

impl<S> LoadShedService<S> {
    /// Creates a new `LoadShedService` wrapping the given service.
    pub fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<R, S> Service<R> for LoadShedService<S>
where
    S: Service<R>,
{
    type Response = S::Response;
    type Error = Error<S::Error>;
    type Future = Future<S::Future>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        let inner_call = std::pin::pin!(self.inner.call(request));
        match inner_call.now_or_never() {
            Some(Ok(fut)) => Ok(Future(fut)),
            Some(Err(e)) => Err(Error::Inner(e)),
            None => {
                tracing::debug!("Load shed: service overloaded, rejecting request");
                Err(Error::Overloaded)
            }
        }
    }
}

/// The work future for [`LoadShedService`]. Maps inner errors to [`Error::Inner`].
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

/// Error type for [`LoadShedService`].
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error<E> {
    /// The service is overloaded — the inner admission would have blocked.
    #[error("service overloaded")]
    Overloaded,

    /// The inner service returned an error.
    #[error(transparent)]
    Inner(E),
}

/// A layer that applies [`LoadShedService`].
#[derive(Debug, Clone, Copy, Default)]
pub struct LoadShedLayer;

impl<S> Layer<S> for LoadShedLayer {
    type Service = LoadShedService<S>;

    fn layer(self, inner: S) -> Self::Service {
        LoadShedService::new(inner)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_passes_immediately_ready_service() {
        let svc = LoadShedLayer.layer(service_fn(|x: u32| future::ready(Ok::<_, &str>(x))));

        let work = svc.call(42).await.unwrap();
        assert_eq!(work.await.unwrap(), 42);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_sheds_when_service_would_block() {
        use rivio::sync::Semaphore;
        use std::rc::Rc;

        let semaphore = Rc::new(Semaphore::new(0)); // no permits available
        let inner = crate::layer::ConcurrencyLimitService::new(
            service_fn(|_: ()| future::ready(Ok::<_, ()>(()))),
            semaphore,
        );
        let svc = LoadShedService::new(inner);

        let result = svc.call(()).await;
        assert!(matches!(result, Err(Error::Overloaded)));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_propagates_inner_error() {
        let svc = LoadShedLayer.layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let work = svc.call(()).await.unwrap();
        let result = work.await;
        assert!(matches!(result, Err(Error::Inner("fail"))));
    }
}
