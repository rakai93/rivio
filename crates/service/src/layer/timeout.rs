//! Timeout layer covering admission and work phases.
//!
//! [`TimeoutService`] races both the inner service's admission phase and the
//! resulting work future against separate [`timeout()`](rivio::time::timeout)
//! deadlines with the same duration. A fresh deadline is started for the work
//! phase after successful admission.
//!
//! Placement in the layer stack determines what the timeout covers:
//! - Outer position: covers everything below (including other layers' admission)
//! - Inner position: covers only what's below it

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio::time::{self, TimedOut};

use crate::Service;
use crate::layer::Layer;

/// A service that enforces a deadline across admission and work.
#[derive(Debug, Clone)]
pub struct TimeoutService<S> {
    inner: S,
    duration: Duration,
}

impl<S> TimeoutService<S> {
    /// Creates a new `TimeoutService` with the given deadline duration.
    pub fn new(inner: S, duration: Duration) -> Self {
        Self { inner, duration }
    }
}

impl<R, S> Service<R> for TimeoutService<S>
where
    S: Service<R>,
{
    type Response = S::Response;
    type Error = Error<S::Error>;
    type Future = Future<S::Future>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        let inner_fut = time::timeout(self.duration, self.inner.call(request))
            .await
            .map_err(|_| {
                tracing::debug!(duration = ?self.duration, "Timeout elapsed during admission");
                Error::Elapsed(self.duration)
            })?
            .map_err(Error::Inner)?;

        Ok(Future {
            inner: time::timeout(self.duration, inner_fut),
            duration: self.duration,
        })
    }
}

/// The work future for [`TimeoutService`].
///
/// Polls the inner future against a dedicated [`Timer`]. If the timer fires
/// before the inner future completes, returns [`Error::Elapsed`].
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct Future<F> {
    #[pin]
    inner: time::Timeout<F>,
    duration: Duration,
}

impl<F, Res, Err> std::future::Future for Future<F>
where
    F: std::future::Future<Output = Result<Res, Err>>,
{
    type Output = Result<Res, Error<Err>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(Ok(res))) => Poll::Ready(Ok(res)),
            Poll::Ready(Ok(Err(e))) => Poll::Ready(Err(Error::Inner(e))),
            Poll::Ready(Err(TimedOut)) => {
                tracing::debug!(duration = ?this.duration, "Timeout elapsed during work");
                Poll::Ready(Err(Error::Elapsed(*this.duration)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<F, Res, Err> FusedFuture for Future<F>
where
    F: std::future::Future<Output = Result<Res, Err>>,
{
    fn is_terminated(&self) -> bool {
        self.inner.is_terminated()
    }
}

/// Error type for [`TimeoutService`].
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error<E> {
    /// The deadline elapsed before the operation completed.
    #[error("timed out after {0:?}")]
    Elapsed(Duration),

    /// The inner service returned an error.
    #[error(transparent)]
    Inner(E),
}

/// A layer that applies [`TimeoutService`].
#[derive(Debug, Clone)]
pub struct TimeoutLayer {
    duration: Duration,
}

impl TimeoutLayer {
    /// Creates a new layer with the given timeout duration.
    pub fn new(duration: Duration) -> Self {
        Self { duration }
    }
}

impl<S> Layer<S> for TimeoutLayer {
    type Service = TimeoutService<S>;

    fn layer(self, inner: S) -> Self::Service {
        TimeoutService::new(inner, self.duration)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use rivio::time::{TimerMockMode, mock_timers};

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_completes_within_timeout() {
        let _guard = mock_timers(TimerMockMode::Never);
        let svc = TimeoutLayer::new(Duration::from_secs(1))
            .layer(service_fn(|x: u32| future::ready(Ok::<_, &str>(x * 2))));

        let work = svc.call(21).await.unwrap();
        assert_eq!(work.await.unwrap(), 42);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_timeout_during_work() {
        let _guard = mock_timers(TimerMockMode::Instant);
        // Inner future never completes — timeout fires immediately in Instant mode.
        let svc = TimeoutLayer::new(Duration::from_millis(10))
            .layer(service_fn(|_: ()| future::pending::<Result<(), &str>>()));

        let work = svc.call(()).await.unwrap();
        let result = work.await;
        assert!(matches!(result, Err(Error::Elapsed(_))));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_propagates_inner_error() {
        let _guard = mock_timers(TimerMockMode::Never);
        let svc = TimeoutLayer::new(Duration::from_secs(1))
            .layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let work = svc.call(()).await.unwrap();
        let result = work.await;
        assert!(matches!(result, Err(Error::Inner("fail"))));
    }
}
