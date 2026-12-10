//! Retry layer with configurable backoff policy.
//!
//! [`RetryService`] retries the inner service call when the work future fails
//! with a retryable error. On each retry the request is cloned and passed to a
//! fresh `Service::call`, obtaining a new work future.
//!
//! The first admission happens during `RetryService::call`. Subsequent retries
//! re-enter admission from within the work future's poll loop.

use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::future::{FusedFuture, LocalBoxFuture};
use pin_project::pin_project;
use rivio::time::Timer;

use crate::Service;
use crate::layer::Layer;

/// Policy for deciding whether and when to retry.
///
/// # Blanket Implementation
///
/// Any closure matching `Fn(&E, usize) -> Option<Duration>` implements this trait:
///
/// ```
/// use std::time::Duration;
///
/// use rivio_service::layer::retry::Policy;
///
/// let policy = |_error: &&str, attempt: usize| -> Option<Duration> {
///     if attempt < 3 {
///         Some(Duration::from_millis(100 * (1 << attempt)))
///     } else {
///         None
///     }
/// };
///
/// assert_eq!(policy.should_retry(&"err", 0), Some(Duration::from_millis(100)));
/// assert_eq!(policy.should_retry(&"err", 2), Some(Duration::from_millis(400)));
/// assert_eq!(policy.should_retry(&"err", 3), None);
/// ```
pub trait Policy<E> {
    /// Returns the backoff duration before the next retry, or `None` to stop retrying.
    fn should_retry(&self, error: &E, attempt: usize) -> Option<Duration>;
}

impl<E, F> Policy<E> for F
where
    F: Fn(&E, usize) -> Option<Duration>,
{
    fn should_retry(&self, error: &E, attempt: usize) -> Option<Duration> {
        (self)(error, attempt)
    }
}

struct Inner<S, P> {
    service: S,
    policy: P,
}

/// A service that retries the inner service on work-future failure.
///
/// Unlike a simple future-cloning approach, this re-invokes `Service::call` on
/// each retry, obtaining a completely fresh work future. This requires the
/// request type `R` to implement [`Clone`] but places no `Clone` requirement on
/// the inner service's future.
pub struct RetryService<S, P> {
    inner: Rc<Inner<S, P>>,
}

impl<S, P> RetryService<S, P> {
    /// Creates a new `RetryService` with the given retry policy.
    pub fn new(inner: S, policy: P) -> Self {
        Self {
            inner: Rc::new(Inner {
                service: inner,
                policy,
            }),
        }
    }
}

impl<S, P> Clone for RetryService<S, P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<R, S, P> Service<R> for RetryService<S, P>
where
    R: Clone + 'static,
    S: Service<R> + 'static,
    P: Policy<S::Error> + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Future<S, R, P>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        let work = self.inner.service.call(request.clone()).await?;
        Ok(Future {
            inner: self.inner.clone(),
            request,
            attempt: 0,
            terminated: false,
            state: RetryState::Polling(work),
        })
    }
}

/// The retry work future — an explicit state machine.
///
/// On failure, checks the policy for a backoff duration. If retryable, sleeps
/// then re-calls the inner service with a clone of the original request. If
/// re-admission also fails, the policy is consulted again (admission errors are
/// retryable).
#[pin_project]
#[must_use = "futures do nothing unless polled"]
pub struct Future<S: Service<R>, R, P> {
    inner: Rc<Inner<S, P>>,
    request: R,
    attempt: usize,
    terminated: bool,
    #[pin]
    state: RetryState<S, R>,
}

#[pin_project(project = StateProj)]
enum RetryState<S: Service<R>, R> {
    Polling(#[pin] S::Future),
    Sleeping(#[pin] Timer),
    Calling(#[pin] LocalBoxFuture<'static, Result<S::Future, S::Error>>),
}

impl<S, R, P> std::future::Future for Future<S, R, P>
where
    R: Clone + 'static,
    S: Service<R> + 'static,
    P: Policy<S::Error> + 'static,
{
    type Output = Result<S::Response, S::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        loop {
            match this.state.as_mut().project() {
                StateProj::Polling(fut) => match fut.poll(cx) {
                    Poll::Ready(Ok(res)) => {
                        *this.terminated = true;
                        return Poll::Ready(Ok(res));
                    }
                    Poll::Ready(Err(e)) => {
                        match this.inner.policy.should_retry(&e, *this.attempt) {
                            Some(backoff) => {
                                tracing::debug!(
                                    attempt = *this.attempt,
                                    backoff = ?backoff,
                                    "Retrying after work failure"
                                );
                                *this.attempt += 1;
                                this.state.set(RetryState::Sleeping(Timer::new(backoff)));
                            }
                            None => {
                                tracing::debug!(
                                    attempt = *this.attempt,
                                    "Retry policy exhausted, returning error"
                                );
                                *this.terminated = true;
                                return Poll::Ready(Err(e));
                            }
                        }
                    }
                    Poll::Pending => return Poll::Pending,
                },
                StateProj::Sleeping(timer) => match timer.poll(cx) {
                    Poll::Ready(_) => {
                        let inner = this.inner.clone();
                        let request = this.request.clone();
                        this.state.set(RetryState::Calling(Box::pin(async move {
                            inner.service.call(request).await
                        })));
                    }
                    Poll::Pending => return Poll::Pending,
                },
                StateProj::Calling(fut) => match fut.poll(cx) {
                    Poll::Ready(Ok(work)) => {
                        this.state.set(RetryState::Polling(work));
                    }
                    Poll::Ready(Err(e)) => {
                        // Admission failed during re-call. Consult the policy.
                        match this.inner.policy.should_retry(&e, *this.attempt) {
                            Some(backoff) => {
                                tracing::debug!(
                                    attempt = *this.attempt,
                                    backoff = ?backoff,
                                    "Retrying after admission failure"
                                );
                                *this.attempt += 1;
                                this.state.set(RetryState::Sleeping(Timer::new(backoff)));
                            }
                            None => {
                                tracing::debug!(
                                    attempt = *this.attempt,
                                    "Retry policy exhausted on admission failure"
                                );
                                *this.terminated = true;
                                return Poll::Ready(Err(e));
                            }
                        }
                    }
                    Poll::Pending => return Poll::Pending,
                },
            }
        }
    }
}

impl<S, R, P> FusedFuture for Future<S, R, P>
where
    R: Clone + 'static,
    S: Service<R> + 'static,
    P: Policy<S::Error> + 'static,
{
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

/// A layer that applies [`RetryService`].
#[derive(Debug, Clone)]
pub struct RetryLayer<P> {
    policy: Rc<P>,
}

impl<P> RetryLayer<P> {
    /// Creates a new retry layer with the given policy.
    pub fn new(policy: P) -> Self {
        Self {
            policy: Rc::new(policy),
        }
    }
}

impl<S, P: Clone> Layer<S> for RetryLayer<P> {
    type Service = RetryService<S, P>;

    fn layer(self, inner: S) -> Self::Service {
        let policy = Rc::unwrap_or_clone(self.policy);
        RetryService::new(inner, policy)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future;
    use std::rc::Rc;

    use rivio::time::{TimerMockMode, mock_timers};

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_no_retry_on_success() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let attempts = Rc::new(Cell::new(0_u32));
        let attempts_clone = attempts.clone();

        let policy =
            |_: &&str, _attempt: usize| -> Option<Duration> { Some(Duration::from_millis(1)) };

        let svc = RetryLayer::new(policy).layer(service_fn(move |_: ()| {
            attempts_clone.set(attempts_clone.get() + 1);
            future::ready(Ok::<_, &str>(()))
        }));

        let work = svc.call(()).await.unwrap();
        assert_eq!(work.await.unwrap(), ());
        assert_eq!(attempts.get(), 1, "should only be called once on success");
    }

    #[rivio::test(test = test_log::test)]
    async fn test_stops_after_policy_returns_none() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let policy = |_: &&str, attempt: usize| -> Option<Duration> {
            if attempt < 2 {
                Some(Duration::from_millis(1))
            } else {
                None
            }
        };

        let svc = RetryLayer::new(policy).layer(service_fn(|_: ()| {
            future::ready(Err::<(), _>("always fails"))
        }));

        let work = svc.call(()).await.unwrap();
        let result = work.await;
        assert_eq!(result, Err("always fails"));
    }

    #[rivio::test(test = test_log::test)]
    async fn test_retries_until_success() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let attempts = Rc::new(Cell::new(0_u32));
        let attempts_clone = attempts.clone();

        let policy = |_: &&str, attempt: usize| -> Option<Duration> {
            if attempt < 3 {
                Some(Duration::from_millis(1))
            } else {
                None
            }
        };

        // Fails twice, succeeds on third attempt.
        let svc = RetryLayer::new(policy).layer(service_fn(move |_: ()| {
            let n = attempts_clone.get();
            attempts_clone.set(n + 1);
            if n < 2 {
                future::ready(Err::<&str, _>("transient"))
            } else {
                future::ready(Ok("success"))
            }
        }));

        let work = svc.call(()).await.unwrap();
        assert_eq!(
            work.await.unwrap(),
            "success",
            "third attempt should succeed"
        );
        assert_eq!(
            attempts.get(),
            3,
            "should have called the service exactly 3 times"
        );
    }
}
