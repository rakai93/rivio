//! Token-bucket rate limiting layer.
//!
//! [`RateLimitService`] limits the rate of requests using a token bucket algorithm.
//! Tokens are refilled periodically by a background task. When no tokens are
//! available, the admission phase awaits until the next refill.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use rivio::sync::Notify;

use crate::Service;
use crate::layer::Layer;

/// A service that rate-limits requests using a token bucket.
pub struct RateLimitService<S> {
    inner: S,
    state: Rc<State>,
}

impl<R, S> Service<R> for RateLimitService<S>
where
    S: Service<R>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        loop {
            let tokens = self.state.tokens.get();
            if tokens > 0 {
                self.state.tokens.set(tokens - 1);
                tracing::trace!(tokens_remaining = tokens - 1, "Rate limit token consumed");
                break;
            }
            tracing::trace!("Rate limit exhausted, waiting for token refill");
            self.state.notify.notified().await;
        }

        self.inner.call(request).await
    }
}

/// A layer that applies [`RateLimitService`].
///
/// Spawns a background task that refills the token bucket at the configured rate.
#[derive(Debug, Clone)]
pub struct RateLimitLayer {
    rate: usize,
    per: Duration,
}

impl RateLimitLayer {
    /// Creates a new layer allowing `rate` requests per `period`.
    pub fn new(rate: usize, per: Duration) -> Self {
        Self { rate, per }
    }
}

impl<S> Layer<S> for RateLimitLayer {
    type Service = RateLimitService<S>;

    fn layer(self, inner: S) -> Self::Service {
        let state = Rc::new(State {
            tokens: Cell::new(self.rate),
            max_tokens: self.rate,
            notify: Notify::new(),
        });

        let refill_state = state.clone();
        let period = self.per;
        rivio::spawn_background(async move {
            let mut interval = std::pin::pin!(rivio::time::interval(period));
            loop {
                let _ = interval.as_mut().tick().await;
                refill_state.tokens.set(refill_state.max_tokens);
                tracing::trace!(
                    max_tokens = refill_state.max_tokens,
                    "Rate limit token bucket refilled"
                );
                refill_state.notify.notify_all();
            }
        })
        .detach();

        RateLimitService { inner, state }
    }
}

struct State {
    tokens: Cell<usize>,
    max_tokens: usize,
    notify: Notify,
}
