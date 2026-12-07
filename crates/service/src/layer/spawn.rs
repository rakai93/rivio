//! Spawn layer that offloads work futures onto the executor.
//!
//! [`SpawnService`] spawns the inner service's work future as an independent task
//! via [`rivio::spawn`]. The returned future is the [`TaskHandle`] which can be
//! awaited to retrieve the result.

use rivio::executor::TaskHandle;

use crate::Service;
use crate::layer::Layer;

/// A service that spawns the inner work future onto the rivio executor.
#[derive(Debug, Clone)]
pub struct SpawnService<S> {
    inner: S,
}

impl<S> SpawnService<S> {
    /// Creates a new `SpawnService` wrapping the given service.
    pub fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<R, S> Service<R> for SpawnService<S>
where
    S: Service<R>,
    S::Future: 'static,
    S::Response: 'static,
    S::Error: 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = TaskHandle<'static, Result<S::Response, S::Error>>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        let fut = self.inner.call(request).await?;
        Ok(rivio::spawn(fut))
    }
}

/// A layer that applies [`SpawnService`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SpawnLayer;

impl<S> Layer<S> for SpawnLayer {
    type Service = SpawnService<S>;

    fn layer(self, inner: S) -> Self::Service {
        SpawnService::new(inner)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_spawns_work_future() {
        let svc = SpawnLayer.layer(service_fn(|x: u32| future::ready(Ok::<_, &str>(x * 2))));

        let handle = svc.call(21).await.unwrap();
        assert_eq!(handle.await.unwrap(), 42);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_propagates_work_error() {
        let svc = SpawnLayer.layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let handle = svc.call(()).await.unwrap();
        let Err(e) = handle.await else {
            panic!("expected error")
        };
        assert_eq!(e, "fail");
    }
}
