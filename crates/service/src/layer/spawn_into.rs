//! Spawn-into layer that offloads work futures into a specific task queue.
//!
//! [`SpawnIntoService`] spawns the inner service's work future into a given
//! [`TaskQueue`] via [`TaskQueue::spawn`]. The returned future is the
//! [`TaskHandle`] which can be awaited to retrieve the result.
//!
//! Unlike [`SpawnLayer`](super::spawn::SpawnLayer) which uses the default queue
//! via [`rivio::spawn`], this layer routes work into a queue with an explicit
//! scheduling weight and preemption budget. This enables scheduling isolation —
//! for example, separating latency-sensitive request handling from background
//! processing.
//!
//! # Examples
//!
//! ```
//! use rivio::executor::{Executor, TaskQueueConfig};
//! use rivio_service::Service;
//! use rivio_service::layer::{Layer, SpawnIntoLayer};
//! use rivio_service::service_fn;
//!
//! #[rivio::main]
//! async fn main() {
//!     let executor = Executor::current().unwrap();
//!     let background = executor.create_task_queue(
//!         TaskQueueConfig::new("background").shares(100),
//!     );
//!
//!     let svc = SpawnIntoLayer::new(background)
//!         .layer(service_fn(|x: u32| async move { Ok::<_, &str>(x * 2) }));
//!
//!     let handle = svc.call(21).await.unwrap();
//!     assert_eq!(handle.await.unwrap(), 42);
//! }
//! ```

use rivio::executor::{TaskHandle, TaskQueue};

use crate::Service;
use crate::layer::Layer;

/// A service that spawns the inner work future into a specific [`TaskQueue`].
#[derive(Debug, Clone)]
pub struct SpawnIntoService<S> {
    inner: S,
    queue: TaskQueue,
}

impl<S> SpawnIntoService<S> {
    /// Creates a new `SpawnIntoService` wrapping the given service and task queue.
    pub fn new(inner: S, queue: TaskQueue) -> Self {
        Self { inner, queue }
    }
}

impl<R, S> Service<R> for SpawnIntoService<S>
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
        Ok(self.queue.spawn(fut))
    }
}

/// A layer that applies [`SpawnIntoService`] with the given [`TaskQueue`].
#[derive(Debug, Clone)]
pub struct SpawnIntoLayer {
    queue: TaskQueue,
}

impl SpawnIntoLayer {
    /// Creates a new `SpawnIntoLayer` that will spawn work into the given queue.
    pub fn new(queue: TaskQueue) -> Self {
        Self { queue }
    }
}

impl<S> Layer<S> for SpawnIntoLayer {
    type Service = SpawnIntoService<S>;

    fn layer(self, inner: S) -> Self::Service {
        SpawnIntoService::new(inner, self.queue)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use rivio::executor::{Executor, TaskQueueConfig};

    use crate::service_fn;

    use super::*;

    #[rivio::test(test = test_log::test)]
    async fn test_spawns_into_queue() {
        let executor = Executor::current().expect("executor must be available");
        let queue = executor.create_task_queue(TaskQueueConfig::new("test"));

        let svc = SpawnIntoLayer::new(queue)
            .layer(service_fn(|x: u32| future::ready(Ok::<_, &str>(x * 2))));

        let handle = svc.call(21).await.unwrap();
        assert_eq!(handle.await.unwrap(), 42);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_propagates_work_error() {
        let executor = Executor::current().expect("executor must be available");
        let queue = executor.create_task_queue(TaskQueueConfig::new("test"));

        let svc = SpawnIntoLayer::new(queue)
            .layer(service_fn(|_: ()| future::ready(Err::<(), _>("fail"))));

        let handle = svc.call(()).await.unwrap();
        let Err(e) = handle.await else {
            panic!("expected error")
        };
        assert_eq!(e, "fail");
    }
}
