//! Type-erased service for dynamic dispatch.
//!
//! [`BoxService`] wraps any [`Service`] behind a trait object, erasing
//! the concrete types. Both the admission future and the work future are heap-allocated.
//!
//! This is useful for heterogeneous routing (e.g. dispatching to different service
//! implementations based on a request path) where the concrete service type cannot
//! be known at compile time.
//!
//! # Examples
//!
//! ```
//! use std::future;
//!
//! use rivio_service::Service;
//! use rivio_service::service_fn;
//! use rivio_service::util::BoxService;
//!
//! #[rivio::main]
//! async fn main() {
//!     let svc = service_fn(|x: u32| future::ready(Ok::<_, &'static str>(x * 2)));
//!     let boxed: BoxService<u32, u32, &str> = BoxService::new(svc);
//!
//!     let work = boxed.call(21).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 42);
//! }
//! ```

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::future::LocalBoxFuture;

use crate::Service;

/// A type-erased [`Service`] using dynamic dispatch.
///
/// Both the admission future (step 1) and the work future (step 2) are
/// heap-allocated behind `Pin<Box<dyn Future>>`.
pub struct BoxService<R, Res, Err> {
    inner: Box<dyn ErasedService<R, Res, Err>>,
}

impl<R, Res, Err> BoxService<R, Res, Err>
where
    R: 'static,
{
    /// Wraps any compatible service into a `BoxService`.
    pub fn new<S>(inner: S) -> Self
    where
        S: Service<R, Response = Res, Error = Err> + 'static,
        S::Future: 'static,
    {
        Self {
            inner: Box::new(inner),
        }
    }
}

impl<R, Res, Err> Service<R> for BoxService<R, Res, Err>
where
    R: 'static,
{
    type Response = Res;
    type Error = Err;
    type Future = BoxFuture<Res, Err>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        self.inner.erased_call(request).await
    }
}

/// A heap-allocated work future produced by [`BoxService`] and [`SharedService`](super::SharedService).
pub struct BoxFuture<Res, Err> {
    inner: LocalBoxFuture<'static, Result<Res, Err>>,
}

impl<Res, Err> std::future::Future for BoxFuture<Res, Err> {
    type Output = Result<Res, Err>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.inner.as_mut().poll(cx)
    }
}

/// Object-safe erased service trait used by [`BoxService`] and
/// [`SharedService`](super::SharedService).
pub(crate) trait ErasedService<R, Res, Err> {
    fn erased_call(&self, request: R) -> LocalBoxFuture<'_, Result<BoxFuture<Res, Err>, Err>>;
}

impl<S, R, Res, Err> ErasedService<R, Res, Err> for S
where
    R: 'static,
    S: Service<R, Response = Res, Error = Err>,
    S::Future: 'static,
{
    fn erased_call(&self, request: R) -> LocalBoxFuture<'_, Result<BoxFuture<Res, Err>, Err>> {
        Box::pin(async move {
            let work_fut = self.call(request).await?;
            Ok(BoxFuture {
                inner: Box::pin(work_fut),
            })
        })
    }
}
