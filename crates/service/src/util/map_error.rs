//! Transform errors produced by the inner service.
//!
//! [`MapErrorService`] applies a function to errors from both the admission phase
//! and the work future.
//!
//! # Examples
//!
//! ```
//! use std::future;
//!
//! use rivio_service::Service;
//! use rivio_service::service_fn;
//! use rivio_service::util::MapErrorLayer;
//! use rivio_service::layer::Layer;
//!
//! #[rivio::main]
//! async fn main() {
//!     let inner = service_fn(|_: ()| future::ready(Err::<u32, _>("oops")));
//!     let svc = MapErrorLayer::new(|e: &str| e.to_owned()).layer(inner);
//!
//!     let work = svc.call(()).await.unwrap();
//!     let result = work.await;
//!     assert_eq!(result.unwrap_err(), "oops".to_owned());
//! }
//! ```

use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use pin_project::pin_project;

use crate::Service;
use crate::layer::Layer;

/// A service that transforms errors from both the admission and work phases.
#[derive(Debug, Clone)]
pub struct MapErrorService<S, F> {
    inner: S,
    f: Rc<F>,
}

impl<S, F> MapErrorService<S, F> {
    /// Creates a new `MapErrorService` wrapping the given service.
    pub fn new(inner: S, f: F) -> Self {
        Self {
            inner,
            f: Rc::new(f),
        }
    }
}

impl<S, F, R, Err2> Service<R> for MapErrorService<S, F>
where
    S: Service<R>,
    F: Fn(S::Error) -> Err2,
{
    type Response = S::Response;
    type Error = Err2;
    type Future = Future<S::Future, F>;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        match self.inner.call(request).await {
            Ok(fut) => Ok(Future {
                inner: fut,
                f: self.f.clone(),
            }),
            Err(e) => Err((self.f)(e)),
        }
    }
}

/// The work future for [`MapErrorService`]. Applies the mapping on error.
#[pin_project]
pub struct Future<Fut, F> {
    #[pin]
    inner: Fut,
    f: Rc<F>,
}

impl<Fut, F, Res, Err, Err2> std::future::Future for Future<Fut, F>
where
    Fut: std::future::Future<Output = Result<Res, Err>>,
    F: Fn(Err) -> Err2,
{
    type Output = Result<Res, Err2>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        this.inner.poll(cx).map(|r| r.map_err(|e| (this.f)(e)))
    }
}

/// A layer that applies [`MapErrorService`].
#[derive(Debug, Clone)]
pub struct MapErrorLayer<F> {
    f: F,
}

impl<F> MapErrorLayer<F> {
    /// Creates a new `MapErrorLayer` with the given mapping function.
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<S, F> Layer<S> for MapErrorLayer<F> {
    type Service = MapErrorService<S, F>;

    fn layer(self, inner: S) -> Self::Service {
        MapErrorService::new(inner, self.f)
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;
    use crate::service_fn;

    #[rivio::test(test = test_log::test)]
    async fn test_maps_work_error() {
        let svc = MapErrorLayer::new(|e: &str| e.len())
            .layer(service_fn(|_: ()| future::ready(Err::<(), _>("hello"))));

        let work = svc.call(()).await.unwrap();
        let Err(e) = work.await else {
            panic!("expected error")
        };
        assert_eq!(e, 5);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_maps_admission_error() {
        // Use a custom service that fails during admission (not service_fn which never fails).
        struct FailAdmission;

        impl Service<()> for FailAdmission {
            type Response = ();
            type Error = &'static str;
            type Future = std::future::Ready<Result<(), &'static str>>;

            async fn call(&self, _: ()) -> Result<Self::Future, Self::Error> {
                Err("admission failed")
            }
        }

        let svc = MapErrorLayer::new(|e: &str| e.len()).layer(FailAdmission);

        let result = svc.call(()).await;
        let Err(e) = result else {
            panic!("expected error")
        };
        assert_eq!(e, 16);
    }
}
