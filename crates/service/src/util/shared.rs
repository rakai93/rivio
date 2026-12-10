//! Shared type-erased service for concurrent access.
//!
//! [`SharedService`] wraps any [`Service`] behind an `Rc<dyn ...>` trait
//! object. It behaves identically to [`BoxService`](super::BoxService) (dynamic dispatch,
//! boxed futures) but can be cheaply cloned, allowing multiple owners to share the same
//! underlying service instance.
//!
//! This is useful when the same layered service needs to be referenced from multiple
//! locations (e.g. a client and all its connection handles) without duplicating the
//! layer stack.
//!
//! # Examples
//!
//! ```
//! use std::future;
//!
//! use rivio_service::Service;
//! use rivio_service::service_fn;
//! use rivio_service::util::SharedService;
//!
//! #[rivio::main]
//! async fn main() {
//!     let svc = service_fn(|x: u32| future::ready(Ok::<_, &'static str>(x * 2)));
//!     let shared: SharedService<u32, u32, &str> = SharedService::new(svc);
//!
//!     // Cheap clone — both point to the same service.
//!     let shared2 = shared.clone();
//!
//!     let work = shared.call(21).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 42);
//!
//!     let work = shared2.call(10).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 20);
//! }
//! ```

use std::fmt;
use std::rc::Rc;

use crate::Service;

use super::boxed::{BoxFuture, ErasedService};

/// A type-erased [`Service`] backed by `Rc` for cheap cloning.
///
/// Identical to [`BoxService`](super::BoxService) in behavior (dynamic dispatch,
/// boxed futures) but uses `Rc<dyn ErasedService>` instead of
/// `Box<dyn ErasedService>`, allowing multiple owners to share the same service
/// instance.
pub struct SharedService<R, Res, Err> {
    inner: Rc<dyn ErasedService<R, Res, Err>>,
}

impl<R, Res, Err> SharedService<R, Res, Err>
where
    R: 'static,
{
    /// Wraps any compatible service into a `SharedService`.
    pub fn new<S>(inner: S) -> Self
    where
        S: Service<R, Response = Res, Error = Err> + 'static,
        S::Future: 'static,
    {
        Self {
            inner: Rc::new(inner),
        }
    }
}

impl<R, Res, Err> Clone for SharedService<R, Res, Err> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<R, Res, Err> Service<R> for SharedService<R, Res, Err>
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

impl<R, Res, Err> fmt::Debug for SharedService<R, Res, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedService").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::future;
    use std::rc::Rc;

    use crate::Service;
    use crate::service_fn;

    use super::SharedService;

    #[test_log::test]
    fn round_trip() {
        let executor = rivio::executor::Executor::new().unwrap();
        executor
            .block_on(async {
                let svc = service_fn(|x: u32| future::ready(Ok::<_, &'static str>(x * 2)));
                let shared: SharedService<u32, u32, &str> = SharedService::new(svc);

                let work = shared.call(21).await.unwrap();
                assert_eq!(work.await.unwrap(), 42);
            })
            .unwrap();
    }

    #[test_log::test]
    fn clone_shares_state() {
        let executor = rivio::executor::Executor::new().unwrap();
        executor
            .block_on(async {
                let counter = Rc::new(Cell::new(0u32));
                let counter_clone = counter.clone();
                let svc = service_fn(move |_: ()| {
                    counter_clone.set(counter_clone.get() + 1);
                    future::ready(Ok::<_, ()>(counter_clone.get()))
                });

                let shared: SharedService<(), u32, ()> = SharedService::new(svc);
                let shared2 = shared.clone();

                let work = shared.call(()).await.unwrap();
                assert_eq!(work.await.unwrap(), 1);

                let work = shared2.call(()).await.unwrap();
                assert_eq!(work.await.unwrap(), 2);

                assert_eq!(counter.get(), 2);
            })
            .unwrap();
    }
}
