//! Closure-based service adapter.
//!
//! [`service_fn`] converts any closure returning a future into a [`Service`]
//! implementation. The admission stage is a no-op — `call()` returns `Ok(future)` immediately.
//!
//! # Examples
//!
//! ```
//! use std::future;
//!
//! use rivio_service::{Service, service_fn};
//!
//! #[rivio::main]
//! async fn main() {
//!     let svc = service_fn(|x: i32| future::ready(Ok::<_, &str>(x + 1)));
//!
//!     let work = svc.call(41).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 42);
//! }
//! ```

use std::future::Future;

use crate::Service;

/// Creates a [`Service`] from a closure that returns a future.
///
/// The admission stage (step 1) is a no-op: `call()` returns `Ok(future)` immediately
/// without awaiting. This means `service_fn`-based services never apply backpressure at
/// the admission level. To add backpressure, wrap with a layer like
/// [`ConcurrencyLimitService`](crate::layer::ConcurrencyLimitService).
///
/// # Examples
///
/// ```
/// use std::future;
///
/// use rivio_service::{Service, service_fn};
///
/// #[rivio::main]
/// async fn main() {
///     let svc = service_fn(|name: &str| {
///         let greeting = format!("Hello, {name}!");
///         future::ready(Ok::<_, std::convert::Infallible>(greeting))
///     });
///
///     let work = svc.call("world").await.unwrap();
///     assert_eq!(work.await.unwrap(), "Hello, world!");
/// }
/// ```
pub fn service_fn<F>(f: F) -> ServiceFn<F> {
    ServiceFn { f }
}

/// A [`Service`] backed by a closure. Created by [`service_fn`].
#[derive(Debug, Clone, Copy)]
pub struct ServiceFn<F> {
    f: F,
}

impl<F, R, Fut, Res, Err> Service<R> for ServiceFn<F>
where
    F: Fn(R) -> Fut,
    Fut: Future<Output = Result<Res, Err>>,
{
    type Response = Res;
    type Error = Err;
    type Future = Fut;

    async fn call(&self, request: R) -> Result<Self::Future, Self::Error> {
        Ok((self.f)(request))
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use super::*;

    #[rivio::test(test = test_log::test)]
    async fn test_returns_ok_future() {
        let svc = service_fn(|x: u32| future::ready(Ok::<_, ()>(x * 2)));

        let work = svc.call(5).await.unwrap();
        assert_eq!(work.await.unwrap(), 10);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_admission_never_fails() {
        // service_fn always returns Ok from call(), even if the future will error.
        let svc = service_fn(|_: ()| future::ready(Err::<(), _>("fail")));

        let result = svc.call(()).await;
        assert!(result.is_ok(), "admission should never fail for service_fn");
    }
}
