//! A composable service framework for the rivio async runtime.
//!
//! `rivio-service` provides a [`Service`] trait and [`Layer`] system for building
//! middleware stacks in rivio's thread-per-core architecture. All types are `!Send`
//! and `!Sync`, matching rivio's single-threaded executor model.
//!
//! # The 2-Step Service Model
//!
//! Unlike tower's `poll_ready` + `call` pattern, `rivio-service` uses a 2-step model
//! where a single [`Service::call`] method handles both **admission** and **work**:
//!
//! 1. **Admission** (the async `call` method): May await for backpressure (e.g. a
//!    semaphore permit) or reject the request early by returning `Err`. On success,
//!    returns a future representing the actual work.
//!
//! 2. **Work** (the returned [`Service::Future`]): An independent future that produces
//!    the response. This future can be spawned, timed out, or wrapped by layers
//!    independently of the admission phase.
//!
//! This design provides several advantages over tower:
//!
//! - **`&self` instead of `&mut self`**: Services can handle concurrent HTTP/2 streams
//!   without requiring `Clone` hacks.
//! - **`async fn` instead of `poll_ready`**: Backpressure is expressed naturally via
//!   `.await` rather than requiring callers to implement a poll-based readiness protocol.
//! - **Separated concerns**: Layers can wrap just the admission phase, just the work
//!   phase, or both — depending on where they sit in the layer stack.
//!
//! # Layering and Middleware
//!
//! Middleware is applied by wrapping services with [`Layer`] implementations. Each layer
//! transforms a service into a new service with added behavior:
//!
//! ```text
//! Request
//!   → TimeoutService::call()        ← starts deadline timer
//!     → ConcurrencyLimitService::call()  ← acquires semaphore permit
//!       → inner service::call()     ← actual handler
//!     ← returns Future holding permit + timer
//!   ← Future polls work + timer
//! Response (or timeout error)
//! ```
//!
//! The position of a layer in the stack determines what it covers:
//! - `Timeout(ConcurrencyLimit(service))` — timeout covers permit wait + work
//! - `ConcurrencyLimit(Timeout(service))` — timeout covers only work
//!
//! # Error Composition
//!
//! Layers that can produce their own errors define a per-layer `Error` type wrapping
//! the inner service's error. Layers that merely pass through errors use the inner
//! error type directly.
//!
//! Use [`MapErrorService`](util::MapErrorService) to flatten nested errors at any point.
//!
//! # Quick Start
//!
//! ```
//! use std::future;
//!
//! use rivio_service::{Service, ServiceBuilder, service_fn};
//!
//! #[rivio::main]
//! async fn main() {
//!     let svc = service_fn(|request: u32| {
//!         future::ready(Ok::<_, &'static str>(request * 2))
//!     });
//!
//!     let svc = ServiceBuilder::new()
//!         .service(svc);
//!
//!     let work = svc.call(21).await.unwrap();
//!     assert_eq!(work.await.unwrap(), 42);
//! }
//! ```

pub mod builder;
pub mod layer;
pub mod service_fn;
pub mod util;

pub use builder::ServiceBuilder;
pub use layer::Layer;
pub use service_fn::{ServiceFn, service_fn};

use std::future::Future;

/// A composable async service with a 2-step call model.
///
/// # Type Parameters
///
/// - `R`: The request type this service accepts.
///
/// # The 2-Step Model
///
/// **Step 1 — Admission (`call`):** An async method that may await (for backpressure)
/// or return `Err` (to reject the request). On success, produces a future for step 2.
///
/// **Step 2 — Work (`Future`):** The returned future performs the actual request
/// processing. It is independent of the admission phase and can be spawned, timed out,
/// or wrapped by layers.
///
/// # Examples
///
/// Implementing `Service` directly:
///
/// ```
/// use std::future::{self, Ready};
///
/// use rivio_service::Service;
///
/// struct Echo;
///
/// impl Service<String> for Echo {
///     type Response = String;
///     type Error = std::convert::Infallible;
///     type Future = Ready<Result<String, std::convert::Infallible>>;
///
///     async fn call(&self, request: String) -> Result<Self::Future, Self::Error> {
///         Ok(future::ready(Ok(request)))
///     }
/// }
///
/// #[rivio::main]
/// async fn main() {
///     let svc = Echo;
///     let work = svc.call("hello".into()).await.unwrap();
///     assert_eq!(work.await.unwrap(), "hello".to_owned());
/// }
/// ```
pub trait Service<R> {
    /// The response type produced by the work future.
    type Response;

    /// The error type for both the admission phase and the work future.
    type Error;

    /// The future representing the actual work (step 2).
    type Future: Future<Output = Result<Self::Response, Self::Error>>;

    /// Accepts a request and returns a future that will produce the response.
    ///
    /// Implementations may await in this method to apply backpressure (e.g. waiting
    /// for a semaphore permit). Returning `Err` rejects the request before any work
    /// begins.
    fn call(&self, request: R) -> impl Future<Output = Result<Self::Future, Self::Error>>;
}

/// Blanket impl allowing an [`Rc`](std::rc::Rc)-wrapped service to be shared
/// across multiple callers (e.g. HTTP/2 streams or a router shared between
/// connections).
impl<R, S: Service<R>> Service<R> for std::rc::Rc<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn call(&self, request: R) -> impl Future<Output = Result<Self::Future, Self::Error>> {
        (**self).call(request)
    }
}
