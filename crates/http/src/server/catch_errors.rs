//! A service layer that catches errors and converts them into HTTP responses.
//!
//! This makes the wrapped service infallible — any error from the inner
//! service (in either the admission or work phase) is mapped to a valid
//! HTTP response via a user-provided function.

use std::convert::Infallible;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use pin_project::pin_project;
use rivio_service::{Layer, Service};

use crate::body::outgoing::Empty;
use crate::response::{OutgoingResponse, Response, ResponseBuilder};
use crate::status::StatusCode;

/// A layer that maps service errors into HTTP responses.
///
/// Wrapping a service with this layer makes it infallible: all errors are
/// caught and converted to responses using the provided function.
pub struct CatchErrorsLayer<F> {
    f: F,
}

impl CatchErrorsLayer<()> {
    /// Creates a layer that maps any error to a `500 Internal Server Error`
    /// with an empty body.
    ///
    /// The inner service's error type must implement [`Display`](std::fmt::Display).
    #[allow(clippy::missing_panics_doc)]
    pub fn internal_server_error<E: std::fmt::Display + 'static>()
    -> CatchErrorsLayer<impl Fn(E) -> OutgoingResponse<Empty>> {
        CatchErrorsLayer {
            f: |_err: E| ResponseBuilder::new(StatusCode::INTERNAL_SERVER_ERROR).body(Empty),
        }
    }
}

impl<F> CatchErrorsLayer<F> {
    /// Creates a layer with a custom error-to-response mapping function.
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<S, F> Layer<S> for CatchErrorsLayer<F> {
    type Service = CatchErrorsService<S, F>;

    fn layer(self, inner: S) -> Self::Service {
        CatchErrorsService {
            inner,
            f: Rc::new(self.f),
        }
    }
}

/// A service that catches errors and maps them to HTTP responses.
pub struct CatchErrorsService<S, F> {
    inner: S,
    f: Rc<F>,
}

impl<R, S, Buf, B, E, F> Service<R> for CatchErrorsService<S, F>
where
    S: Service<R, Response = Response<Buf, B>, Error = E>,
    F: Fn(E) -> Response<Buf, B> + 'static,
    E: 'static,
{
    type Response = Response<Buf, B>;
    type Error = Infallible;
    type Future = Future<S::Future, F, Buf, B>;

    async fn call(&self, request: R) -> Result<Self::Future, Infallible> {
        match self.inner.call(request).await {
            Ok(future) => Ok(Future::Work {
                inner: future,
                f: self.f.clone(),
            }),
            Err(err) => Ok(Future::Caught {
                response: Some((self.f)(err)),
            }),
        }
    }
}

/// Future that always resolves to a response, catching any work-phase errors.
#[pin_project(project = FutureProj)]
#[allow(clippy::large_enum_variant)] // Caught is the rare error path; boxing adds unnecessary indirection
pub enum Future<Fut, F, Buf, B> {
    /// The inner service accepted; awaiting the work future.
    Work {
        #[pin]
        inner: Fut,
        f: Rc<F>,
    },
    /// The error was caught during admission; response is ready.
    Caught { response: Option<Response<Buf, B>> },
}

impl<Fut, F, Buf, B, E> std::future::Future for Future<Fut, F, Buf, B>
where
    Fut: std::future::Future<Output = Result<Response<Buf, B>, E>>,
    F: Fn(E) -> Response<Buf, B>,
{
    type Output = Result<Response<Buf, B>, Infallible>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            FutureProj::Work { inner, f } => match inner.poll(cx) {
                Poll::Ready(Ok(response)) => Poll::Ready(Ok(response)),
                Poll::Ready(Err(err)) => Poll::Ready(Ok(f(err))),
                Poll::Pending => Poll::Pending,
            },
            FutureProj::Caught { response } => {
                Poll::Ready(Ok(response.take().expect("polled after completion")))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future;

    use rivio_service::{Layer, Service, service_fn};

    use crate::body::outgoing::Empty;
    use crate::response::{OutgoingResponse, Response, ResponseBuilder};
    use crate::status::StatusCode;

    use super::*;

    /// A test service that always fails during admission.
    struct FailAdmission;

    impl Service<()> for FailAdmission {
        type Response = OutgoingResponse<Empty>;
        type Error = &'static str;
        type Future = future::Ready<Result<OutgoingResponse<Empty>, &'static str>>;

        #[allow(clippy::unused_async_trait_impl)]
        async fn call(&self, (): ()) -> Result<Self::Future, Self::Error> {
            Err("admission denied")
        }
    }

    #[rivio::test(test = test_log::test)]
    async fn test_success_passes_through() {
        let inner = service_fn(|(): ()| future::ready(Ok::<_, Infallible>(Response::ok(Empty))));
        let service =
            CatchErrorsLayer::new(|_: Infallible| -> OutgoingResponse<Empty> { unreachable!() })
                .layer(inner);

        let fut = service.call(()).await.unwrap();
        let response = fut.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_admission_error_mapped_to_response() {
        let service = CatchErrorsLayer::new(|_err: &'static str| {
            ResponseBuilder::new(StatusCode::SERVICE_UNAVAILABLE).body(Empty)
        })
        .layer(FailAdmission);

        let fut = service.call(()).await.unwrap();
        let response = fut.await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_work_error_mapped_to_response() {
        let inner = service_fn(|(): ()| {
            future::ready(Err::<OutgoingResponse<Empty>, _>("work phase error"))
        });
        let service = CatchErrorsLayer::new(|_err: &'static str| {
            ResponseBuilder::new(StatusCode::INTERNAL_SERVER_ERROR).body(Empty)
        })
        .layer(inner);

        let fut = service.call(()).await.unwrap();
        let response = fut.await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_internal_server_error_helper() {
        let inner = service_fn(|(): ()| {
            future::ready(Err::<OutgoingResponse<Empty>, _>("oops".to_owned()))
        });
        let service = CatchErrorsLayer::internal_server_error().layer(inner);

        let fut = service.call(()).await.unwrap();
        let response = fut.await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
