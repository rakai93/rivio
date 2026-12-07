//! A request router with dynamic dispatch.
//!
//! Routes are added via a builder pattern. Each route specifies an HTTP method,
//! a regex path pattern, and a service. The router tries routes in the order
//! they were added (first-added-first-matched).
//!
//! # Body Type Unification
//!
//! Routes may return different body types. The router unifies them via
//! [`BoxBody`] — one heap allocation per response, no nested `Either` types.
//! All route bodies must have an error type convertible into
//! `Report<rivio::Error>` (satisfied by all built-in body types).
//!
//! If a handler already returns [`BoxBody`], no double-boxing occurs at
//! runtime (though a thin forwarding indirection exists).
//!
//! # Example
//!
//! ```rust,no_run
//! use std::convert::Infallible;
//!
//! use rivio::prelude::*;
//! use rivio::uring::op::UsingBuf;
//! use rivio_http::body::incoming::IncomingBody;
//! use rivio_http::body::outgoing::Full;
//! use rivio_http::prelude::*;
//! use rivio_http::request::IncomingRequest;
//! use rivio_http::server::router::Router;
//! use rivio_service::service_fn;
//!
//! async fn index(
//!     _req: IncomingRequest<IncomingBody<impl SocketMethods>>,
//! ) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
//!     Ok(Response::ok(Full::from(b"Hello, World!".as_slice())))
//! }
//!
//! # async fn run(socket: impl SocketMethods) {
//! let router: Router<_> = Router::default()
//!     .route(Method::Get, "/", service_fn(index));
//!
//! serve_http1(socket, Http1Config::default(), router).await;
//! # }
//! ```

use std::convert::Infallible;
use std::fmt;
use std::future::Future;

use futures_util::future::LocalBoxFuture;
use regex::Regex;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::UsingBuf;
use rivio_service::Service;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::{BoxBody, Full, IntoBodyError, OutgoingBody};
use crate::method::Method;
use crate::request::{IncomingRequest, Request};
use crate::response::{OutgoingResponse, ResponseBuilder};
use crate::status::StatusCode;

mod route_chain;

pub use route_chain::RouterBody;

use route_chain::{DynRoute, RouteEntry};

/// Default fallback service that returns `404 Not Found`.
#[derive(Debug)]
pub struct Fallback404;

impl Service<IncomingRequest<()>> for Fallback404 {
    type Response = OutgoingResponse<Full<UsingBuf<&'static [u8]>>>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Self::Response, Infallible>>;

    #[allow(clippy::unused_async_trait_impl)]
    async fn call(&self, _request: IncomingRequest<()>) -> Result<Self::Future, Infallible> {
        let response =
            ResponseBuilder::new(StatusCode::NOT_FOUND).body(Full::from(b"Not Found".as_slice()));
        Ok(std::future::ready(Ok(response)))
    }
}

/// A request router with dynamic route dispatch.
///
/// Routes are added via [`route`](Router::route) and matched in insertion order.
/// When no route matches, the fallback service is called (defaults to 404).
///
/// The socket type `S` is fixed at router construction and determines which
/// connection types the router can serve.
pub struct Router<S: SocketMethods, F = Fallback404> {
    routes: Vec<Box<dyn DynRoute<S>>>,
    fallback: F,
}

impl<S: SocketMethods, F> fmt::Debug for Router<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Router")
            .field("routes", &self.routes.len())
            .finish_non_exhaustive()
    }
}

impl<S: SocketMethods> Default for Router<S, Fallback404> {
    fn default() -> Self {
        Self {
            routes: Vec::new(),
            fallback: Fallback404,
        }
    }
}

impl<S: SocketMethods, F> Router<S, F> {
    /// Adds a route to the router.
    ///
    /// The `pattern` is a regex that is auto-anchored (wrapped in `^...$`).
    /// The service must be infallible — use [`CatchErrorsLayer`](crate::server::CatchErrorsLayer)
    /// to wrap fallible services.
    ///
    /// Routes are matched in insertion order (first-added-first-matched).
    ///
    /// # Panics
    ///
    /// Panics if `pattern` is not a valid regex.
    #[must_use]
    pub fn route<Srv, B>(mut self, method: Method, pattern: &str, service: Srv) -> Self
    where
        Srv: Service<
                IncomingRequest<IncomingBody<S>>,
                Response = OutgoingResponse<B>,
                Error = Infallible,
            > + 'static,
        Srv::Future: Future<Output = Result<OutgoingResponse<B>, Infallible>> + 'static,
        B: OutgoingBody<S> + 'static,
        B::Error: IntoBodyError,
    {
        let regex = compile_pattern(pattern);
        self.routes.push(Box::new(RouteEntry {
            method,
            pattern: regex,
            service,
        }));
        self
    }

    /// Replaces the fallback service.
    ///
    /// The fallback is called when no route matches. It receives a
    /// `Request<()>` (headers only, no body).
    #[must_use]
    pub fn fallback<F2>(self, fallback: F2) -> Router<S, F2> {
        Router {
            routes: self.routes,
            fallback,
        }
    }
}

impl<S, F, BF> Service<IncomingRequest<IncomingBody<S>>> for Router<S, F>
where
    S: SocketMethods,
    F: Service<IncomingRequest<()>, Response = OutgoingResponse<BF>, Error = Infallible>,
    F::Future: Future<Output = Result<OutgoingResponse<BF>, Infallible>> + 'static,
    BF: OutgoingBody<S> + 'static,
    BF::Error: IntoBodyError,
{
    type Response = OutgoingResponse<RouterBody<S>>;
    type Error = Infallible;
    type Future = LocalBoxFuture<'static, Result<OutgoingResponse<RouterBody<S>>, Infallible>>;

    async fn call(
        &self,
        request: IncomingRequest<IncomingBody<S>>,
    ) -> Result<Self::Future, Infallible> {
        // Try routes in insertion order.
        for route in &self.routes {
            if route.matches(&request) {
                let future = route.dispatch(request).await;
                return Ok(future);
            }
        }

        // No route matched — invoke fallback.
        let (parts, _body) = request.into_parts();
        let fallback_req = Request::from_parts(parts, ());
        let future = self.fallback.call(fallback_req).await.unwrap();
        Ok(Box::pin(async move {
            let response = future.await.unwrap();
            Ok(response.map_body(BoxBody::new))
        }))
    }
}

/// Compiles a route pattern into an anchored regex.
fn compile_pattern(pattern: &str) -> Regex {
    let anchored = format!("^{pattern}$");
    Regex::new(&anchored).unwrap_or_else(|e| panic!("invalid route pattern '{pattern}': {e}"))
}

#[cfg(test)]
#[allow(clippy::large_futures)]
mod tests {
    use std::convert::Infallible;

    use rivio::memory::io_view::IoBufferView;
    use rivio::uring::op::UsingBuf;
    use rivio_service::{Service, service_fn};

    use crate::body::incoming::IncomingBody;
    use crate::body::outgoing::Full;
    use crate::method::Method;
    use crate::request::{IncomingRequest, Request};
    use crate::response::{OutgoingResponse, Response, ResponseBuilder};
    use crate::status::StatusCode;
    use crate::tests::utils::TestSocket;
    use crate::version::Version;

    use super::*;

    fn make_request(method: Method, path: &str) -> IncomingRequest<IncomingBody<TestSocket>> {
        let line = format!("{} {} HTTP/1.1\r\n\r\n", method.as_str(), path);
        let buf = IoBufferView::copy_from_slice(line.as_bytes());
        let uri_start = method.as_str().len() + 1;
        let uri_end = uri_start + path.len();
        Request::new(
            buf,
            method,
            uri_start..uri_end,
            Version::Http11,
            Vec::new(),
            IncomingBody::empty(),
        )
    }

    async fn hello(
        _req: IncomingRequest<IncomingBody<TestSocket>>,
    ) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
        Ok(Response::ok(Full::from(b"hello".as_slice())))
    }

    async fn world(
        _req: IncomingRequest<IncomingBody<TestSocket>>,
    ) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
        Ok(Response::ok(Full::from(b"world".as_slice())))
    }

    #[rivio::test(test = test_log::test)]
    async fn test_single_route_matches() {
        let router: Router<TestSocket> =
            Router::default().route(Method::Get, "/", service_fn(hello));

        let request = make_request(Method::Get, "/");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_single_route_no_match_returns_fallback() {
        let router: Router<TestSocket> =
            Router::default().route(Method::Get, "/", service_fn(hello));

        let request = make_request(Method::Get, "/other");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_method_mismatch() {
        let router: Router<TestSocket> =
            Router::default().route(Method::Get, "/", service_fn(hello));

        let request = make_request(Method::Post, "/");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_multiple_routes_first_added_wins() {
        let router: Router<TestSocket> = Router::default()
            .route(Method::Get, "/a", service_fn(hello))
            .route(Method::Get, "/b", service_fn(world));

        // First route matches
        let request = make_request(Method::Get, "/a");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // Second route matches
        let request = make_request(Method::Get, "/b");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // Neither matches
        let request = make_request(Method::Get, "/c");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_regex_pattern() {
        let router: Router<TestSocket> =
            Router::default().route(Method::Get, "/user/([0-9]+)", service_fn(hello));

        let request = make_request(Method::Get, "/user/42");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // Non-numeric doesn't match
        let request = make_request(Method::Get, "/user/abc");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_pattern_is_anchored() {
        let router: Router<TestSocket> =
            Router::default().route(Method::Get, "/exact", service_fn(hello));

        // Prefix should NOT match (anchored with ^...$)
        let request = make_request(Method::Get, "/exact/more");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_custom_fallback() {
        async fn custom_fallback(
            _req: IncomingRequest<()>,
        ) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
            Ok(
                ResponseBuilder::new(StatusCode::IM_A_TEAPOT)
                    .body(Full::from(b"teapot".as_slice())),
            )
        }

        let router: Router<TestSocket, _> = Router::default()
            .route(Method::Get, "/", service_fn(hello))
            .fallback(service_fn(custom_fallback));

        let request = make_request(Method::Get, "/no-match");
        let future = router.call(request).await.unwrap();
        let response = future.await.unwrap();
        assert_eq!(response.status(), StatusCode::IM_A_TEAPOT);
    }

    #[test_log::test]
    #[should_panic(expected = "invalid route pattern")]
    fn test_invalid_pattern_panics() {
        let _ = Router::<TestSocket>::default().route(Method::Get, "[invalid", service_fn(hello));
    }
}
