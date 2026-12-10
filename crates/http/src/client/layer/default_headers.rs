//! Inject default headers into every outgoing request.
//!
//! [`DefaultHeadersLayer`] wraps the inner service and inserts configured
//! headers before forwarding the request. Per-request headers take
//! precedence — a default is only injected when the request does not already
//! contain the corresponding header name.
//!
//! # Examples
//!
//! ```rust,no_run
//! use rivio_http::prelude::*;
//! use rivio_http::client::layer::DefaultHeadersLayer;
//! use rivio_http::headers::OwnedHeaders;
//!
//! #[rivio::main]
//! async fn main() {
//!     let mut defaults = OwnedHeaders::new();
//!     defaults.append("authorization", b"Bearer tok");
//!
//!     let client = Client::builder()
//!         .layer(DefaultHeadersLayer::new(defaults))
//!         .build();
//!
//!     let _response = client.request(Method::Get, "http://example.com/")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//! }
//! ```

use rivio::net::socket::SocketMethods;
use rivio_service::Service;
use rivio_service::layer::Layer;

use crate::client::request_service::SendableRequest;
use crate::headers::OwnedHeaders;

/// A layer that injects default headers into outgoing requests.
///
/// Headers configured in this layer are inserted only when the request does
/// not already contain the same header name. This lets per-request headers
/// take precedence over defaults.
///
/// # Examples
///
/// ```rust,no_run
/// use rivio_http::prelude::*;
/// use rivio_http::client::layer::DefaultHeadersLayer;
/// use rivio_http::headers::OwnedHeaders;
///
/// #[rivio::main]
/// async fn main() {
///     let mut defaults = OwnedHeaders::new();
///     defaults.append("x-request-id", b"default-id");
///
///     let client = Client::builder()
///         .layer(DefaultHeadersLayer::new(defaults))
///         .build();
///
///     // The layer injects x-request-id: default-id since the request lacks it.
///     let _response = client.request(Method::Get, "http://example.com/")
///         .send(Empty)
///         .await
///         .unwrap();
/// }
/// ```
#[derive(Debug, Clone)]
pub struct DefaultHeadersLayer {
    headers: OwnedHeaders,
}

impl DefaultHeadersLayer {
    /// Creates a new layer that injects the given headers as defaults.
    ///
    /// Each header in `headers` is inserted into outgoing requests only when
    /// the request does not already contain a header with the same name.
    pub fn new(headers: OwnedHeaders) -> Self {
        Self { headers }
    }
}

impl<S> Layer<S> for DefaultHeadersLayer {
    type Service = DefaultHeadersService<S>;

    fn layer(self, inner: S) -> Self::Service {
        DefaultHeadersService::new(inner, self.headers)
    }
}

/// A service that injects default headers before forwarding to the inner service.
///
/// Created by [`DefaultHeadersLayer`]. See its documentation for usage details.
#[derive(Debug, Clone)]
pub struct DefaultHeadersService<S> {
    inner: S,
    headers: OwnedHeaders,
}

impl<S> DefaultHeadersService<S> {
    /// Creates a new `DefaultHeadersService` wrapping the given service.
    pub fn new(inner: S, headers: OwnedHeaders) -> Self {
        Self { inner, headers }
    }
}

impl<S, Socket> Service<SendableRequest<Socket>> for DefaultHeadersService<S>
where
    Socket: SocketMethods + 'static,
    S: Service<SendableRequest<Socket>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    async fn call(&self, mut req: SendableRequest<Socket>) -> Result<Self::Future, Self::Error> {
        for (name, value) in self.headers.iter() {
            if !req.request.headers().contains_key(name) {
                req.request.append_header(name, value);
            }
        }
        self.inner.call(req).await
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use crate::body::outgoing::Empty;
    use crate::client::connection::Connection;
    use crate::client::http1::Http1Config;
    use crate::client::request_service::{RawSendService, RequestService, SendableRequest};
    use crate::codec::http1::state::Http1ConnState;
    use crate::headers::OwnedHeaders;
    use crate::method::Method;
    use crate::tests::utils::TestSocket;

    use super::*;

    fn http_response(status: u16) -> Vec<u8> {
        format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n").into_bytes()
    }

    fn make_conn_with_service(
        socket: TestSocket,
        request_service: RequestService<TestSocket>,
    ) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        Connection::from_http1(state, Http1Config::default(), request_service)
    }

    /// Default headers are injected when the request lacks them.
    #[rivio::test(test = test_log::test)]
    async fn test_injects_missing_header() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let mut defaults = OwnedHeaders::new();
        defaults.append("x-custom", b"default-value");

        let svc = rivio_service::util::SharedService::new(
            DefaultHeadersLayer::new(defaults).layer(RawSendService),
        );

        let mut conn = make_conn_with_service(socket.clone(), svc);
        let _resp = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        let sent = String::from_utf8_lossy(&socket.sent_bytes()).into_owned();
        assert!(
            sent.contains("x-custom: default-value"),
            "expected default header in sent data, got:\n{sent}"
        );
    }

    /// Per-request headers take precedence over defaults.
    #[rivio::test(test = test_log::test)]
    async fn test_per_request_header_takes_precedence() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let mut defaults = OwnedHeaders::new();
        defaults.append("x-custom", b"default-value");

        let svc = rivio_service::util::SharedService::new(
            DefaultHeadersLayer::new(defaults).layer(RawSendService),
        );

        let mut conn = make_conn_with_service(socket.clone(), svc);

        let mut req = conn.request(Method::Get, "http://example.com/");
        req.header("x-custom", b"user-value");
        let _resp = req.send(Empty).await.unwrap();

        let sent = String::from_utf8_lossy(&socket.sent_bytes()).into_owned();
        assert!(
            sent.contains("x-custom: user-value"),
            "expected user-provided header, got:\n{sent}"
        );
        assert!(
            !sent.contains("default-value"),
            "default must not appear when user provides the header, got:\n{sent}"
        );
    }

    /// Multiple default headers are injected simultaneously.
    #[rivio::test(test = test_log::test)]
    async fn test_injects_multiple_defaults() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let mut defaults = OwnedHeaders::new();
        defaults.append("x-first", b"one");
        defaults.append("x-second", b"two");

        let svc = rivio_service::util::SharedService::new(
            DefaultHeadersLayer::new(defaults).layer(RawSendService),
        );

        let mut conn = make_conn_with_service(socket.clone(), svc);
        let _resp = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        let sent = String::from_utf8_lossy(&socket.sent_bytes()).into_owned();
        assert!(
            sent.contains("x-first: one"),
            "expected x-first header, got:\n{sent}"
        );
        assert!(
            sent.contains("x-second: two"),
            "expected x-second header, got:\n{sent}"
        );
    }

    /// The layer correctly passes through to the inner service.
    #[rivio::test(test = test_log::test)]
    async fn test_delegates_to_inner_service() {
        let counter = Rc::new(Cell::new(0u32));
        let counter_clone = counter.clone();

        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let inner = rivio_service::util::MapRequestService::new(
            RawSendService,
            move |req: SendableRequest<TestSocket>| {
                counter_clone.set(counter_clone.get() + 1);
                req
            },
        );

        let svc = rivio_service::util::SharedService::new(
            DefaultHeadersLayer::new(OwnedHeaders::new()).layer(inner),
        );

        let mut conn = make_conn_with_service(socket, svc);
        let _resp = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        assert_eq!(counter.get(), 1, "inner service should have been called");
    }

    /// The built-in User-Agent default is injected when not set by the caller.
    #[rivio::test(test = test_log::test)]
    async fn test_builtin_user_agent_is_injected() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let mut defaults = OwnedHeaders::new();
        defaults.append(
            "user-agent",
            concat!("rivio-http-client ", env!("CARGO_PKG_VERSION")).as_bytes(),
        );

        let svc = rivio_service::util::SharedService::new(
            DefaultHeadersLayer::new(defaults).layer(RawSendService),
        );

        let mut conn = make_conn_with_service(socket.clone(), svc);
        let _resp = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        let sent = String::from_utf8_lossy(&socket.sent_bytes()).into_owned();
        let expected = concat!("user-agent: rivio-http-client ", env!("CARGO_PKG_VERSION"));
        assert!(
            sent.to_ascii_lowercase().contains(expected),
            "expected default User-Agent header, got:\n{sent}"
        );
    }

    /// A caller-provided User-Agent is not overwritten by the default.
    #[rivio::test(test = test_log::test)]
    async fn test_user_provided_user_agent_is_preserved() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let mut defaults = OwnedHeaders::new();
        defaults.append(
            "user-agent",
            concat!("rivio-http-client ", env!("CARGO_PKG_VERSION")).as_bytes(),
        );

        let svc = rivio_service::util::SharedService::new(
            DefaultHeadersLayer::new(defaults).layer(RawSendService),
        );

        let mut conn = make_conn_with_service(socket.clone(), svc);

        let mut req = conn.request(Method::Get, "http://example.com/");
        req.header("user-agent", b"custom-agent/1.0");
        let _resp = req.send(Empty).await.unwrap();

        let sent = String::from_utf8_lossy(&socket.sent_bytes()).into_owned();
        assert!(
            sent.contains("user-agent: custom-agent/1.0"),
            "expected custom User-Agent header, got:\n{sent}"
        );
        assert!(
            !sent.contains("rivio-http-client"),
            "default User-Agent must not appear when user provides one, got:\n{sent}"
        );
    }
}
