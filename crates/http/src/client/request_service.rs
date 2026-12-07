//! Request service types for the client's layered request stack.
//!
//! The request service wraps the actual protocol send operation, allowing
//! middleware layers (concurrency limiting, timeouts, etc.) to intercept
//! every request uniformly — whether sent via [`Client::send`], a
//! [`Connection`] handle, or a [`MultiplexedConnection`].

#[cfg(feature = "http1")]
use std::rc::Weak;

use error_stack::Report;
use futures_util::future::LocalBoxFuture;
use rivio::net::socket::SocketMethods;
use rivio_service::Service;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::BoxBody;
use crate::request::OutgoingRequest;
use crate::response::IncomingResponse;

use crate::origin::Origin;

use super::connection::ConnectionInner;
use super::error::ClientError;

#[cfg(feature = "http1")]
use super::pool::Pool;

/// The request payload passed through the service stack.
///
/// Carries both the connection handle (protocol state) and the HTTP request.
/// Layers see this as an opaque request type — they don't inspect the
/// connection fields. The inner [`RawSendService`] dispatches to the
/// protocol-specific send function based on the `conn_inner` variant.
pub(crate) struct SendableRequest<S: SocketMethods> {
    pub(crate) conn_inner: ConnectionInner<S>,
    #[cfg(feature = "http1")]
    pub(crate) pool: Option<Weak<Pool<S>>>,
    #[cfg_attr(
        not(any(feature = "http1", feature = "cookie-store")),
        allow(dead_code)
    )]
    pub(crate) origin: Option<Origin>,
    pub(crate) request: OutgoingRequest<BoxBody<S>>,
}

/// The innermost service in the request stack: dispatches to protocol-level send.
///
/// This is a stateless unit struct. It receives a [`SendableRequest`] and calls
/// the appropriate `http1::send_request` or `http2::send_request` based on the
/// connection variant.
pub(crate) struct RawSendService;

impl<S: SocketMethods + 'static> Service<SendableRequest<S>> for RawSendService {
    type Response = IncomingResponse<IncomingBody<S>>;
    type Error = Report<ClientError>;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    #[allow(clippy::unused_async_trait_impl)]
    async fn call(&self, req: SendableRequest<S>) -> Result<Self::Future, Self::Error> {
        Ok(Box::pin(async move {
            let SendableRequest {
                conn_inner,
                #[cfg(feature = "http1")]
                pool,
                #[cfg(feature = "http1")]
                origin,
                #[cfg(not(feature = "http1"))]
                    origin: _,
                request,
            } = req;
            match conn_inner {
                #[cfg(feature = "http1")]
                ConnectionInner::Http1 { state, config } => {
                    super::http1::send_request(
                        &state,
                        &config,
                        request,
                        pool.as_ref(),
                        origin.as_ref(),
                    )
                    .await
                }
                #[cfg(feature = "http2")]
                ConnectionInner::Http2 { conn } => super::http2::send_request(conn, request).await,
            }
        }))
    }
}

/// The shared request service type used throughout the client.
///
/// This is the type-erased, Rc-backed service that [`Client`](super::Client), [`Connection`],
/// [`MultiplexedConnection`](super::MultiplexedConnection), and `ConnectorService` all hold a clone of.
pub(crate) type RequestService<S> = rivio_service::util::SharedService<
    SendableRequest<S>,
    IncomingResponse<IncomingBody<S>>,
    Report<ClientError>,
>;

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;
    use std::time::Duration;

    use rivio::time::{TimerMockMode, mock_timers};
    use rivio_service::{Service, ServiceBuilder};

    use crate::body::outgoing::Empty;
    use crate::client::connection::Connection;
    use crate::client::http1::Http1Config;
    use crate::codec::http1::state::Http1ConnState;
    use crate::method::Method;
    use crate::tests::utils::TestSocket;

    use super::*;

    fn http_response(status: u16) -> Vec<u8> {
        format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n").into_bytes()
    }

    fn make_request_service() -> RequestService<TestSocket> {
        rivio_service::util::SharedService::new(RawSendService)
    }

    fn make_layered_request_service<L>(layers: ServiceBuilder<L>) -> RequestService<TestSocket>
    where
        L: rivio_service::Layer<RawSendService>,
        L::Service: Service<
                SendableRequest<TestSocket>,
                Response = IncomingResponse<IncomingBody<TestSocket>>,
                Error = Report<ClientError>,
            > + 'static,
        <L::Service as Service<SendableRequest<TestSocket>>>::Future: 'static,
    {
        let layered = layers.service(RawSendService);
        rivio_service::util::SharedService::new(layered)
    }

    fn make_conn_with_service(
        socket: TestSocket,
        request_service: RequestService<TestSocket>,
    ) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        Connection::from_http1(state, Http1Config::default(), request_service)
    }

    /// A request sent through a Connection with `ConcurrencyLimitLayer::new(1)`
    /// succeeds when no other request is in flight.
    #[rivio::test(test = test_log::test)]
    async fn test_concurrency_limit_allows_single_request() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let svc = make_layered_request_service(ServiceBuilder::new().concurrency_limit(1));
        let mut conn = make_conn_with_service(socket, svc);

        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }

    /// The request service is shared via `Rc` — two `Connection` handles built from
    /// the same service share state (e.g., a `ConcurrencyLimit` semaphore).
    #[rivio::test(test = test_log::test)]
    async fn test_shared_service_between_connections() {
        let socket_a = TestSocket::new();
        socket_a.enqueue_recv(&http_response(200));
        let socket_b = TestSocket::new();
        socket_b.enqueue_recv(&http_response(200));

        let svc = make_request_service();
        let svc_clone = svc.clone();

        // Both connections use clones of the same service.
        let mut conn_a = make_conn_with_service(socket_a, svc);
        let mut conn_b = make_conn_with_service(socket_b, svc_clone);

        // Both sends succeed (verifying the shared service works from multiple connections).
        let resp_a = conn_a
            .request(Method::Get, "http://a.com/")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(resp_a.status(), 200);
        drop(resp_a);

        let resp_b = conn_b
            .request(Method::Get, "http://b.com/")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(resp_b.status(), 200);
    }

    /// A layer applied via `ServiceBuilder` actually intercepts requests.
    /// We use a counting wrapper to verify the layer's admission phase runs.
    #[rivio::test(test = test_log::test)]
    async fn test_request_layers_intercept_sends() {
        let counter = Rc::new(Cell::new(0u32));
        let counter_clone = counter.clone();

        // Use a MapRequest layer to observe that the layer stack is active.
        // MapRequest runs during admission and forwards to inner.
        let svc = {
            let layered = rivio_service::util::MapRequestService::new(
                RawSendService,
                move |req: SendableRequest<TestSocket>| {
                    counter_clone.set(counter_clone.get() + 1);
                    req
                },
            );
            rivio_service::util::SharedService::new(layered)
        };

        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));
        socket.enqueue_recv(&http_response(200));

        let mut conn = make_conn_with_service(socket, svc);

        conn.request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(counter.get(), 1, "layer should have been called once");

        conn.request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(counter.get(), 2, "layer should have been called twice");
    }

    /// `TimeoutLayer` fires when the server doesn't respond in time.
    #[rivio::test(test = test_log::test)]
    async fn test_timeout_layer_fires_on_slow_response() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let socket = TestSocket::new();
        // Don't enqueue any response — socket will block forever on recv.

        // TimeoutLayer wraps the error in timeout::Error<E>. Use map_error to
        // convert back to Report<ClientError> for the service type.
        let svc = {
            let inner = rivio_service::layer::TimeoutService::new(
                RawSendService,
                Duration::from_millis(10),
            );
            let mapped = rivio_service::util::MapErrorService::new(inner, |err| match err {
                rivio_service::layer::timeout::Error::Elapsed(_) => {
                    Report::new(ClientError::ConnectTimeout)
                }
                rivio_service::layer::timeout::Error::Inner(e) => e,
            });
            rivio_service::util::SharedService::new(mapped)
        };

        let mut conn = make_conn_with_service(socket, svc);

        let result = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await;
        // The error should originate from the timeout layer.
        assert!(result.is_err(), "request should fail due to timeout");
    }

    #[cfg(feature = "http2")]
    mod http2_service {
        use std::cell::Cell;
        use std::rc::Rc;
        use std::time::Duration;

        use loona_hpack::Encoder;
        use rivio_service::ServiceBuilder;

        use crate::body::outgoing::Empty;
        use crate::client::http2;
        use crate::client::multiplexed::MultiplexedConnection;
        use crate::codec::http2::frame::{FrameType, flags};
        use crate::method::Method;
        use crate::request::OutgoingRequest;
        use crate::request_builder::{RequestBuilder, extract_host, split_uri};
        use crate::server::Http2Config;
        use crate::tests::utils::TestSocket;
        use crate::version::Version;

        use super::*;

        fn make_h2_request(method: Method, uri: &str) -> OutgoingRequest<BoxBody<TestSocket>> {
            let (_authority, path) = split_uri(uri);
            let buffer = rivio::alloc_io_buffer(512);
            let mut builder = RequestBuilder::new(buffer, method, path, Version::H2);
            if let Some(host) = extract_host(uri) {
                builder.header("host", host.as_bytes());
            }
            builder.body(BoxBody::new(Empty))
        }

        #[allow(clippy::cast_possible_truncation)]
        fn build_frame(
            frame_type: FrameType,
            frame_flags: u8,
            stream_id: u32,
            payload: &[u8],
        ) -> Vec<u8> {
            let len = payload.len();
            let mut frame = Vec::with_capacity(9 + len);
            frame.push((len >> 16) as u8);
            frame.push((len >> 8) as u8);
            frame.push(len as u8);
            frame.push(frame_type as u8);
            frame.push(frame_flags);
            frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
            frame.extend_from_slice(payload);
            frame
        }

        fn encode_response_headers(status: u16) -> Vec<u8> {
            let mut encoder = Encoder::new();
            let mut buf = Vec::new();
            let status_str = status.to_string();
            let pairs: Vec<(&[u8], &[u8])> = vec![(b":status", status_str.as_bytes())];
            encoder.encode_into(pairs, &mut buf).unwrap();
            buf
        }

        /// `MultiplexedConnection::send` routes through the same shared request
        /// service — a counter layer proves it.
        #[rivio::test(test = test_log::test)]
        async fn test_multiplexed_send_routes_through_request_service() {
            let counter = Rc::new(Cell::new(0u32));
            let counter_clone = counter.clone();

            let svc = {
                let layered = rivio_service::util::MapRequestService::new(
                    RawSendService,
                    move |req: SendableRequest<TestSocket>| {
                        counter_clone.set(counter_clone.get() + 1);
                        req
                    },
                );
                rivio_service::util::SharedService::new(layered)
            };

            let socket = TestSocket::new();
            // Connection setup frames
            socket.enqueue_recv(&build_frame(FrameType::Settings, 0, 0, &[]));
            socket.enqueue_recv(&build_frame(FrameType::Settings, flags::ACK, 0, &[]));
            // Response on stream 1 (first client-initiated stream)
            let hpack_block = encode_response_headers(200);
            socket.enqueue_recv(&build_frame(
                FrameType::Headers,
                flags::END_HEADERS | flags::END_STREAM,
                1,
                &hpack_block,
            ));

            let conn = http2::dial(
                socket,
                Http2Config::default(),
                None::<Rc<crate::client::push::NoPush>>,
            )
            .await
            .unwrap();

            let mc = MultiplexedConnection::new(Rc::clone(&conn), 4, None, None, svc);

            let response = mc
                .do_send(make_h2_request(Method::Get, "https://example.com/"))
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(
                counter.get(),
                1,
                "layer must intercept MultiplexedConnection::send"
            );

            drop(response);
            drop(mc);
            drop(conn);
            // Allow driver task to run shutdown.
            let _guard = mock_timers(TimerMockMode::Instant);
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
        }

        /// `ConcurrencyLimitLayer` with limit=1 blocks a second concurrent send on
        /// a `MultiplexedConnection` until the first completes.
        #[rivio::test(test = test_log::test)]
        async fn test_concurrency_limit_blocks_second_request() {
            // Build a request service with concurrency limit of 1.
            let svc = make_layered_request_service(ServiceBuilder::new().concurrency_limit(1));

            let socket = TestSocket::new();
            socket.enqueue_recv(&build_frame(FrameType::Settings, 0, 0, &[]));
            socket.enqueue_recv(&build_frame(FrameType::Settings, flags::ACK, 0, &[]));
            // Only enqueue ONE response (stream 1). The second send will block
            // in the concurrency limit layer because the first hasn't completed.
            let hpack_block = encode_response_headers(200);
            socket.enqueue_recv(&build_frame(
                FrameType::Headers,
                flags::END_HEADERS | flags::END_STREAM,
                1,
                &hpack_block,
            ));

            let conn = http2::dial(
                socket,
                Http2Config::default(),
                None::<Rc<crate::client::push::NoPush>>,
            )
            .await
            .unwrap();

            let mc = MultiplexedConnection::new(Rc::clone(&conn), 4, None, None, svc);

            // First send: holds the concurrency permit through the work future.
            let first = mc
                .do_send(make_h2_request(Method::Get, "https://example.com/a"))
                .await
                .unwrap();
            assert_eq!(first.status(), 200);

            // Second send: should block in the ConcurrencyLimit admission phase
            // because the first response (BoundIncomingBody) still holds the permit
            // via the work future's guard. Use `now_or_never` to detect blocking.
            let second_fut = mc.do_send(make_h2_request(Method::Get, "https://example.com/b"));
            let second_result = futures_util::FutureExt::now_or_never(second_fut);
            assert!(
                second_result.is_none(),
                "second request must block while first is in flight"
            );

            // Drop the first response → releases the ConcurrencyLimit guard.
            drop(first);
            drop(mc);
            drop(conn);
            let _guard = mock_timers(TimerMockMode::Instant);
            let _ = rivio::time::Timer::new(Duration::ZERO).await;
        }
    }
}
