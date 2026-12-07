//! Native HTTP client built on rivio's `io_uring` runtime.
//!
//! This module provides [`Client`] for sending HTTP requests with zero-copy I/O.
//! The client wraps a connection-factory [`Service`]
//! internally, allowing middleware layers (timeout, retry, rate limiting) to be
//! composed via [`ClientBuilder::layer`].
//!
//! # Simple request
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::prelude::Method;
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::new();
//!     let response = client.request(Method::Get, "http://example.com/")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//!     println!("status: {}", response.status());
//! }
//! ```
//!
//! # Connection reuse
//!
//! Use [`Client::connection`] to acquire a handle for sequential request-response
//! cycles on the same connection, or [`Client::multiplexed_connection`] for
//! concurrent HTTP/2 streams.
//!
//! ```no_run
//! use rivio_http::prelude::*;
//! use rivio_http::prelude::Method;
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::builder()
//!         .pool(PoolConfig::default())
//!         .build();
//!
//!     let mut conn = client.connection("http://example.com/").await.unwrap();
//!     let resp = conn.request(Method::Get, "http://example.com/a").send(Empty).await.unwrap();
//!     drop(resp); // release borrow
//!     let resp = conn.request(Method::Get, "http://example.com/b").send(Empty).await.unwrap();
//! }
//! ```
//!
//! # Adding middleware
//!
//! Use [`ClientBuilder::layer`] to compose request-level service layers, or
//! [`ClientBuilder::connect_layer`] for connection-establishment layers.
//!
//! Request layers wrap every send operation — they apply uniformly whether
//! the request is sent via [`Client::send`], a [`Connection`] handle, or a
//! [`MultiplexedConnection`]. Common uses: concurrency limiting, per-request
//! timeouts.
//!
//! Connect layers wrap the connection factory (DNS + TCP + TLS + ALPN) and
//! only run when establishing a new connection. Common uses: connect
//! timeouts, connect retries.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use rivio_http::prelude::*;
//! use rivio_service::layer::ConcurrencyLimitLayer;
//! use rivio_http::prelude::Method;
//!
//! #[rivio::main]
//! async fn main() {
//!     let mut builder = Client::builder()
//!         // Request layer: limit in-flight requests across all connections.
//!         .layer(ConcurrencyLimitLayer::new(50));
//!     // Connect timeout: abort slow connection attempts.
//!     builder.connect_timeout(Duration::from_secs(5));
//!     builder.pool(PoolConfig::default());
//!     let client = builder.build();
//!
//!     let response = client.request(Method::Get, "http://example.com/")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//! }
//! ```

use std::convert::Infallible;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::time::Duration;

#[cfg(not(feature = "http2"))]
use std::marker::PhantomData;
#[cfg(feature = "tls")]
use std::sync::Arc;

use error_stack::{Report, ResultExt};
use futures_util::StreamExt;
use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::uring::AnySocketAddr;
use rivio_dns::DnsResolver;
use rivio_service::util::BoxService;
use rivio_service::{Layer, Service, ServiceBuilder};

pub mod connection;
pub mod error;
#[cfg(feature = "http1")]
pub mod http1;
#[cfg(feature = "http2")]
pub(crate) mod http2;
pub mod layer;
#[cfg(feature = "tls")]
pub(crate) mod maybe_tls_stream;
#[cfg(feature = "http2")]
pub mod multiplexed;
pub mod pool;
#[cfg(feature = "proxy")]
pub mod proxy;
pub mod push;
pub mod redirect;
pub(crate) mod request_service;
pub(crate) mod request_types;
pub mod tls_policy;

pub use connection::{Connection, Protocol};
pub use error::ClientError;
pub use layer::DefaultHeadersLayer;
#[cfg(feature = "http2")]
pub use multiplexed::MultiplexedConnection;
pub use pool::PoolConfig;
#[cfg(feature = "proxy")]
pub use proxy::ProxyConfig;
#[cfg(feature = "http2")]
pub use push::PushedResponse;
pub use redirect::RedirectPolicy;
pub use tls_policy::{DefaultTlsPolicy, NoTls, TlsPolicy};

#[cfg(feature = "http1")]
pub use http1::Http1Config;
#[cfg(feature = "http1")]
pub use http1::upgrade::Upgraded;
#[cfg(feature = "tls")]
pub use maybe_tls_stream::MaybeTlsStream;
#[cfg(feature = "tls")]
pub use tls_policy::{ForceTls, HasTlsConfig, MaybeTls};

use crate::body::incoming::IncomingBody;
use crate::client::request_types::ClientRequest;
use crate::method::Method;
use crate::origin::Origin;
use crate::request_builder::{RequestBuilder, extract_host, split_uri};
use crate::version::Version;

/// An HTTP client for sending requests.
///
/// The client manages a connection pool and a connection-factory service.
/// Use [`Client::request`] (or convenience methods like [`Client::get`]) for
/// one-shot requests where the pool handles connection lifecycle, or
/// [`Client::connection`] for explicit sequential management.
///
/// # Examples
///
/// Simple GET request:
///
/// ```no_run
/// use rivio_http::prelude::*;
///
/// #[rivio::main]
/// async fn main() {
///     let client = Client::new();
///     let response = client.get("http://example.com/")
///         .send(Empty)
///         .await
///         .unwrap();
///     println!("Status: {}", response.status());
/// }
/// ```
///
/// Client with connection pooling and custom layers:
///
/// ```no_run
/// use rivio_http::prelude::*;
/// use rivio_service::layer::ConcurrencyLimitLayer;
///
/// #[rivio::main]
/// async fn main() {
///     let client = Client::builder()
///         .layer(ConcurrencyLimitLayer::new(50))
///         .pool(PoolConfig::default())
///         .build();
///
///     let response = client.get("http://example.com/")
///         .send(Empty)
///         .await
///         .unwrap();
/// }
/// ```
///
/// Type parameters:
/// - `S`: socket type (default: determined by [`DefaultTlsPolicy`])
pub struct Client<S: SocketMethods = <DefaultTlsPolicy as TlsPolicy>::Socket> {
    connector: BoxService<Origin, Connection<S>, Report<ClientError>>,
    redirect_policy: redirect::RedirectPolicy,
}

impl<S: SocketMethods> fmt::Debug for Client<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Client {
    /// Creates a client with default configuration.
    ///
    /// Uses [`AsyncResolver`](rivio_dns::AsyncResolver) for DNS and automatic
    /// TLS for `https://` URIs.
    pub fn new() -> Self {
        ClientBuilder::new().build()
    }

    /// Returns a [`ClientBuilder`] for configuring a new client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }
}

impl Default for Client {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: SocketMethods> Client<S> {
    /// Creates a `Client` from a pre-built connector service.
    ///
    /// Allows tests to inject a mock connector without going through
    /// `ClientBuilder` (which requires a real resolver and TLS policy).
    #[cfg(test)]
    pub(crate) fn from_connector(
        connector: BoxService<Origin, Connection<S>, Report<ClientError>>,
    ) -> Self {
        Self {
            connector,
            redirect_policy: redirect::RedirectPolicy::default(),
        }
    }

    /// Like [`from_connector`](Self::from_connector) but with a custom redirect policy.
    #[cfg(test)]
    pub(crate) fn from_connector_with_redirect_policy(
        connector: BoxService<Origin, Connection<S>, Report<ClientError>>,
        redirect_policy: redirect::RedirectPolicy,
    ) -> Self {
        Self {
            connector,
            redirect_policy,
        }
    }

    /// Creates a request builder for the given method and absolute URI.
    ///
    /// Returns a [`ClientRequest`] that writes headers directly into a
    /// pre-allocated buffer. Call [`.header(name, value)`](ClientRequest::header)
    /// to append headers, then [`.send(body)`](ClientRequest::send) to resolve
    /// a connection and dispatch the request.
    ///
    /// At send time, the client resolves a connection from the pool (or
    /// establishes a new one) based on the URI's scheme, host, and port.
    /// The connection is returned to the pool when the response body is
    /// dropped.
    ///
    /// # URI handling
    ///
    /// The URI must be absolute (e.g. `http://example.com/path`). The `Host`
    /// header is injected automatically from the URI's authority component.
    ///
    /// Use [`header`](ClientRequest::header) to append additional headers,
    /// then [`send`](ClientRequest::send) to finalize and dispatch the request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidUri`] (via [`ClientRequest::send`]) if
    /// the URI cannot be parsed.
    ///
    /// # Panics
    ///
    /// Panics if `uri` is not absolute (has no scheme). Use a full URI like
    /// `"http://host/path"`, not a relative path.
    pub fn request<'a>(&'a self, method: Method, uri: &'a str) -> ClientRequest<'a, S> {
        let (authority, path) = split_uri(uri);
        assert!(
            !authority.is_empty(),
            "uri must be absolute (include scheme://host)"
        );

        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, Version::Http11);

        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }

        ClientRequest::new(self, uri, builder)
    }

    /// Shorthand for `self.request(Method::Get, uri)`.
    pub fn get<'a>(&'a self, uri: &'a str) -> ClientRequest<'a, S> {
        self.request(Method::Get, uri)
    }

    /// Shorthand for `self.request(Method::Post, uri)`.
    pub fn post<'a>(&'a self, uri: &'a str) -> ClientRequest<'a, S> {
        self.request(Method::Post, uri)
    }

    /// Shorthand for `self.request(Method::Put, uri)`.
    pub fn put<'a>(&'a self, uri: &'a str) -> ClientRequest<'a, S> {
        self.request(Method::Put, uri)
    }

    /// Shorthand for `self.request(Method::Delete, uri)`.
    pub fn delete<'a>(&'a self, uri: &'a str) -> ClientRequest<'a, S> {
        self.request(Method::Delete, uri)
    }

    /// Shorthand for `self.request(Method::Head, uri)`.
    pub fn head<'a>(&'a self, uri: &'a str) -> ClientRequest<'a, S> {
        self.request(Method::Head, uri)
    }

    /// Acquires a connection to the given URI.
    ///
    /// If a pool is configured, checks for an existing reusable connection
    /// first. Otherwise (or if the pool is empty), establishes a new connection
    /// via the connector service.
    ///
    /// For HTTP/1.1: returns an exclusive connection to the origin.
    /// For HTTP/2: returns a handle to a shared multiplexer (each `send`
    /// allocates a new stream).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if DNS resolution, TCP connection, or TLS
    /// handshake fails.
    pub async fn connection(&self, uri: &str) -> Result<Connection<S>, Report<ClientError>> {
        let origin: Origin = uri
            .parse()
            .map_err(|_| Report::new(ClientError::InvalidUri))?;
        self.connection_for_origin(&origin).await
    }

    /// Acquires a concurrent HTTP/2 connection allowing up to `num_streams`
    /// parallel requests.
    ///
    /// Returns an error if the connection negotiates HTTP/1.1 (HTTP/2 is
    /// required for multiplexing).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if connection fails or HTTP/2 is not negotiated.
    #[cfg(feature = "http2")]
    pub async fn multiplexed_connection(
        &self,
        num_streams: u32,
        uri: &str,
    ) -> Result<MultiplexedConnection<S>, Report<ClientError>> {
        let origin: Origin = uri
            .parse()
            .map_err(|_| Report::new(ClientError::InvalidUri))?;
        let conn = self.connection_for_origin(&origin).await?;

        let (conn, pool, pool_key, request_service) = match conn.try_into_mux() {
            Ok(parts) => parts,
            Err(_conn) => {
                // HTTP/1 fallback: the connection is dropped on the
                // match arm exit so its `Drop` impl runs and
                // `try_checkin_h1` returns the state to the pool
                // instead of leaking the socket.
                return Err(Report::new(ClientError::Http2Required));
            }
        };

        if conn.available_capacity() < num_streams {
            // The connection can't satisfy the user's concurrency request.
            // `try_into_mux` already decremented; signal shutdown if no
            // other holders remain.
            if conn.user_handle_count() == 0 {
                conn.signal_shutdown();
            }
            return Err(Report::new(ClientError::InsufficientCapacity));
        }

        Ok(MultiplexedConnection::new(
            conn,
            num_streams,
            pool,
            pool_key,
            request_service,
        ))
    }

    /// Internal: acquires a connection for the given origin via the connector
    /// service (which includes pooling if configured).
    async fn connection_for_origin(
        &self,
        origin: &Origin,
    ) -> Result<Connection<S>, Report<ClientError>> {
        let conn_fut = self.connector.call(origin.clone()).await?;
        conn_fut.await
    }

    /// Returns a reference to the configured redirect policy.
    pub(crate) fn redirect_policy(&self) -> &redirect::RedirectPolicy {
        &self.redirect_policy
    }
}

/// Builder for configuring a [`Client`].
///
/// Obtained via [`Client::builder()`]. Provides setter methods for client
/// options and finishes with [`build`](ClientBuilder::build).
///
/// # Examples
///
/// ```no_run
/// use std::time::Duration;
///
/// use rivio_http::prelude::*;
/// use rivio_http::client::RedirectPolicy;
///
/// #[rivio::main]
/// async fn main() {
///     let mut builder = Client::builder();
///     builder.connect_timeout(Duration::from_secs(5));
///     builder.pool(PoolConfig::default());
///     builder.redirect(RedirectPolicy::new().max_redirects(5));
///     let client = builder.build();
/// }
/// ```
///
/// # Service layers
///
/// The builder supports two independent layer stacks:
///
/// * **Request layers** ([`layer`](Self::layer)): wrap every request's send
///   operation. Use these for per-request concurrency limits, timeouts, or
///   custom middleware. They apply uniformly across [`Client::request`],
///   [`Connection::request`], and [`MultiplexedConnection::request`].
///
/// * **Connect layers** ([`connect_layer`](Self::connect_layer)): wrap
///   connection establishment (DNS + TCP + TLS + ALPN). Use these for
///   connect retries, connect timeouts, or rate-limiting new connections.
#[derive(Debug)]
pub struct ClientBuilder<
    R = rivio_dns::AsyncResolver,
    P = DefaultTlsPolicy,
    CL = rivio_service::layer::Identity,
    RL = rivio_service::layer::Identity,
    PS = push::NoPush,
> {
    resolver: Option<R>,
    tls_policy: Option<P>,
    #[cfg(feature = "http1")]
    http1: Option<Http1Config>,
    connect_timeout: Option<Duration>,
    pool_config: Option<pool::PoolConfig>,
    connect_layers: Option<ServiceBuilder<CL>>,
    request_layers: Option<ServiceBuilder<RL>>,
    push_service: Option<PS>,
    redirect_policy: Option<redirect::RedirectPolicy>,
    #[cfg(feature = "proxy")]
    proxy_config: Option<proxy::ProxyConfig>,
}

impl ClientBuilder {
    fn new() -> Self {
        Self {
            resolver: Some(rivio_dns::AsyncResolver::new()),
            tls_policy: Some(DefaultTlsPolicy::default()),
            #[cfg(feature = "http1")]
            http1: Some(Http1Config::default()),
            connect_timeout: None,
            pool_config: None,
            connect_layers: Some(ServiceBuilder::new()),
            request_layers: Some(ServiceBuilder::new()),
            push_service: None,
            redirect_policy: None,
            #[cfg(feature = "proxy")]
            proxy_config: None,
        }
    }
}

impl<R: DnsResolver, P: TlsPolicy, CL, RL, PS> ClientBuilder<R, P, CL, RL, PS> {
    /// Sets the maximum allowed response header size in bytes.
    ///
    /// Responses with headers exceeding this limit cause [`ClientError::HeaderTooLarge`].
    /// Defaults to 64 KiB.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed by
    /// [`build`](Self::build), [`with_resolver`](Self::with_resolver),
    /// [`layer`](Self::layer), or [`https_only`](Self::https_only).
    #[cfg(feature = "http1")]
    pub fn http1_max_header_size(&mut self, size: usize) -> &mut Self {
        self.http1
            .as_mut()
            .expect("builder consumed by build()")
            .max_header_size = size;
        self
    }

    /// Sets the maximum number of response headers to parse.
    ///
    /// Responses with more headers than this limit are rejected.
    /// Defaults to 128.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed.
    #[cfg(feature = "http1")]
    pub fn http1_max_header_count(&mut self, count: usize) -> &mut Self {
        self.http1
            .as_mut()
            .expect("builder consumed by build()")
            .max_header_count = count;
        self
    }

    /// Enables or disables HTTP/1.1 keep-alive.
    ///
    /// When enabled (the default), the client sends `Connection: keep-alive`
    /// on requests. Connection reuse requires a connection pool.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed.
    #[cfg(feature = "http1")]
    pub fn http1_keep_alive(&mut self, enabled: bool) -> &mut Self {
        self.http1
            .as_mut()
            .expect("builder consumed by build()")
            .keep_alive = enabled;
        self
    }

    /// Sets how long to wait for a `100 Continue` response before sending the
    /// body anyway.
    ///
    /// Only relevant when the request carries the `Expect: 100-continue`
    /// header. Per RFC 9110 §10.1.1, the client SHOULD send the body after a
    /// reasonable timeout. Defaults to 1 second.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed.
    #[cfg(feature = "http1")]
    pub fn http1_expect_continue_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.http1
            .as_mut()
            .expect("builder consumed by build()")
            .expect_continue_timeout = timeout;
        self
    }

    /// Sets the TCP connection timeout.
    ///
    /// If not set, connections use the operating system's default timeout.
    pub fn connect_timeout(&mut self, duration: Duration) -> &mut Self {
        self.connect_timeout = Some(duration);
        self
    }

    /// Enables connection pooling with the given configuration.
    ///
    /// When enabled, idle HTTP/1.1 connections are reused and HTTP/2
    /// connections are multiplexed across requests to the same origin.
    pub fn pool(&mut self, config: pool::PoolConfig) -> &mut Self {
        self.pool_config = Some(config);
        self
    }

    /// Configures the redirect policy for the client.
    ///
    /// When set, [`ClientRequest::send`](request_types::ClientRequest) and
    /// [`ClientRequest::send_with_retry`](request_types::ClientRequest)
    /// automatically follow HTTP redirects according to this policy.
    ///
    /// By default, the client uses [`RedirectPolicy::default()`] which follows
    /// up to 10 redirects. Use this method to customize the behavior or pass
    /// a policy with `max_redirects(0)` to disable redirect following.
    ///
    /// Note: redirect following only applies to `Client::request().send()`.
    /// Requests sent via [`Client::connection`] do not follow redirects since
    /// they operate on a fixed connection.
    pub fn redirect(&mut self, policy: redirect::RedirectPolicy) -> &mut Self {
        self.redirect_policy = Some(policy);
        self
    }

    /// Configures an HTTP proxy for outgoing connections.
    ///
    /// HTTPS requests are routed through the proxy using the CONNECT method
    /// to establish a tunnel. The TLS handshake is performed over the tunnel
    /// (SNI is set to the target host, not the proxy).
    ///
    /// Use [`ProxyConfig::from_env()`] to read proxy settings from environment
    /// variables (`HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY`).
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// use rivio_http::prelude::*;
    /// use rivio_http::client::proxy::ProxyConfig;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let mut builder = Client::builder();
    ///     builder.proxy(ProxyConfig::https("http://proxy:8080").unwrap());
    ///     let client = builder.build();
    /// }
    /// ```
    #[cfg(feature = "proxy")]
    pub fn proxy(&mut self, config: proxy::ProxyConfig) -> &mut Self {
        self.proxy_config = Some(config);
        self
    }

    /// Replaces the DNS resolver.
    pub fn with_resolver<R2: DnsResolver>(self, resolver: R2) -> ClientBuilder<R2, P, CL, RL, PS> {
        ClientBuilder {
            resolver: Some(resolver),
            tls_policy: self.tls_policy,
            #[cfg(feature = "http1")]
            http1: self.http1,
            connect_timeout: self.connect_timeout,
            pool_config: self.pool_config,
            connect_layers: self.connect_layers,
            request_layers: self.request_layers,
            push_service: self.push_service,
            redirect_policy: self.redirect_policy,
            #[cfg(feature = "proxy")]
            proxy_config: self.proxy_config,
        }
    }

    /// Adds a service layer to the client's connection factory.
    ///
    /// Layers wrap the connector (DNS + TCP + TLS + ALPN) and can add
    /// connect retry, connect timeout, or custom behavior.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed by
    /// [`build`](Self::build).
    pub fn connect_layer<T>(
        mut self,
        layer: T,
    ) -> ClientBuilder<R, P, rivio_service::layer::Stack<CL, T>, RL, PS> {
        let layers = self
            .connect_layers
            .take()
            .expect("builder consumed by build()")
            .layer(layer);
        ClientBuilder {
            resolver: self.resolver,
            tls_policy: self.tls_policy,
            #[cfg(feature = "http1")]
            http1: self.http1,
            connect_timeout: self.connect_timeout,
            pool_config: self.pool_config,
            connect_layers: Some(layers),
            request_layers: self.request_layers,
            push_service: self.push_service,
            redirect_policy: self.redirect_policy,
            #[cfg(feature = "proxy")]
            proxy_config: self.proxy_config,
        }
    }

    /// Adds a service layer to the client's request service.
    ///
    /// Layers wrap the request lifecycle (the protocol send operation) and
    /// can add concurrency limiting, per-request timeouts, or custom behavior.
    /// These layers apply uniformly to all requests — whether sent via
    /// [`Client::send`], a [`Connection`] handle, or a
    /// [`MultiplexedConnection`].
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed by
    /// [`build`](Self::build).
    pub fn layer<T>(
        mut self,
        layer: T,
    ) -> ClientBuilder<R, P, CL, rivio_service::layer::Stack<RL, T>, PS> {
        let layers = self
            .request_layers
            .take()
            .expect("builder consumed by build()")
            .layer(layer);
        ClientBuilder {
            resolver: self.resolver,
            tls_policy: self.tls_policy,
            #[cfg(feature = "http1")]
            http1: self.http1,
            connect_timeout: self.connect_timeout,
            pool_config: self.pool_config,
            connect_layers: self.connect_layers,
            request_layers: Some(layers),
            push_service: self.push_service,
            redirect_policy: self.redirect_policy,
            #[cfg(feature = "proxy")]
            proxy_config: self.proxy_config,
        }
    }
}

/// HTTP/2 push configuration (available when `http2` feature is enabled).
#[cfg(feature = "http2")]
impl<R: DnsResolver, P: TlsPolicy, CL, RL, PS> ClientBuilder<R, P, CL, RL, PS> {
    /// Registers a service to handle server-pushed responses.
    ///
    /// During admission (`service.call(pushed).await`), the service can
    /// inspect [`pushed.request()`](push::PushedResponse::request) and
    /// decide whether to accept the push. The returned Future is spawned
    /// to process the response body.
    ///
    /// Dropping [`PushedResponse`] without calling
    /// [`into_response()`](push::PushedResponse::into_response) sends
    /// `RST_STREAM(CANCEL)` — use this for eager rejection.
    ///
    /// If not called, the client advertises `ENABLE_PUSH=0` in SETTINGS
    /// and rejects all pushes.
    pub fn on_push<PS2>(self, push_service: PS2) -> ClientBuilder<R, P, CL, RL, PS2> {
        ClientBuilder {
            resolver: self.resolver,
            tls_policy: self.tls_policy,
            #[cfg(feature = "http1")]
            http1: self.http1,
            connect_timeout: self.connect_timeout,
            pool_config: self.pool_config,
            connect_layers: self.connect_layers,
            request_layers: self.request_layers,
            push_service: Some(push_service),
            redirect_policy: self.redirect_policy,
            #[cfg(feature = "proxy")]
            proxy_config: self.proxy_config,
        }
    }
}

#[allow(private_bounds)] // ConnectorService is crate-private; callers infer CL/RL via .layer()
impl<R, P, CL, RL, PS> ClientBuilder<R, P, CL, RL, PS>
where
    R: DnsResolver + 'static,
    P: TlsPolicy + 'static,
    PS: Service<push::PushedResponse<P::Socket>, Response = (), Error = Infallible> + 'static,
    PS::Future: 'static,
    CL: Layer<ConnectorService<R, P, PS>>,
    CL::Service:
        Service<Origin, Response = Connection<P::Socket>, Error = Report<ClientError>> + 'static,
    <CL::Service as Service<Origin>>::Future: 'static,
    RL: Layer<request_service::RawSendService>,
    RL::Service: Service<
            request_service::SendableRequest<P::Socket>,
            Response = crate::response::IncomingResponse<IncomingBody<P::Socket>>,
            Error = Report<ClientError>,
        > + 'static,
    <RL::Service as Service<request_service::SendableRequest<P::Socket>>>::Future: 'static,
{
    /// Builds the configured [`Client`].
    ///
    /// Creates the connection factory, applies all layers, and boxes the
    /// result for type erasure.
    ///
    /// # Panics
    ///
    /// Panics if called more than once on the same builder, or after
    /// [`with_resolver`](Self::with_resolver) / [`layer`](Self::layer) /
    /// [`https_only`](Self::https_only) have transferred the builder state.
    /// Framework bug: indicates the builder was reused after consumption.
    pub fn build(&mut self) -> Client<P::Socket> {
        let connect_layers = self
            .connect_layers
            .take()
            .expect("builder consumed by build()");
        let request_layers = self
            .request_layers
            .take()
            .expect("builder consumed by build()");
        #[cfg(feature = "http1")]
        let http1_config = self.http1.clone().expect("builder consumed by build()");

        // Build request service: user layers around RawSendService, then
        // default-headers layer on the outside to inject built-in defaults.
        let user_layered = request_layers.service(request_service::RawSendService);
        let mut default_headers = crate::headers::OwnedHeaders::new();
        default_headers.append(
            "user-agent",
            concat!("rivio-http-client ", env!("CARGO_PKG_VERSION")).as_bytes(),
        );
        let layered_request = layer::DefaultHeadersService::new(user_layered, default_headers);
        let request_svc: request_service::RequestService<P::Socket> =
            rivio_service::util::SharedService::new(layered_request);

        // Build connector service (holds request_service clone for new connections)
        let service = ConnectorService {
            shared: Rc::new(ConnectorShared {
                resolver: self.resolver.take().expect("builder consumed by build()"),
                tls_policy: self.tls_policy.take().expect("builder consumed by build()"),
                #[cfg(feature = "http1")]
                http1: self.http1.take().expect("builder consumed by build()"),
                #[cfg(feature = "http2")]
                http2: crate::codec::http2::connection::Http2Config::default(),
                #[cfg(feature = "http2")]
                push_service: self.push_service.take().map(Rc::new),
                #[cfg(not(feature = "http2"))]
                _push: PhantomData,
                connect_timeout: self.connect_timeout.take(),
                request_service: request_svc.clone(),
                #[cfg(feature = "proxy")]
                proxy_config: self.proxy_config.take(),
            }),
        };

        // Apply user connect layers
        let layered_connector = connect_layers.service(service);

        // Wrap with pool if configured (outermost — pool bypasses connect layers on hit)
        let final_connector = if let Some(config) = self.pool_config.take() {
            BoxService::new(pool::service::PoolService::new(
                rivio_service::util::SharedService::new(layered_connector),
                Rc::new(pool::Pool::new(config)),
                #[cfg(feature = "http1")]
                http1_config,
                request_svc,
            ))
        } else {
            BoxService::new(layered_connector)
        };

        Client {
            connector: final_connector,
            redirect_policy: self.redirect_policy.take().unwrap_or_default(),
        }
    }
}

/// TLS configuration methods (available when the policy supports it).
#[cfg(feature = "tls")]
impl<R: DnsResolver, P: HasTlsConfig, CL, RL, PS> ClientBuilder<R, P, CL, RL, PS> {
    /// Sets a custom TLS client configuration.
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed.
    pub fn tls_config(&mut self, config: Arc<rivio_ktls::rustls::ClientConfig>) -> &mut Self {
        self.tls_policy
            .as_mut()
            .expect("builder consumed by build()")
            .set_tls_config(config);
        self
    }
}

/// Transition from [`MaybeTls`] to [`ForceTls`] policy.
#[cfg(feature = "tls")]
impl<R: DnsResolver, CL, RL, PS> ClientBuilder<R, MaybeTls, CL, RL, PS> {
    /// Forces all connections to use TLS regardless of URI scheme.
    ///
    /// Preserves any custom TLS configuration previously set via
    /// [`tls_config`](ClientBuilder::tls_config).
    ///
    /// # Panics
    ///
    /// Framework bug: panics if called after the builder has been consumed by
    /// [`build`](ClientBuilder::build).
    pub fn https_only(mut self) -> ClientBuilder<R, ForceTls, CL, RL, PS> {
        let tls_policy = self.tls_policy.take().expect("builder consumed by build()");
        ClientBuilder {
            resolver: self.resolver,
            tls_policy: Some(ForceTls::from_config(tls_policy.tls_config().clone())),
            #[cfg(feature = "http1")]
            http1: self.http1,
            connect_timeout: self.connect_timeout,
            pool_config: self.pool_config,
            connect_layers: self.connect_layers,
            request_layers: self.request_layers,
            push_service: self.push_service,
            redirect_policy: self.redirect_policy,
            #[cfg(feature = "proxy")]
            proxy_config: self.proxy_config,
        }
    }
}

/// The connection factory service: DNS → TCP → TLS → ALPN → Connection.
pub(crate) struct ConnectorService<
    R = rivio_dns::AsyncResolver,
    P: TlsPolicy = DefaultTlsPolicy,
    PS = push::NoPush,
> {
    shared: Rc<ConnectorShared<R, P, PS>>,
}

struct ConnectorShared<R, P: TlsPolicy = DefaultTlsPolicy, PS = push::NoPush> {
    resolver: R,
    tls_policy: P,
    #[cfg(feature = "http1")]
    http1: Http1Config,
    #[cfg(feature = "http2")]
    http2: crate::codec::http2::connection::Http2Config,
    #[cfg(feature = "http2")]
    push_service: Option<Rc<PS>>,
    #[cfg(not(feature = "http2"))]
    _push: PhantomData<PS>,
    connect_timeout: Option<Duration>,
    request_service: request_service::RequestService<P::Socket>,
    #[cfg(feature = "proxy")]
    proxy_config: Option<proxy::ProxyConfig>,
}

impl<R: DnsResolver + 'static, P: TlsPolicy + 'static, PS: 'static> Service<Origin>
    for ConnectorService<R, P, PS>
where
    PS: Service<push::PushedResponse<P::Socket>, Response = (), Error = Infallible>,
    PS::Future: 'static,
{
    type Response = Connection<P::Socket>;
    type Error = Report<ClientError>;
    type Future =
        futures_util::future::LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    #[allow(clippy::unused_async_trait_impl)]
    async fn call(&self, origin: Origin) -> Result<Self::Future, Self::Error> {
        let shared = self.shared.clone();
        Ok(Box::pin(async move { shared.connect_to(&origin).await }))
    }
}

impl<R: DnsResolver, P: TlsPolicy, PS> ConnectorShared<R, P, PS>
where
    PS: Service<push::PushedResponse<P::Socket>, Response = (), Error = Infallible> + 'static,
    PS::Future: 'static,
{
    async fn connect_to(
        &self,
        origin: &Origin,
    ) -> Result<Connection<P::Socket>, Report<ClientError>> {
        let socket = self.establish_tcp(origin).await?;
        let socket = self
            .tls_policy
            .maybe_enable_tls(Some(origin.scheme()), Some(origin.host()), socket)
            .await?;

        #[cfg(feature = "http2")]
        if P::alpn_protocol(&socket) == Some(b"h2") {
            tracing::debug!("ALPN negotiated HTTP/2");
            let mut config = self.http2.clone();
            if self.push_service.is_some() {
                config.enable_push = true;
            }
            let conn = http2::dial(socket, config, self.push_service.clone()).await?;
            return Ok(Connection::from_http2(conn, self.request_service.clone()));
        }

        #[cfg(feature = "http1")]
        {
            tracing::debug!("Using HTTP/1.1");
            let state = Rc::new(crate::codec::http1::state::Http1ConnState::new(socket));
            Ok(Connection::from_http1(
                state,
                self.http1.clone(),
                self.request_service.clone(),
            ))
        }

        #[cfg(not(feature = "http1"))]
        {
            let _ = socket;
            Err(Report::new(ClientError::Http2Protocol))
        }
    }

    /// Establishes a TCP connection — either directly to the target or through
    /// a proxy with a CONNECT tunnel.
    async fn establish_tcp(
        &self,
        origin: &Origin,
    ) -> Result<TcpStream<AnySocketAddr>, Report<ClientError>> {
        #[cfg(feature = "proxy")]
        if let Some(ref proxy_config) = self.proxy_config
            && proxy_config.should_proxy(origin.host(), origin.is_tls())
        {
            return self.connect_via_proxy(origin, proxy_config).await;
        }

        let addr = self.resolve_origin(origin).await?;
        tracing::debug!(%addr, "TCP connecting");
        let socket = self.tcp_connect(addr).await?;
        tracing::debug!(%addr, "TCP connected");
        Ok(socket)
    }

    /// Connects to the target through an HTTP proxy using CONNECT tunneling.
    #[cfg(feature = "proxy")]
    async fn connect_via_proxy(
        &self,
        origin: &Origin,
        proxy_config: &proxy::ProxyConfig,
    ) -> Result<TcpStream<AnySocketAddr>, Report<ClientError>> {
        let proxy_host = proxy_config.host();
        let proxy_port = proxy_config.port();

        // Resolve proxy address
        let proxy_addr = if let Ok(ip) = proxy_host.parse::<IpAddr>() {
            SocketAddr::new(ip, proxy_port)
        } else {
            tracing::debug!(host = proxy_host, port = proxy_port, "Resolving proxy DNS");
            self.resolver
                .resolve(proxy_host, proxy_port)
                .next()
                .await
                .ok_or_else(|| Report::new(ClientError::ProxyConnectionFailed))?
                .change_context(ClientError::ProxyConnectionFailed)?
        };

        tracing::debug!(%proxy_addr, target_host = origin.host(), "Connecting to proxy");
        let stream = self
            .tcp_connect(proxy_addr)
            .await
            .change_context(ClientError::ProxyConnectionFailed)?;
        tracing::debug!(%proxy_addr, "Connected to proxy");

        // Perform CONNECT handshake for TLS targets
        if origin.is_tls() {
            tracing::debug!(
                target_host = origin.host(),
                target_port = origin.port(),
                "Performing CONNECT tunnel handshake"
            );
            proxy::connect::connect_tunnel(
                &stream,
                origin.host(),
                origin.port(),
                proxy_config.auth(),
            )
            .await?;
            tracing::debug!("CONNECT tunnel established");
        }

        Ok(stream)
    }

    async fn tcp_connect(
        &self,
        addr: SocketAddr,
    ) -> Result<TcpStream<AnySocketAddr>, Report<ClientError>> {
        match self.connect_timeout {
            Some(duration) => rivio::time::timeout(duration, TcpStream::connect(addr))
                .await
                .map_err(|_| {
                    tracing::debug!(%addr, "TCP connect timed out");
                    Report::new(ClientError::ConnectTimeout)
                })?
                .change_context(ClientError::Io),
            None => TcpStream::connect(addr)
                .await
                .change_context(ClientError::Io),
        }
    }

    async fn resolve_origin(&self, origin: &Origin) -> Result<SocketAddr, Report<ClientError>> {
        let host = origin.host();
        let port = origin.port();

        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(SocketAddr::new(ip, port));
        }

        tracing::debug!(host, port, "Resolving DNS");
        let addr = self
            .resolver
            .resolve(host, port)
            .next()
            .await
            .ok_or_else(|| Report::new(ClientError::DnsResolutionFailed))?
            .change_context(ClientError::DnsResolutionFailed)?;
        tracing::debug!(host, %addr, "DNS resolved");
        Ok(addr)
    }
}

#[cfg(test)]
#[cfg(feature = "http1")]
mod tests {
    use std::cell::Cell;
    use std::future;
    use std::rc::Rc;
    use std::time::Duration;

    use error_stack::Report;
    use rivio::time::{TimerMockMode, mock_timers};
    use rivio_service::layer::{ConcurrencyLimitLayer, RetryLayer, TimeoutService};
    use rivio_service::util::{BoxService, MapErrorService, SharedService};
    use rivio_service::{Layer, ServiceBuilder, service_fn};

    use crate::body::incoming::IncomingBody;
    use crate::body::outgoing::Empty;
    use crate::client::connection::Connection;
    use crate::client::error::ClientError;
    use crate::client::http1::Http1Config;
    use crate::client::request_service::{RawSendService, RequestService, SendableRequest};
    use crate::codec::http1::state::Http1ConnState;
    use crate::method::Method;
    use crate::origin::Origin;
    use crate::response::IncomingResponse;
    use crate::tests::utils::TestSocket;

    use super::Client;

    fn http_response(status: u16) -> Vec<u8> {
        format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n").into_bytes()
    }

    fn make_request_service() -> RequestService<TestSocket> {
        SharedService::new(RawSendService)
    }

    fn make_connection(socket: TestSocket) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        Connection::from_http1(state, Http1Config::default(), make_request_service())
    }

    fn make_connection_with_service(
        socket: TestSocket,
        request_service: RequestService<TestSocket>,
    ) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        Connection::from_http1(state, Http1Config::default(), request_service)
    }

    /// `TimeoutLayer` on the connect path fires when the connector hangs.
    #[rivio::test(test = test_log::test)]
    async fn test_connect_timeout() {
        let _guard = mock_timers(TimerMockMode::Instant);

        let connector = service_fn(|_: Origin| {
            future::pending::<Result<Connection<TestSocket>, Report<ClientError>>>()
        });
        let layered = TimeoutService::new(connector, Duration::from_millis(10));
        let mapped = MapErrorService::new(layered, |err| match err {
            rivio_service::layer::timeout::Error::Elapsed(_) => {
                Report::new(ClientError::ConnectTimeout)
            }
            rivio_service::layer::timeout::Error::Inner(e) => e,
        });
        let client = Client::from_connector(BoxService::new(mapped));

        let result = client.get("http://example.com/").send(Empty).await;
        let err = result.unwrap_err();
        assert!(
            err.contains::<ClientError>(),
            "expected ClientError, got: {err:?}"
        );
    }

    /// `RetryLayer` on the connect path retries after a transient failure.
    #[rivio::test(test = test_log::test)]
    async fn test_connect_retry() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let attempt = Rc::new(Cell::new(0u32));
        let attempt_clone = attempt.clone();

        let connector = service_fn(move |_: Origin| {
            let attempt = attempt_clone.clone();
            async move {
                let n = attempt.get();
                attempt.set(n + 1);
                if n == 0 {
                    Err(Report::new(ClientError::Io))
                } else {
                    let socket = TestSocket::new();
                    socket.enqueue_recv(&http_response(200));
                    Ok(make_connection(socket))
                }
            }
        });

        let policy = |_: &Report<ClientError>, _: usize| -> Option<Duration> {
            Some(Duration::from_millis(1))
        };
        let layered = RetryLayer::new(policy).layer(connector);
        let client = Client::from_connector(BoxService::new(layered));

        let response = client.get("http://example.com/").send(Empty).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(attempt.get(), 2, "connector should have been called twice");
    }

    /// Timeout fires on the first attempt, retry succeeds on the second.
    #[rivio::test(test = test_log::test)]
    async fn test_connect_timeout_then_retry() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let attempt = Rc::new(Cell::new(0u32));
        let attempt_clone = attempt.clone();

        let connector = service_fn(move |_: Origin| {
            let attempt = attempt_clone.clone();
            async move {
                let n = attempt.get();
                attempt.set(n + 1);
                if n == 0 {
                    future::pending::<Result<Connection<TestSocket>, Report<ClientError>>>().await
                } else {
                    let socket = TestSocket::new();
                    socket.enqueue_recv(&http_response(200));
                    Ok(make_connection(socket))
                }
            }
        });

        let with_timeout = TimeoutService::new(connector, Duration::from_millis(10));
        let mapped = MapErrorService::new(with_timeout, |err| match err {
            rivio_service::layer::timeout::Error::Elapsed(_) => {
                Report::new(ClientError::ConnectTimeout)
            }
            rivio_service::layer::timeout::Error::Inner(e) => e,
        });
        let policy = |_: &Report<ClientError>, _: usize| -> Option<Duration> {
            Some(Duration::from_millis(1))
        };
        let with_retry = RetryLayer::new(policy).layer(mapped);
        let client = Client::from_connector(BoxService::new(with_retry));

        let response = client.get("http://example.com/").send(Empty).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(attempt.get(), 2, "connector should have been called twice");
    }

    /// `ConcurrencyLimitLayer` on the connect path limits parallel connects.
    #[rivio::test(test = test_log::test)]
    async fn test_connect_concurrency_limit() {
        let attempt = Rc::new(Cell::new(0u32));
        let attempt_clone = attempt.clone();

        let connector = service_fn(move |_: Origin| {
            let attempt = attempt_clone.clone();
            async move {
                attempt.set(attempt.get() + 1);
                let socket = TestSocket::new();
                socket.enqueue_recv(&http_response(200));
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let layered = ConcurrencyLimitLayer::new(1).layer(connector);
        let shared = SharedService::new(layered);
        let client = Client::from_connector(BoxService::new(shared));

        let response = client
            .get("http://example.com/a")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(attempt.get(), 1);

        let response2 = client
            .get("http://example.com/b")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response2.status(), 200);
        assert_eq!(attempt.get(), 2);
    }

    /// `TimeoutLayer` fires when the server never sends a response.
    #[rivio::test(test = test_log::test)]
    async fn test_request_timeout() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let socket = TestSocket::new();

        let svc = {
            let inner = TimeoutService::new(RawSendService, Duration::from_millis(10));
            let mapped = MapErrorService::new(inner, |err| match err {
                rivio_service::layer::timeout::Error::Elapsed(_) => {
                    Report::new(ClientError::ConnectTimeout)
                }
                rivio_service::layer::timeout::Error::Inner(e) => e,
            });
            SharedService::new(mapped)
        };

        let mut conn = make_connection_with_service(socket, svc);
        let result = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await;
        assert!(result.is_err(), "request should fail due to timeout");
    }

    /// `ConcurrencyLimitLayer` on the request service verifies shared-state
    /// concurrency control across all requests on a connection.
    #[rivio::test(test = test_log::test)]
    async fn test_request_concurrency_limit() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));
        socket.enqueue_recv(&http_response(201));

        let svc = {
            let inner = ServiceBuilder::new()
                .concurrency_limit(1)
                .service(RawSendService);
            SharedService::new(inner)
        };

        let mut conn = make_connection_with_service(socket, svc);

        let resp = conn
            .request(Method::Get, "http://example.com/a")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        drop(resp);

        let resp2 = conn
            .request(Method::Get, "http://example.com/b")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(resp2.status(), 201);
    }

    /// `LoadShedLayer` + `ConcurrencyLimitLayer` on request service.
    #[rivio::test(test = test_log::test)]
    async fn test_request_load_shed() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));
        socket.enqueue_recv(&http_response(201));

        let svc = {
            let inner = ServiceBuilder::new()
                .concurrency_limit(1)
                .load_shed()
                .service(RawSendService);
            let mapped = MapErrorService::new(inner, |err| match err {
                rivio_service::layer::load_shed::Error::Overloaded => {
                    Report::new(ClientError::ConnectTimeout)
                }
                rivio_service::layer::load_shed::Error::Inner(e) => e,
            });
            SharedService::new(mapped)
        };

        let mut conn = make_connection_with_service(socket, svc);

        let resp = conn
            .request(Method::Get, "http://example.com/a")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        drop(resp);

        let resp2 = conn
            .request(Method::Get, "http://example.com/b")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(resp2.status(), 201);
    }

    /// `FilterLayer` rejects requests that don't match a predicate.
    #[rivio::test(test = test_log::test)]
    async fn test_request_filter() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200));

        let svc = {
            let inner = ServiceBuilder::new()
                .filter(|_req: &SendableRequest<TestSocket>| false)
                .service(RawSendService);
            let mapped = MapErrorService::new(inner, |err| match err {
                rivio_service::layer::filter::Error::Rejected => {
                    Report::new(ClientError::InvalidUri)
                }
                rivio_service::layer::filter::Error::Inner(e) => e,
            });
            SharedService::new(mapped)
        };

        let mut conn = make_connection_with_service(socket, svc);
        let result = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await;
        assert!(result.is_err(), "request should be rejected by filter");
    }

    /// `send_with_retry` on a connection retries a retryable response (503)
    /// and succeeds on the second attempt (200).
    #[rivio::test(test = test_log::test)]
    async fn test_request_retry_on_response() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let socket = TestSocket::new();
        // First attempt returns 503, second returns 200.
        socket.enqueue_recv(&http_response(503));
        socket.enqueue_recv(&http_response(200));

        let svc = make_request_service();
        let mut conn = make_connection_with_service(socket, svc);

        let policy =
            |result: Result<&IncomingResponse<IncomingBody<TestSocket>>, &Report<ClientError>>,
             _attempt: usize|
             -> Option<Duration> {
                match result {
                    Ok(resp) if resp.status() == 503 => Some(Duration::from_millis(1)),
                    _ => None,
                }
            };

        let response = conn
            .request(Method::Get, "http://example.com/")
            .send_with_retry(Empty, policy)
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }

    /// `ClientRequest::send_with_retry` retries through the connector, getting
    /// a fresh connection on each attempt. First attempt errors, second succeeds.
    #[rivio::test(test = test_log::test)]
    async fn test_client_request_retry_on_error() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let attempt = Rc::new(Cell::new(0u32));
        let attempt_clone = attempt.clone();

        let connector = service_fn(move |_: Origin| {
            let attempt = attempt_clone.clone();
            async move {
                let n = attempt.get();
                attempt.set(n + 1);
                if n == 0 {
                    Err(Report::new(ClientError::Io))
                } else {
                    let socket = TestSocket::new();
                    socket.enqueue_recv(&http_response(200));
                    Ok(make_connection(socket))
                }
            }
        });

        let policy = |_: &Report<ClientError>, _: usize| -> Option<Duration> {
            Some(Duration::from_millis(1))
        };
        let layered = RetryLayer::new(policy).layer(connector);
        let client = Client::from_connector(BoxService::new(layered));

        let response = client.get("http://example.com/").send(Empty).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(attempt.get(), 2);
    }

    /// `ClientRequest::send_with_retry` with a timeout layer: first attempt
    /// times out, retry via connect layer succeeds.
    #[rivio::test(test = test_log::test)]
    async fn test_client_request_timeout_then_retry() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let attempt = Rc::new(Cell::new(0u32));
        let attempt_clone = attempt.clone();

        let connector = service_fn(move |_: Origin| {
            let attempt = attempt_clone.clone();
            async move {
                let n = attempt.get();
                attempt.set(n + 1);
                if n == 0 {
                    future::pending::<Result<Connection<TestSocket>, Report<ClientError>>>().await
                } else {
                    let socket = TestSocket::new();
                    socket.enqueue_recv(&http_response(200));
                    Ok(make_connection(socket))
                }
            }
        });

        let with_timeout = TimeoutService::new(connector, Duration::from_millis(10));
        let mapped = MapErrorService::new(with_timeout, |err| match err {
            rivio_service::layer::timeout::Error::Elapsed(_) => {
                Report::new(ClientError::ConnectTimeout)
            }
            rivio_service::layer::timeout::Error::Inner(e) => e,
        });
        let policy = |_: &Report<ClientError>, _: usize| -> Option<Duration> {
            Some(Duration::from_millis(1))
        };
        let with_retry = RetryLayer::new(policy).layer(mapped);
        let client = Client::from_connector(BoxService::new(with_retry));

        let response = client.get("http://example.com/").send(Empty).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(attempt.get(), 2);
    }

    fn redirect_response(status: u16, location: &str) -> Vec<u8> {
        format!("HTTP/1.1 {status} Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n")
            .into_bytes()
    }

    /// A 301 redirect is followed and the final 200 response is returned.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_301_follows() {
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                if n == 0 {
                    socket.enqueue_recv(&redirect_response(301, "http://example.com/new"));
                } else {
                    socket.enqueue_recv(&http_response(200));
                }
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let client = Client::from_connector(BoxService::new(connector));
        let response = client
            .get("http://example.com/old")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "should follow redirect to 200");
        assert_eq!(call.get(), 2, "should make exactly 2 requests");
    }

    /// A 307 redirect preserves the original method (POST stays POST).
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_307_preserves_method() {
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();
        let sockets: Rc<Cell<Vec<TestSocket>>> = Rc::new(Cell::new(Vec::new()));
        let sockets_clone = sockets.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            let sockets = sockets_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                if n == 0 {
                    socket.enqueue_recv(&redirect_response(307, "http://example.com/new"));
                } else {
                    socket.enqueue_recv(&http_response(200));
                }
                let mut vec = sockets.take();
                vec.push(socket.clone());
                sockets.set(vec);
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let client = Client::from_connector(BoxService::new(connector));
        let response = client
            .post("http://example.com/old")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "should follow redirect to 200");

        let all_sockets = sockets.take();
        assert_eq!(all_sockets.len(), 2, "should make exactly 2 requests");
        let sent_bytes = all_sockets[1].sent_bytes();
        let second_sent = String::from_utf8_lossy(&sent_bytes);
        assert!(
            second_sent.starts_with("POST /new"),
            "307 should preserve method, got: {second_sent}"
        );
    }

    /// A 303 redirect changes the method to GET.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_303_changes_method_to_get() {
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();
        let sockets: Rc<Cell<Vec<TestSocket>>> = Rc::new(Cell::new(Vec::new()));
        let sockets_clone = sockets.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            let sockets = sockets_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                if n == 0 {
                    socket.enqueue_recv(&redirect_response(303, "http://example.com/result"));
                } else {
                    socket.enqueue_recv(&http_response(200));
                }
                let mut vec = sockets.take();
                vec.push(socket.clone());
                sockets.set(vec);
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let client = Client::from_connector(BoxService::new(connector));
        let response = client
            .post("http://example.com/submit")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "should follow redirect to 200");

        let all_sockets = sockets.take();
        assert_eq!(all_sockets.len(), 2, "should make exactly 2 requests");
        let sent_bytes = all_sockets[1].sent_bytes();
        let second_sent = String::from_utf8_lossy(&sent_bytes);
        assert!(
            second_sent.starts_with("GET /result"),
            "303 should change method to GET, got: {second_sent}"
        );
    }

    /// Exceeding `max_redirects` returns `TooManyRedirects` error.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_too_many_hops() {
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                socket.enqueue_recv(&redirect_response(
                    301,
                    &format!("http://example.com/hop{n}"),
                ));
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let policy = super::redirect::RedirectPolicy::new().max_redirects(2);
        let client =
            Client::from_connector_with_redirect_policy(BoxService::new(connector), policy);

        let result = client.get("http://example.com/start").send(Empty).await;
        let err = result.unwrap_err();
        assert!(
            matches!(err.current_context(), ClientError::TooManyRedirects),
            "expected TooManyRedirects, got: {err:?}"
        );
    }

    /// A redirect loop (A → B → A) is detected.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_loop_detected() {
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                if n.is_multiple_of(2) {
                    socket.enqueue_recv(&redirect_response(302, "http://example.com/b"));
                } else {
                    socket.enqueue_recv(&redirect_response(302, "http://example.com/a"));
                }
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let client = Client::from_connector(BoxService::new(connector));
        let result = client.get("http://example.com/a").send(Empty).await;
        let err = result.unwrap_err();
        assert!(
            matches!(err.current_context(), ClientError::RedirectLoop),
            "expected RedirectLoop, got: {err:?}"
        );
    }

    /// HTTPS→HTTP downgrade is blocked by default; the 301 response is returned as-is.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_https_to_http_blocked() {
        let connector = service_fn(|_: Origin| async {
            let socket = TestSocket::new();
            socket.enqueue_recv(&redirect_response(301, "http://insecure.com/path"));
            Ok::<_, Report<ClientError>>(make_connection(socket))
        });

        let client = Client::from_connector(BoxService::new(connector));
        // Use https origin — redirect to http should be blocked
        let response = client
            .get("https://secure.com/start")
            .send(Empty)
            .await
            .unwrap();
        // The 301 itself is returned since the downgrade is not followed
        assert_eq!(
            response.status(),
            301,
            "HTTPS→HTTP downgrade should not be followed"
        );
    }

    /// HTTPS→HTTP downgrade is allowed when policy permits it.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_https_to_http_allowed() {
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                if n == 0 {
                    socket.enqueue_recv(&redirect_response(301, "http://example.com/new"));
                } else {
                    socket.enqueue_recv(&http_response(200));
                }
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let policy = super::redirect::RedirectPolicy::new().follow_https_to_http(true);
        let client =
            Client::from_connector_with_redirect_policy(BoxService::new(connector), policy);

        let response = client
            .get("https://example.com/old")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "should follow downgrade redirect");
        assert_eq!(call.get(), 2, "should make exactly 2 requests");
    }

    /// A 304 (Not Modified) is a 3xx but NOT a followed redirect code.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_304_not_followed() {
        let connector = service_fn(|_: Origin| async {
            let socket = TestSocket::new();
            socket.enqueue_recv(&http_response(304));
            Ok::<_, Report<ClientError>>(make_connection(socket))
        });

        let client = Client::from_connector(BoxService::new(connector));
        let response = client.get("http://example.com/").send(Empty).await.unwrap();
        assert_eq!(
            response.status(),
            304,
            "304 should not be followed as redirect"
        );
    }

    /// `send_with_retry` + redirect: first hop returns 301, second hop errors,
    /// retry succeeds with 200. Verifies retry operates per-hop.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_then_retry_on_error() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                match n {
                    // First call: redirect
                    0 => {
                        let socket = TestSocket::new();
                        socket.enqueue_recv(&redirect_response(302, "http://example.com/final"));
                        Ok(make_connection(socket))
                    }
                    // Second call: transient error
                    1 => Err(Report::new(ClientError::Io)),
                    // Third call: success
                    _ => {
                        let socket = TestSocket::new();
                        socket.enqueue_recv(&http_response(200));
                        Ok(make_connection(socket))
                    }
                }
            }
        });

        let client = Client::from_connector(BoxService::new(connector));

        let retry_policy =
            |result: Result<&IncomingResponse<IncomingBody<TestSocket>>, &Report<ClientError>>,
             _attempt: usize|
             -> Option<Duration> {
                match result {
                    Err(_) => Some(Duration::from_millis(1)),
                    _ => None,
                }
            };

        let response = client
            .get("http://example.com/start")
            .send_with_retry(Empty, retry_policy)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "final response should be 200");
        assert_eq!(
            call.get(),
            3,
            "should be: redirect(1) + error(2) + success(3)"
        );
    }

    /// `send_with_retry` + redirect: error on first hop retried, then redirect
    /// is followed to final 200.
    #[rivio::test(test = test_log::test)]
    async fn test_retry_on_first_hop_then_redirect() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                match n {
                    // First call: error
                    0 => Err(Report::new(ClientError::Io)),
                    // Second call (retry): redirect
                    1 => {
                        let socket = TestSocket::new();
                        socket.enqueue_recv(&redirect_response(301, "http://example.com/dest"));
                        Ok(make_connection(socket))
                    }
                    // Third call: final success
                    _ => {
                        let socket = TestSocket::new();
                        socket.enqueue_recv(&http_response(200));
                        Ok(make_connection(socket))
                    }
                }
            }
        });

        let client = Client::from_connector(BoxService::new(connector));

        let retry_policy =
            |result: Result<&IncomingResponse<IncomingBody<TestSocket>>, &Report<ClientError>>,
             _attempt: usize|
             -> Option<Duration> {
                match result {
                    Err(_) => Some(Duration::from_millis(1)),
                    _ => None,
                }
            };

        let response = client
            .get("http://example.com/start")
            .send_with_retry(Empty, retry_policy)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "final response should be 200");
        assert_eq!(
            call.get(),
            3,
            "should be: error(1) + redirect(2) + success(3)"
        );
    }

    /// `send_with_retry` retries a 503 at the final hop (after a redirect).
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_then_retry_on_503_response() {
        let _guard = mock_timers(TimerMockMode::Instant);
        let call = Rc::new(Cell::new(0u32));
        let call_clone = call.clone();

        let connector = service_fn(move |_: Origin| {
            let call = call_clone.clone();
            async move {
                let n = call.get();
                call.set(n + 1);
                let socket = TestSocket::new();
                match n {
                    0 => socket.enqueue_recv(&redirect_response(302, "http://example.com/api")),
                    1 => socket.enqueue_recv(&http_response(503)),
                    _ => socket.enqueue_recv(&http_response(200)),
                }
                Ok::<_, Report<ClientError>>(make_connection(socket))
            }
        });

        let client = Client::from_connector(BoxService::new(connector));

        let retry_policy =
            |result: Result<&IncomingResponse<IncomingBody<TestSocket>>, &Report<ClientError>>,
             _attempt: usize|
             -> Option<Duration> {
                match result {
                    Ok(resp) if resp.status() == 503 => Some(Duration::from_millis(1)),
                    _ => None,
                }
            };

        let response = client
            .get("http://example.com/start")
            .send_with_retry(Empty, retry_policy)
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "final response should be 200");
        assert_eq!(
            call.get(),
            3,
            "should be: redirect(1) + 503(2) + success(3)"
        );
    }

    /// `max_redirects(0)` disables redirect following — 301 is returned as-is.
    #[rivio::test(test = test_log::test)]
    async fn test_redirect_disabled_returns_3xx() {
        let connector = service_fn(|_: Origin| async {
            let socket = TestSocket::new();
            socket.enqueue_recv(&redirect_response(301, "http://example.com/new"));
            Ok::<_, Report<ClientError>>(make_connection(socket))
        });

        let policy = super::redirect::RedirectPolicy::new().max_redirects(0);
        let client =
            Client::from_connector_with_redirect_policy(BoxService::new(connector), policy);

        let response = client
            .get("http://example.com/old")
            .send(Empty)
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            301,
            "should return 301 without following"
        );
    }
}
