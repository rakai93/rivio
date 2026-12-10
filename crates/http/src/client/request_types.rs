use std::collections::HashSet;
use std::fmt;
use std::str::from_utf8;
use std::time::Duration;

use error_stack::Report;
use rivio::prelude::SocketMethods;
use rivio::time::Timer;

use crate::body::incoming::{BoundIncomingBody, IncomingBody};
use crate::body::outgoing::{BoxBody, Empty, OutgoingBody};
use crate::client::redirect::resolve_location;
use crate::client::{Client, ClientError};
use crate::method::Method;
use crate::origin::Origin;
use crate::request::OutgoingRequest;
use crate::request_builder::{RequestBuilder, extract_host, split_uri};
use crate::response::{IncomingResponse, Response};
use crate::version::Version;

#[cfg(feature = "http2")]
use crate::client::MultiplexedConnection;

/// A request builder bound to a [`Connection`](super::Connection) or
/// [`MultiplexedConnection`].
///
/// Created by [`Connection::request`](super::Connection::request) or
/// [`MultiplexedConnection::request`]. Allows incremental header
/// construction via [`header`](Self::header) before finalizing with
/// [`send`](Self::send).
///
/// # Examples
///
/// ```no_run
/// use rivio_http::prelude::*;
///
/// #[rivio::main]
/// async fn main() {
///     let client = Client::builder().pool(PoolConfig::default()).build();
///     let mut conn = client.connection("http://example.com/").await.unwrap();
///
///     let mut request = conn.request(Method::Get, "http://example.com/api");
///     request.header("accept", b"application/json");
///     let response = request.send(Empty).await.unwrap();
///     println!("Status: {}", response.status());
/// }
/// ```
///
/// This struct is zero-copy during the header-building phase: it holds only
/// a mutable borrow of the connection and the [`RequestBuilder`] that writes
/// directly into an [`IoBuffer`](rivio::memory::io::IoBuffer). Refcount
/// bumps (`Rc`/`Weak` clones) are deferred until [`send`](Self::send) where
/// they are required to construct the `'static` service future.
pub struct ConnectionRequest<'a, S: SocketMethods> {
    conn: ConnectionRef<'a, S>,
    builder: RequestBuilder,
}

/// Holds the connection reference — either exclusive (`&mut Connection`) for
/// HTTP/1.1 or shared (`&MultiplexedConnection`) for HTTP/2.
enum ConnectionRef<'a, S: SocketMethods> {
    Exclusive(&'a mut super::Connection<S>),
    #[cfg(feature = "http2")]
    Shared(&'a MultiplexedConnection<S>),
}

impl<'a, S: SocketMethods> ConnectionRequest<'a, S> {
    pub(crate) fn from_connection(
        conn: &'a mut super::Connection<S>,
        builder: RequestBuilder,
    ) -> Self {
        Self {
            conn: ConnectionRef::Exclusive(conn),
            builder,
        }
    }

    #[cfg(feature = "http2")]
    pub(crate) fn from_multiplexed(
        conn: &'a MultiplexedConnection<S>,
        builder: RequestBuilder,
    ) -> Self {
        Self {
            conn: ConnectionRef::Shared(conn),
            builder,
        }
    }

    /// Appends a header to the request.
    ///
    /// Headers are written directly into the pre-allocated buffer with no
    /// intermediate copies. Name matching is case-insensitive per HTTP
    /// semantics.
    #[inline]
    pub fn header(&mut self, name: &str, value: &[u8]) -> &mut Self {
        self.builder.header(name, value);
        self
    }

    /// Attaches a body, finalizes headers, and sends the request.
    ///
    /// Returns the response with a body whose lifetime is bound to the
    /// connection — preventing a second send until the body is dropped
    /// (HTTP/1.1) or releasing the stream permit (HTTP/2).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if the connection is poisoned/closing, the
    /// send fails, or response parsing encounters an error.
    pub async fn send<B>(
        self,
        body: B,
    ) -> Result<IncomingResponse<BoundIncomingBody<'a, S>>, Report<ClientError>>
    where
        B: OutgoingBody<S> + 'static,
        B::Error: crate::body::outgoing::IntoBodyError,
    {
        match self.conn {
            ConnectionRef::Exclusive(conn) => {
                let request = self.builder.body(BoxBody::new(body));
                conn.do_send(request).await
            }
            #[cfg(feature = "http2")]
            ConnectionRef::Shared(mc) => {
                let request = self.builder.body(BoxBody::new(body));
                mc.do_send(request).await
            }
        }
    }

    /// Sends the request with automatic retry on failure.
    ///
    /// On each attempt, clones the builder and body to construct a fresh
    /// request. The `policy` closure receives either a reference to the
    /// response or the error and returns `Some(backoff)` to retry after
    /// sleeping, or `None` to accept the result.
    ///
    /// Discarded errors and responses are logged at `warn` level with the
    /// attempt number and backoff duration. If the connection becomes
    /// poisoned or is closing, the error is returned immediately without
    /// consulting the policy.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    ///
    /// use rivio_http::prelude::*;
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let client = Client::builder().pool(PoolConfig::default()).build();
    ///     let mut conn = client.connection("http://api.example.com/").await.unwrap();
    ///
    ///     let response = conn.request(Method::Get, "http://api.example.com/data")
    ///         .send_with_retry(Empty, |result, attempt| {
    ///             if attempt >= 3 { return None; }
    ///             match result {
    ///                 Ok(resp) if resp.status() == 503 => Some(Duration::from_millis(100)),
    ///                 Err(_) => Some(Duration::from_millis(50)),
    ///                 _ => None,
    ///             }
    ///         })
    ///         .await
    ///         .unwrap();
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the last error when the policy decides not to retry.
    pub async fn send_with_retry<B, P>(
        self,
        body: B,
        policy: P,
    ) -> Result<IncomingResponse<BoundIncomingBody<'a, S>>, Report<ClientError>>
    where
        B: OutgoingBody<S> + Clone + 'static,
        B::Error: crate::body::outgoing::IntoBodyError + fmt::Debug,
        P: Fn(
            Result<&IncomingResponse<IncomingBody<S>>, &Report<ClientError>>,
            usize,
        ) -> Option<Duration>,
    {
        match self.conn {
            #[cfg(feature = "http1")]
            ConnectionRef::Exclusive(conn) => {
                Self::retry_loop_h1(conn, &self.builder, body, policy).await
            }
            #[cfg(not(feature = "http1"))]
            ConnectionRef::Exclusive(conn) => {
                let request = self.builder.body(BoxBody::new(body));
                conn.do_send(request).await
            }
            #[cfg(feature = "http2")]
            ConnectionRef::Shared(mc) => Self::retry_loop_h2(mc, &self.builder, body, policy).await,
        }
    }

    #[cfg(feature = "http1")]
    async fn retry_loop_h1<B, P>(
        conn: &'a mut super::Connection<S>,
        builder: &RequestBuilder,
        body: B,
        policy: P,
    ) -> Result<IncomingResponse<BoundIncomingBody<'a, S>>, Report<ClientError>>
    where
        B: OutgoingBody<S> + Clone + 'static,
        B::Error: crate::body::outgoing::IntoBodyError + fmt::Debug,
        P: Fn(
            Result<&IncomingResponse<IncomingBody<S>>, &Report<ClientError>>,
            usize,
        ) -> Option<Duration>,
    {
        let mut attempt = 0;
        loop {
            let request = builder.clone().body(BoxBody::new(body.clone()));

            // Immediately unbind the response so the mutable borrow on `conn`
            // is released before the next loop iteration.
            let (unbound, permit) = match conn.do_send(request).await {
                Ok(resp) => {
                    let (parts, bound_body) = resp.into_parts();
                    let (inner, permit) = bound_body.into_parts();
                    (Ok(Response::from_parts(parts, inner)), permit)
                }
                Err(e) => (Err(e), None),
            };

            // Connection poisoned/closing — retrying is futile.
            if let Err(e) = &unbound
                && matches!(
                    e.current_context(),
                    ClientError::ConnectionPoisoned | ClientError::ConnectionClosing
                )
            {
                return Err(unbound.unwrap_err());
            }

            match policy(unbound.as_ref(), attempt) {
                None => {
                    return match unbound {
                        Ok(resp) => {
                            let (parts, inner) = resp.into_parts();
                            Ok(Response::from_parts(
                                parts,
                                BoundIncomingBody::from_parts(inner, permit),
                            ))
                        }
                        Err(e) => Err(e),
                    };
                }
                Some(backoff) => {
                    log_retry(attempt, backoff, &unbound);
                    drop(unbound);
                    attempt += 1;
                    Timer::new(backoff).await.ok();
                }
            }
        }
    }

    #[cfg(feature = "http2")]
    async fn retry_loop_h2<B, P>(
        mc: &'a MultiplexedConnection<S>,
        builder: &RequestBuilder,
        body: B,
        policy: P,
    ) -> Result<IncomingResponse<BoundIncomingBody<'a, S>>, Report<ClientError>>
    where
        B: OutgoingBody<S> + Clone + 'static,
        B::Error: crate::body::outgoing::IntoBodyError + fmt::Debug,
        P: Fn(
            Result<&IncomingResponse<IncomingBody<S>>, &Report<ClientError>>,
            usize,
        ) -> Option<Duration>,
    {
        let mut attempt = 0;
        loop {
            let request = builder.clone().body(BoxBody::new(body.clone()));
            let result = mc.do_send(request).await;

            let (unbound, permit) = match result {
                Ok(resp) => {
                    let (parts, bound_body) = resp.into_parts();
                    let (inner, permit) = bound_body.into_parts();
                    (Ok(Response::from_parts(parts, inner)), permit)
                }
                Err(e) => (Err(e), None),
            };

            match policy(unbound.as_ref(), attempt) {
                None => {
                    return match unbound {
                        Ok(resp) => {
                            let (parts, inner) = resp.into_parts();
                            Ok(Response::from_parts(
                                parts,
                                BoundIncomingBody::from_parts(inner, permit),
                            ))
                        }
                        Err(e) => Err(e),
                    };
                }
                Some(backoff) => {
                    log_retry(attempt, backoff, &unbound);
                    drop(unbound);
                    attempt += 1;
                    Timer::new(backoff).await.ok();
                }
            }
        }
    }
}

fn log_retry<S: SocketMethods>(
    attempt: usize,
    backoff: Duration,
    result: &Result<IncomingResponse<IncomingBody<S>>, Report<ClientError>>,
) {
    match result {
        Ok(resp) => {
            tracing::warn!(
                attempt,
                backoff = ?backoff,
                status = resp.status().as_str(),
                "Retrying request after retryable response"
            );
        }
        Err(err) => {
            tracing::warn!(
                attempt,
                backoff = ?backoff,
                error = %err,
                "Retrying request after error"
            );
        }
    }
}

/// A request builder bound to a [`Client`].
///
/// Created by [`Client::request`] (or convenience methods like
/// [`Client::get`](super::Client::get)). Allows incremental header
/// construction via [`header`](Self::header) before finalizing with
/// [`send`](Self::send).
///
/// Unlike [`ConnectionRequest`], this acquires a connection from the pool
/// (or establishes a new one) as part of the send operation and automatically
/// follows HTTP redirects according to the client's [`RedirectPolicy`](super::RedirectPolicy).
///
/// # Examples
///
/// ```no_run
/// use rivio_http::prelude::*;
///
/// #[rivio::main]
/// async fn main() {
///     let client = Client::new();
///
///     // Simple GET
///     let response = client.get("http://example.com/")
///         .send(Empty)
///         .await
///         .unwrap();
///
///     // POST with body and custom headers
///     let mut request = client.post("http://example.com/data");
///     request.header("content-type", b"text/plain");
///     let response = request.send(Full::from(b"hello".as_slice()))
///         .await
///         .unwrap();
/// }
/// ```
///
/// # `Clone` requirement
///
/// [`send`](Self::send) requires `B: Clone` because redirect following may
/// need to re-send the body (for 307/308 status codes that preserve the
/// method and body). If you have a non-cloneable body (e.g. a streaming body),
/// use [`Client::connection`](super::Client::connection) to get a
/// [`Connection`](super::Connection) and send via
/// [`ConnectionRequest::send`] which has no `Clone` bound and does not follow
/// redirects.
pub struct ClientRequest<'a, S: SocketMethods> {
    client: &'a Client<S>,
    uri: &'a str,
    builder: RequestBuilder,
}

impl<'a, S: SocketMethods> ClientRequest<'a, S> {
    pub(crate) fn new(client: &'a Client<S>, uri: &'a str, builder: RequestBuilder) -> Self {
        Self {
            client,
            uri,
            builder,
        }
    }

    /// Appends a header to the request.
    ///
    /// Headers are written directly into the pre-allocated buffer with no
    /// intermediate copies.
    #[inline]
    pub fn header(&mut self, name: &str, value: &[u8]) -> &mut Self {
        self.builder.header(name, value);
        self
    }

    /// Attaches a body, finalizes headers, acquires a connection, and sends
    /// the request, automatically following redirects.
    ///
    /// The connection is obtained from the pool or freshly established. After
    /// the response body is fully consumed (or dropped), the connection may
    /// be returned to the pool for reuse.
    ///
    /// Redirects are followed according to the client's
    /// [`RedirectPolicy`](super::RedirectPolicy). To disable redirect
    /// following, configure the client with `RedirectPolicy::new().max_redirects(0)`.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError`] if URI parsing fails, connection establishment
    /// fails, the request/response exchange encounters an error,
    /// [`ClientError::TooManyRedirects`] if the redirect chain exceeds the
    /// configured limit, or [`ClientError::RedirectLoop`] if a loop is
    /// detected.
    pub async fn send<B>(
        self,
        body: B,
    ) -> Result<IncomingResponse<IncomingBody<S>>, Report<ClientError>>
    where
        B: OutgoingBody<S> + Clone + 'static,
        B::Error: crate::body::outgoing::IntoBodyError,
    {
        let policy = self.client.redirect_policy();
        let original_builder = self.builder;

        if policy.max_hops() == 0 {
            let request = original_builder.body(BoxBody::new(body));
            return send_request(self.client, self.uri, request).await;
        }

        let original_origin: Origin = self
            .uri
            .parse()
            .map_err(|_| Report::new(ClientError::InvalidUri))?;
        let mut current_uri = self.uri.to_owned();
        let mut method = *original_builder.method();
        let mut visited = HashSet::with_capacity(policy.max_hops().min(16));
        let mut strip_auth = false;
        let mut body_dropped = false;

        for _ in 0..=policy.max_hops() {
            if !visited.insert(current_uri.clone()) {
                return Err(Report::new(ClientError::RedirectLoop));
            }

            let builder = if visited.len() == 1 {
                original_builder.clone()
            } else {
                build_redirect_builder(&original_builder, &current_uri, method, strip_auth)
            };

            let boxed_body: BoxBody<S> = if body_dropped {
                BoxBody::new(Empty)
            } else {
                BoxBody::new(body.clone())
            };

            let response =
                send_request(self.client, &current_uri, builder.body(boxed_body)).await?;

            if !response.status().is_redirection() {
                return Ok(response);
            }

            let status = response.status().as_u16();
            if !matches!(status, 301 | 302 | 303 | 307 | 308) {
                return Ok(response);
            }

            let location = response
                .headers()
                .get("location")
                .and_then(|v| from_utf8(v).ok())
                .ok_or_else(|| Report::new(ClientError::InvalidUri))?;

            let resolved = resolve_location(&current_uri, location)
                .ok_or_else(|| Report::new(ClientError::InvalidUri))?;

            let new_origin: Origin = resolved
                .parse()
                .map_err(|_| Report::new(ClientError::InvalidUri))?;

            if original_origin.is_tls() && !new_origin.is_tls() && !policy.allows_https_to_http() {
                return Ok(response);
            }

            if policy.removes_authorization_on_cross_origin() && new_origin != original_origin {
                strip_auth = true;
            }

            if matches!(status, 301..=303) {
                method = Method::Get;
                body_dropped = true;
            }

            current_uri = resolved;
        }

        Err(Report::new(ClientError::TooManyRedirects))
    }

    /// Sends the request with automatic retry on failure, following redirects.
    ///
    /// Redirects and retries are interleaved: each hop in the redirect chain
    /// is individually retried according to the `policy`. The retry attempt
    /// counter is shared across all hops — a failure at any hop consumes an
    /// attempt. If a retry succeeds with another redirect, the chain continues
    /// without resetting.
    ///
    /// The `policy` closure receives either a reference to the response or
    /// the error and returns `Some(backoff)` to retry after sleeping, or
    /// `None` to accept the result. Redirect responses (3xx) are never
    /// presented to the policy — they are followed automatically.
    ///
    /// # Errors
    ///
    /// Returns the last error or response when the policy decides not to retry,
    /// [`ClientError::TooManyRedirects`] if the redirect chain exceeds the
    /// configured limit, or [`ClientError::RedirectLoop`] if a loop is detected.
    pub async fn send_with_retry<B, P>(
        self,
        body: B,
        retry_policy: P,
    ) -> Result<IncomingResponse<IncomingBody<S>>, Report<ClientError>>
    where
        B: OutgoingBody<S> + Clone + 'static,
        B::Error: crate::body::outgoing::IntoBodyError + fmt::Debug,
        P: Fn(
            Result<&IncomingResponse<IncomingBody<S>>, &Report<ClientError>>,
            usize,
        ) -> Option<Duration>,
    {
        let redirect_policy = self.client.redirect_policy();
        let original_builder = self.builder;
        let max_hops = redirect_policy.max_hops();

        if max_hops == 0 {
            // No redirects: simple retry loop
            let mut attempt = 0;
            loop {
                let request = original_builder.clone().body(BoxBody::new(body.clone()));
                let result = send_request(self.client, self.uri, request).await;

                match retry_policy(result.as_ref(), attempt) {
                    None => return result,
                    Some(backoff) => {
                        log_retry(attempt, backoff, &result);
                        drop(result);
                        attempt += 1;
                        Timer::new(backoff).await.ok();
                    }
                }
            }
        }

        let original_origin: Origin = self
            .uri
            .parse()
            .map_err(|_| Report::new(ClientError::InvalidUri))?;
        let mut current_uri = self.uri.to_owned();
        let mut method = *original_builder.method();
        let mut visited = HashSet::with_capacity(max_hops.min(16));
        let mut strip_auth = false;
        let mut body_dropped = false;
        let mut attempt = 0;

        loop {
            if !visited.insert(current_uri.clone()) {
                return Err(Report::new(ClientError::RedirectLoop));
            }
            if visited.len() > max_hops + 1 {
                return Err(Report::new(ClientError::TooManyRedirects));
            }

            let builder = if visited.len() == 1 {
                original_builder.clone()
            } else {
                build_redirect_builder(&original_builder, &current_uri, method, strip_auth)
            };

            // Inner retry loop for this specific hop.
            let response = 'retry: loop {
                let boxed_body: BoxBody<S> = if body_dropped {
                    BoxBody::new(Empty)
                } else {
                    BoxBody::new(body.clone())
                };
                let result =
                    send_request(self.client, &current_uri, builder.clone().body(boxed_body)).await;

                match result {
                    Ok(resp)
                        if resp.status().is_redirection()
                            && matches!(resp.status().as_u16(), 301 | 302 | 303 | 307 | 308) =>
                    {
                        break 'retry resp;
                    }
                    _ => match retry_policy(result.as_ref(), attempt) {
                        None => return result,
                        Some(backoff) => {
                            log_retry(attempt, backoff, &result);
                            drop(result);
                            attempt += 1;
                            Timer::new(backoff).await.ok();
                        }
                    },
                }
            };

            // Follow redirect.
            let status = response.status().as_u16();

            let location = response
                .headers()
                .get("location")
                .and_then(|v| from_utf8(v).ok())
                .ok_or_else(|| Report::new(ClientError::InvalidUri))?;

            let resolved = resolve_location(&current_uri, location)
                .ok_or_else(|| Report::new(ClientError::InvalidUri))?;

            let new_origin: Origin = resolved
                .parse()
                .map_err(|_| Report::new(ClientError::InvalidUri))?;

            if original_origin.is_tls()
                && !new_origin.is_tls()
                && !redirect_policy.allows_https_to_http()
            {
                return Ok(response);
            }

            if redirect_policy.removes_authorization_on_cross_origin()
                && new_origin != original_origin
            {
                strip_auth = true;
            }

            if matches!(status, 301..=303) {
                method = Method::Get;
                body_dropped = true;
            }

            current_uri = resolved;
        }
    }
}

/// Sends a pre-built request on a fresh connection for the given URI.
async fn send_request<S: SocketMethods>(
    client: &Client<S>,
    uri: &str,
    request: OutgoingRequest<BoxBody<S>>,
) -> Result<IncomingResponse<IncomingBody<S>>, Report<ClientError>> {
    let origin: Origin = uri
        .parse()
        .map_err(|_| Report::new(ClientError::InvalidUri))?;
    let mut conn = client.connection_for_origin(&origin).await?;
    let response = conn.do_send(request).await?;
    let (parts, body) = response.into_parts();
    Ok(Response::from_parts(parts, body.into_inner()))
}

/// Constructs a [`RequestBuilder`] for a redirect hop.
///
/// Copies headers directly from the original builder's packed buffer into a
/// new builder with the redirected path and host. No intermediate allocations.
fn build_redirect_builder(
    original: &RequestBuilder,
    new_uri: &str,
    method: Method,
    strip_authorization: bool,
) -> RequestBuilder {
    let (_authority, path) = split_uri(new_uri);
    let buffer = rivio::alloc_io_buffer(512);
    let mut builder = RequestBuilder::new(buffer, method, path, Version::Http11);

    if let Some(host) = extract_host(new_uri) {
        builder.header("host", host.as_bytes());
    }

    for (name, value) in original.headers() {
        if name.eq_ignore_ascii_case("host") {
            continue;
        }
        if strip_authorization && name.eq_ignore_ascii_case("authorization") {
            continue;
        }
        builder.header(name, value);
    }

    builder
}
