//! Sequential connection handle.
//!
//! [`Connection`] provides exclusive access to a connection for sequential
//! request-response cycles. The `send(&mut self)` signature ensures only one
//! request can be in flight at a time — the returned [`BoundIncomingBody`]
//! borrows the connection, preventing a second `send` until the body is dropped.
//!
//! For HTTP/1.1, the connection holds an `Rc<Http1ConnState<S>>` to the
//! underlying socket plus a shared health flag. For HTTP/2, it holds an
//! `Rc<Http2Connection<S>>` and each `send` allocates a new stream on the
//! shared driver-owned connection.
//!
//! # Example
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
//!
//!     // Sequential requests on the same connection:
//!     let resp = conn.request(Method::Get, "http://example.com/first").send(Empty).await.unwrap();
//!     drop(resp); // must drop before next send
//!
//!     let resp = conn.request(Method::Get, "http://example.com/second").send(Empty).await.unwrap();
//!     drop(resp);
//!     // Connection returned to pool on drop.
//! }
//! ```

use std::fmt;
use std::mem::ManuallyDrop;
use std::rc::{Rc, Weak};

use error_stack::Report;
use rivio::net::socket::SocketMethods;
use rivio_service::Service;

#[cfg(feature = "http1")]
use error_stack::ResultExt;

use crate::body::incoming::BoundIncomingBody;
use crate::body::outgoing::BoxBody;
use crate::client::error::ClientError;
use crate::client::pool::{self, Pool};
use crate::client::request_types::ConnectionRequest;
use crate::method::Method;
use crate::origin::Origin;
use crate::request::OutgoingRequest;
use crate::request_builder::{RequestBuilder, extract_host, split_uri};
use crate::response::{IncomingResponse, Response};
use crate::version::Version;

#[cfg(feature = "http1")]
use crate::client::http1::upgrade::Upgraded;
#[cfg(feature = "http1")]
use crate::codec::http1::state::{Http1ConnState, Http1Health};
#[cfg(feature = "http2")]
use crate::codec::http2::connection::{Http2Connection, MuxState};

/// The negotiated protocol on a connection.
///
/// Returned by [`Connection::protocol()`] to indicate which HTTP version
/// was negotiated during connection establishment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// HTTP/1.1 (sequential request-response).
    Http1,
    /// HTTP/2 (each `send` allocates a new stream).
    Http2,
}

/// A sequential connection handle.
///
/// Acquired via [`Client::connection`](super::Client::connection). Supports
/// sequential request-response cycles — only one request can be in flight at
/// a time (enforced by `&mut self` on [`send`](Self::send)).
///
/// # Pool return on `Drop`
///
/// When this handle is dropped and a [`Pool`] is attached, an `Http1` socket
/// in [`Http1Health::Healthy`] state is returned to its origin's idle set via
/// [`pool::try_checkin_h1`] — the same helper used by [`Http1Body`'s
/// `Drop`](crate::body). Whichever of the two drops last (typically the
/// connection, since the body's `Bound`-lifetime forces it to drop first)
/// performs the checkin; the other sees `strong_count != 1` and skips.
///
/// HTTP/2 connections are registered eagerly when `attach_pool` is called
/// and remain in the pool independently of the [`Connection`] handle.
///
/// `S: SocketMethods` is required because `Drop` may need to interact with
/// the connection driver (via [`Http2Connection`]) carrying an
/// `Rc<Http2Connection<S>>`; Rust forces `Drop` impls to share trait bounds
/// with the struct definition. The extra `'static` lifetime bound lives
/// only on the `Drop` impl.
pub struct Connection<S: SocketMethods> {
    pub(crate) fields: ManuallyDrop<ConnectionFields<S>>,
}

/// Inner fields of [`Connection<S>`], wrapped in [`ManuallyDrop`] so that
/// `close()` can take ownership of them without invoking the `Drop` impl.
pub(crate) struct ConnectionFields<S: SocketMethods> {
    pub(crate) inner: ConnectionInner<S>,
    pub(crate) pool: Option<Weak<Pool<S>>>,
    pub(crate) pool_key: Option<Origin>,
    pub(crate) request_service: super::request_service::RequestService<S>,
}

pub(crate) enum ConnectionInner<S: SocketMethods> {
    #[cfg(feature = "http1")]
    Http1 {
        state: Rc<Http1ConnState<S>>,
        config: super::Http1Config,
    },
    #[cfg(feature = "http2")]
    Http2 { conn: Rc<Http2Connection<S>> },
}

impl<S: SocketMethods> Clone for ConnectionInner<S> {
    fn clone(&self) -> Self {
        match self {
            #[cfg(feature = "http1")]
            Self::Http1 { state, config } => Self::Http1 {
                state: state.clone(),
                config: config.clone(),
            },
            #[cfg(feature = "http2")]
            Self::Http2 { conn } => Self::Http2 { conn: conn.clone() },
        }
    }
}

/// Tuple returned by [`Connection::try_into_mux`] on a successful H2
/// extraction: the connection, plus the pool/key info that
/// `Connection::Drop` would have used, plus the request service.
#[cfg(feature = "http2")]
pub(crate) type MuxParts<S> = (
    Rc<Http2Connection<S>>,
    Option<Weak<Pool<S>>>,
    Option<Origin>,
    super::request_service::RequestService<S>,
);

impl<S: SocketMethods> fmt::Debug for Connection<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("protocol", &self.protocol())
            .finish_non_exhaustive()
    }
}

impl<S: SocketMethods + 'static> Drop for Connection<S> {
    fn drop(&mut self) {
        // SAFETY: This is the `Drop` impl; `self.fields` is not accessed again
        // after this point. Calling `take` exactly once is the standard
        // ManuallyDrop pattern (mirrors `CloseGuard::drop`).
        let ConnectionFields {
            inner,
            #[cfg(feature = "http1")]
            pool,
            #[cfg(not(feature = "http1"))]
                pool: _,
            #[cfg(feature = "http1")]
            pool_key,
            #[cfg(not(feature = "http1"))]
                pool_key: _,
            request_service: _,
        } = unsafe { ManuallyDrop::take(&mut self.fields) };
        match inner {
            #[cfg(feature = "http1")]
            ConnectionInner::Http1 { ref state, .. } => {
                pool::try_checkin_h1(state, pool, pool_key);
            }
            #[cfg(feature = "http2")]
            ConnectionInner::Http2 { conn } => {
                // Decrement the user-handle count. When the last handle
                // drops to 0, signal the driver task to send GOAWAY and
                // exit.
                if conn.remove_user_handle() == 0 {
                    conn.signal_shutdown();
                }
            }
        }
        // `fields` (and the inner `Rc`) drops at end-of-scope; if we were the
        // last reference and the state did not get checked into the pool,
        // dropping the `Rc` runs the inner socket's `Drop` (`CloseGuard`
        // for client sockets), closing the fd.
    }
}

impl<S: SocketMethods> Connection<S> {
    /// The protocol negotiated on this connection.
    pub fn protocol(&self) -> Protocol {
        match &self.fields.inner {
            #[cfg(feature = "http1")]
            ConnectionInner::Http1 { .. } => Protocol::Http1,
            #[cfg(feature = "http2")]
            ConnectionInner::Http2 { .. } => Protocol::Http2,
        }
    }
}

impl<S: SocketMethods> Connection<S> {
    /// Builds a `Connection` from prepared inner fields.
    fn from_fields(fields: ConnectionFields<S>) -> Self {
        Self {
            fields: ManuallyDrop::new(fields),
        }
    }

    /// Creates a connection from an HTTP/1.1 state (no pool attached yet).
    #[cfg(feature = "http1")]
    pub(crate) fn from_http1(
        state: Rc<Http1ConnState<S>>,
        config: super::Http1Config,
        request_service: super::request_service::RequestService<S>,
    ) -> Self {
        Self::from_fields(ConnectionFields {
            inner: ConnectionInner::Http1 { state, config },
            pool: None,
            pool_key: None,
            request_service,
        })
    }

    /// Creates a connection from an HTTP/2 driver-backed connection (no
    /// pool attached yet).
    #[cfg(feature = "http2")]
    pub(crate) fn from_http2(
        conn: Rc<Http2Connection<S>>,
        request_service: super::request_service::RequestService<S>,
    ) -> Self {
        conn.add_user_handle();
        Self::from_fields(ConnectionFields {
            inner: ConnectionInner::Http2 { conn },
            pool: None,
            pool_key: None,
            request_service,
        })
    }

    /// Creates a connection from a pool checkout result.
    ///
    /// `http1_config` is the [`super::Http1Config`] from the [`Client`] that
    /// owns the pool — it is propagated into the wrapped state so that
    /// per-client settings (header size limits, keep-alive default) survive
    /// across pool checkouts.
    pub(crate) fn from_checkout(
        checkout: pool::Checkout<S>,
        pool: &Rc<Pool<S>>,
        key: &Origin,
        #[cfg(feature = "http1")] http1_config: super::Http1Config,
        request_service: super::request_service::RequestService<S>,
    ) -> Self {
        let inner = match checkout {
            #[cfg(feature = "http1")]
            pool::Checkout::Http1(state) => ConnectionInner::Http1 {
                state,
                config: http1_config,
            },
            #[cfg(feature = "http2")]
            pool::Checkout::Http2(conn) => {
                conn.add_user_handle();
                ConnectionInner::Http2 { conn }
            }
        };
        Self::from_fields(ConnectionFields {
            inner,
            pool: Some(Rc::downgrade(pool)),
            pool_key: Some(key.clone()),
            request_service,
        })
    }

    /// Attaches pool information to this connection (for return on drop).
    pub(crate) fn attach_pool(&mut self, pool: &Rc<Pool<S>>, key: &Origin) {
        self.fields.pool = Some(Rc::downgrade(pool));
        self.fields.pool_key = Some(key.clone());

        // Register HTTP/2 connection in pool immediately (it's shared)
        #[cfg(feature = "http2")]
        if let ConnectionInner::Http2 { ref conn } = self.fields.inner
            && let Some(pool) = self.fields.pool.as_ref().and_then(Weak::upgrade)
        {
            pool.register_h2(key, conn.clone());
        }
    }

    /// Tries to extract the HTTP/2 connection (with the pool/key info
    /// that was attached for graceful-close routing).
    ///
    /// Returns `Err(self)` for an HTTP/1.1 connection, so the caller can
    /// just `drop(conn)` to let [`Connection::Drop`] run and re-checkin
    /// the H1 state through [`pool::try_checkin_h1`] without leaking
    /// the socket.
    ///
    /// On `Ok`, ownership of the connection + the pool weak / key passes
    /// to the caller — `Connection::Drop` will **not** run, mirroring the
    /// `ManuallyDrop` take-and-forget pattern used by [`Connection::close`].
    #[cfg(feature = "http2")]
    pub(crate) fn try_into_mux(mut self) -> Result<MuxParts<S>, Self> {
        if !matches!(self.fields.inner, ConnectionInner::Http2 { .. }) {
            return Err(self);
        }
        // SAFETY: confirmed Http2 arm above; take fields and forget self
        // so `Drop` does not run on already-moved data.
        let fields = unsafe { ManuallyDrop::take(&mut self.fields) };
        std::mem::forget(self);
        #[cfg(feature = "http1")]
        let ConnectionInner::Http2 { conn } = fields.inner else {
            unreachable!("matched Http2 arm above");
        };
        #[cfg(not(feature = "http1"))]
        let ConnectionInner::Http2 { conn } = fields.inner;
        // Decrement the user-handle bump from `from_http2` /
        // `from_checkout` — the consumer (typically
        // `MultiplexedConnection::new`) will re-increment if it wraps
        // the connection in another handle. We do NOT signal shutdown
        // here even if user_handles hits 0; the consumer is expected
        // to increment promptly. (`signal_shutdown` only fires on the
        // final drop after the consumer's handle drops.)
        conn.remove_user_handle();
        Ok((conn, fields.pool, fields.pool_key, fields.request_service))
    }

    /// Creates a request builder for the given method and URI.
    ///
    /// Returns a [`ConnectionRequest`] that writes the HTTP request line and
    /// headers directly into a pre-allocated buffer. Call
    /// [`.header(name, value)`](ConnectionRequest::header) to append headers,
    /// then [`.send(body)`](ConnectionRequest::send) to finalize and dispatch.
    ///
    /// The `&mut self` borrow ensures exclusive access — only one request can
    /// be in flight at a time on an HTTP/1.1 connection. The borrow propagates
    /// through to the response body: drop the response to release the
    /// connection for the next request.
    ///
    /// # URI handling
    ///
    /// The URI may be absolute (`http://host/path`) or a relative path
    /// (`/path`). When absolute, the scheme and authority are stripped for the
    /// request line (origin-form per RFC 9112), and the `Host` header is
    /// injected automatically from the authority. For relative URIs, the
    /// caller should ensure the `Host` header is set.
    pub fn request<'a>(&'a mut self, method: Method, uri: &'a str) -> ConnectionRequest<'a, S> {
        let (_authority, path) = split_uri(uri);

        let version = match &self.fields.inner {
            #[cfg(feature = "http1")]
            ConnectionInner::Http1 { .. } => Version::Http11,
            #[cfg(feature = "http2")]
            ConnectionInner::Http2 { .. } => Version::H2,
        };

        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, version);

        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }

        ConnectionRequest::from_connection(self, builder)
    }

    /// Shorthand for `self.request(Method::Get, uri)`.
    pub fn get<'a>(&'a mut self, uri: &'a str) -> ConnectionRequest<'a, S> {
        self.request(Method::Get, uri)
    }

    /// Shorthand for `self.request(Method::Post, uri)`.
    pub fn post<'a>(&'a mut self, uri: &'a str) -> ConnectionRequest<'a, S> {
        self.request(Method::Post, uri)
    }

    /// Shorthand for `self.request(Method::Put, uri)`.
    pub fn put<'a>(&'a mut self, uri: &'a str) -> ConnectionRequest<'a, S> {
        self.request(Method::Put, uri)
    }

    /// Shorthand for `self.request(Method::Delete, uri)`.
    pub fn delete<'a>(&'a mut self, uri: &'a str) -> ConnectionRequest<'a, S> {
        self.request(Method::Delete, uri)
    }

    /// Shorthand for `self.request(Method::Head, uri)`.
    pub fn head<'a>(&'a mut self, uri: &'a str) -> ConnectionRequest<'a, S> {
        self.request(Method::Head, uri)
    }

    pub(crate) async fn do_send(
        &mut self,
        request: OutgoingRequest<BoxBody<S>>,
    ) -> Result<IncomingResponse<BoundIncomingBody<'_, S>>, Report<ClientError>> {
        // Pre-checks: fail fast before entering the layer stack.
        match &self.fields.inner {
            #[cfg(feature = "http1")]
            ConnectionInner::Http1 { state, .. } => match state.health() {
                Http1Health::Healthy => {}
                Http1Health::DoNotReuse => {
                    tracing::debug!("H1 connection marked do-not-reuse, refusing send");
                    return Err(Report::new(ClientError::ConnectionClosing));
                }
                Http1Health::Poisoned => {
                    tracing::debug!("H1 connection poisoned, refusing send");
                    return Err(Report::new(ClientError::ConnectionPoisoned));
                }
            },
            #[cfg(feature = "http2")]
            ConnectionInner::Http2 { conn } => match conn.state() {
                MuxState::Active => {}
                MuxState::Draining | MuxState::Closed => {
                    tracing::debug!("H2 connection closing, refusing send");
                    return Err(Report::new(ClientError::ConnectionClosing));
                }
            },
        }

        let sendable = super::request_service::SendableRequest {
            conn_inner: self.fields.inner.clone(),
            #[cfg(feature = "http1")]
            pool: self.fields.pool.clone(),
            origin: self.fields.pool_key.clone(),
            request,
        };

        let work = self.fields.request_service.call(sendable).await?;
        let response = work.await?;
        let (parts, body) = response.into_parts();
        Ok(Response::from_parts(parts, BoundIncomingBody::new(body)))
    }

    /// Closes this connection gracefully and waits for the close to complete.
    ///
    /// HTTP/1.1: sends `close_notify` (for kTLS) and awaits the kernel close.
    ///
    /// HTTP/2: best-effort. `close()` consumes the [`Connection`] handle and
    /// looks at the inner `Rc<Http2Connection>`'s strong count to decide
    /// what to do:
    ///
    /// * **Sole owner (`strong_count == 1`)** — typical for unpooled
    ///   connections. Decrements the user-handle count to 0, which signals
    ///   the driver task to send `GOAWAY(NO_ERROR)` and exit.
    /// * **Pool + this handle (`strong_count == 2`)** — typical for a
    ///   pooled connection where the user wants to retire it explicitly.
    ///   Evicts the connection from the pool first (releasing the pool's
    ///   `Rc`), then proceeds as the sole-owner case.
    /// * **Shared (`strong_count > 2`)** — another `Connection<S>` from a
    ///   different `Client::connection()` call still has the connection
    ///   checked out (legitimate concurrent use). The close is a **no-op
    ///   `Ok(())`**: this handle gives up its `Rc`, the active sibling
    ///   handles continue to use the connection, and the eventual
    ///   last-handle drop runs the silent close. (`BoundIncomingBody`'s
    ///   `'conn` lifetime structurally prevents an outstanding body on
    ///   *this* connection at this point, so a refcount > 2 means another
    ///   `Connection<S>` — not a leaked body.)
    ///
    /// # Errors
    ///
    /// * [`ClientError::BodyOutstanding`] — HTTP/1 only: the inner
    ///   `Rc<Http1ConnState>` has more than one strong reference, which
    ///   for HTTP/1.1 always indicates an outstanding body or pool
    ///   sibling. (HTTP/2 silently no-ops when shared.)
    /// * [`ClientError::Io`] — the socket close itself failed.
    #[allow(clippy::unused_async)] // http1 arm awaits socket close; http2 arm does not
    pub async fn close(mut self) -> Result<(), Report<ClientError>> {
        // SAFETY: take fields and forget self so the `Drop` impl never runs
        // on already-moved data. Mirrors `CloseGuard::into_inner`.
        let fields = unsafe { ManuallyDrop::take(&mut self.fields) };
        std::mem::forget(self);
        match fields.inner {
            #[cfg(feature = "http1")]
            ConnectionInner::Http1 { state, .. } => {
                let state =
                    Rc::try_unwrap(state).map_err(|_| Report::new(ClientError::BodyOutstanding))?;
                state
                    .into_socket()
                    .close()
                    .await
                    .change_context(ClientError::Io)
            }
            #[cfg(feature = "http2")]
            ConnectionInner::Http2 { conn } => {
                // If the pool also holds the connection, evict its `Rc`.
                if Rc::strong_count(&conn) == 2
                    && let Some(weak_pool) = fields.pool.as_ref()
                    && let Some(key) = fields.pool_key.as_ref()
                    && let Some(pool) = weak_pool.upgrade()
                {
                    pool.evict_h2(key, &conn);
                }

                // Decrement user_handles and signal shutdown if last.
                // With the driver model, the driver owns the socket and
                // will run GOAWAY + close itself. We don't await the
                // socket close because the driver task does it.
                if conn.remove_user_handle() == 0 {
                    conn.signal_shutdown();
                }
                Ok(())
            }
        }
    }

    /// Sends an HTTP Upgrade request and returns the raw socket on success.
    ///
    /// This consumes the connection — after a successful upgrade, it no
    /// longer speaks HTTP. The returned [`Upgraded`] wraps the underlying
    /// socket (TCP or TLS) along with the 101 response headers for
    /// protocol-specific validation (e.g. `Sec-WebSocket-Accept`).
    ///
    /// # Protocol requirement
    ///
    /// HTTP Upgrade is an HTTP/1.1-only mechanism. Calling this on an HTTP/2
    /// connection returns [`ClientError::UpgradeOnHttp2`].
    ///
    /// # On rejection
    ///
    /// If the server responds with any status other than `101 Switching
    /// Protocols`, the connection is consumed and
    /// [`ClientError::UpgradeRejected`] is returned carrying the response
    /// head (status + headers, without body).
    ///
    /// # Errors
    ///
    /// Returns:
    ///
    /// * [`ClientError::UpgradeOnHttp2`] if the connection is HTTP/2.
    /// * [`ClientError::UpgradeRejected`] if the server responded with a
    ///   non-101 status.
    /// * [`ClientError::Io`] if an I/O error occurred during the exchange.
    /// * [`ClientError::HeaderTooLarge`] or [`ClientError::MalformedResponse`]
    ///   if the response headers cannot be parsed.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use rivio_http::prelude::*;
    /// use rivio_http::body::outgoing::BoxBody;
    /// use rivio_http::request_builder::{RequestBuilder, split_uri};
    ///
    /// #[rivio::main]
    /// async fn main() {
    ///     let client = Client::new();
    ///     let conn = client.connection("http://example.com/").await.unwrap();
    ///
    ///     let uri = "http://example.com/ws";
    ///     let (_, path) = split_uri(uri);
    ///     let buffer = rivio::alloc_io_buffer(512);
    ///     let mut builder = RequestBuilder::new(buffer, Method::Get, path, Version::Http11);
    ///     builder.header("host", b"example.com");
    ///     builder.header("upgrade", b"websocket");
    ///     builder.header("connection", b"upgrade");
    ///     builder.header("sec-websocket-version", b"13");
    ///     builder.header("sec-websocket-key", b"dGhlIHNhbXBsZSBub25jZQ==");
    ///     let request = builder.body(BoxBody::new(Empty));
    ///
    ///     let upgraded = conn.upgrade(request).await.unwrap();
    ///     // Use `upgraded.socket()` for the new protocol.
    /// }
    /// ```
    #[cfg(feature = "http1")]
    pub async fn upgrade(
        mut self,
        request: OutgoingRequest<BoxBody<S>>,
    ) -> Result<Upgraded<S>, Report<ClientError>> {
        // Validate HTTP/1.1 — upgrade is not meaningful on HTTP/2.
        if self.protocol() != Protocol::Http1 {
            tracing::debug!("Upgrade attempted on non-HTTP/1.1 connection, refusing");
            // Drop self normally (H2 shutdown path).
            return Err(Report::new(ClientError::UpgradeOnHttp2));
        }

        // Take ownership of inner fields and suppress the Drop impl.
        // SAFETY: same ManuallyDrop::take + forget pattern as `close()`.
        let fields = unsafe { ManuallyDrop::take(&mut self.fields) };
        std::mem::forget(self);

        // Discard pool references — upgraded sockets never return to pool.
        #[allow(irrefutable_let_patterns)]
        let ConnectionInner::Http1 { state, config } = fields.inner else {
            unreachable!("protocol() == Http1 verified above");
        };

        // Bypass the request service stack: upgrades consume the connection,
        // so concurrency/timeout layers are not meaningful here.
        super::http1::send_upgrade_request(state, &config, request).await
    }
}

#[cfg(test)]
#[cfg(all(feature = "http1", feature = "http2"))]
mod tests {
    use std::rc::{Rc, Weak};

    use super::*;
    use crate::body::outgoing::{BoxBody, Empty};
    use crate::client::http1::Http1Config;
    use crate::client::http2;
    use crate::client::pool::{Checkout, Pool, PoolConfig};
    use crate::client::request_service;
    use crate::origin::Origin;
    use crate::server::Http2Config;
    use crate::tests::utils::TestSocket;

    const SETTINGS: u8 = 0x4;
    const ACK: u8 = 0x1;

    #[allow(clippy::cast_possible_truncation)] // payload length always fits in 24 bits for test frames
    fn build_frame(frame_type: u8, frame_flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut frame = Vec::with_capacity(9 + len);
        frame.push((len >> 16) as u8);
        frame.push((len >> 8) as u8);
        frame.push(len as u8);
        frame.push(frame_type);
        frame.push(frame_flags);
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn test_request_service() -> request_service::RequestService<TestSocket> {
        rivio_service::util::SharedService::new(request_service::RawSendService)
    }

    fn make_h1_conn(socket: TestSocket) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        Connection::from_http1(state, Http1Config::default(), test_request_service())
    }

    fn http_response(status: u16, body: &str) -> Vec<u8> {
        if body.is_empty() {
            format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n").into_bytes()
        } else {
            format!(
                "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
        }
    }

    #[test_log::test]
    fn test_protocol_returns_http1() {
        let socket = TestSocket::new();
        let state = Rc::new(Http1ConnState::new(socket));
        let conn = Connection::from_http1(state, Http1Config::default(), test_request_service());
        assert_eq!(conn.protocol(), Protocol::Http1);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_protocol_returns_http2() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let conn_arc = http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap();
        let conn = Connection::from_http2(conn_arc, test_request_service());
        assert_eq!(conn.protocol(), Protocol::Http2);
    }

    /// Dropping the response body before it has been fully consumed must
    /// poison the connection so that a subsequent `send` on the same
    /// `Connection` fails fast with `ClientError::ConnectionPoisoned`
    /// instead of corrupting the next request's response.
    #[rivio::test(test = test_log::test)]
    async fn test_send_after_unconsumed_body_returns_poisoned() {
        let socket = TestSocket::new();
        // First response advertises 5 bytes but the user will only read 0
        // before dropping the body.
        socket.enqueue_recv(&http_response(200, "hello"));
        // Even if a second response was enqueued, it must not be parsed.
        socket.enqueue_recv(&http_response(200, "world"));

        let mut conn = make_h1_conn(socket);
        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();
        drop(response); // body is unconsumed → state.poison() in Drop

        let err = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap_err();
        assert!(matches!(
            err.current_context(),
            ClientError::ConnectionPoisoned
        ));
    }

    /// A successful first cycle whose response carries `Connection: close`
    /// retires the connection; the next `send` returns `ConnectionClosing`.
    #[rivio::test(test = test_log::test)]
    async fn test_send_after_connection_close_response_returns_closing() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        let mut conn = make_h1_conn(socket);
        let response = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();
        drop(response); // empty CL=0 → framing already Done, no poison

        let err = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap_err();
        assert!(matches!(
            err.current_context(),
            ClientError::ConnectionClosing
        ));
    }

    /// `Connection::close().await` returns `Ok(())` on a fully-consumed
    /// connection (the body Rc has already been dropped).
    #[rivio::test(test = test_log::test)]
    async fn test_close_after_consumed_body_succeeds() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, ""));
        let mut conn = make_h1_conn(socket);

        let _ = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();
        // CL=0 → body is already Done; dropping the response releases its Rc.

        conn.close().await.unwrap();
    }

    /// `Connection::close()` must reject when an outstanding `Rc` (e.g.
    /// recovered through internal APIs) keeps the state alive.
    #[rivio::test(test = test_log::test)]
    async fn test_close_with_outstanding_body_returns_body_outstanding() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, "hi"));
        let state = Rc::new(Http1ConnState::new(socket));
        let extra = state.clone(); // simulate an outstanding body / pool ref

        let conn = Connection::from_http1(state, Http1Config::default(), test_request_service());
        let err = conn.close().await.unwrap_err();
        assert!(matches!(
            err.current_context(),
            ClientError::BodyOutstanding
        ));
        drop(extra);
    }

    fn test_pool_key() -> Origin {
        "http://example.com".parse().unwrap()
    }

    /// Dropping a `Connection` whose state is `Healthy` and whose pool
    /// is attached returns the state to the idle set, where a subsequent
    /// `pool.checkout` finds the *same* `Rc<Http1ConnState>`.
    #[rivio::test(test = test_log::test)]
    async fn test_drop_returns_healthy_h1_to_pool() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, ""));
        let state = Rc::new(Http1ConnState::new(socket));
        let state_ptr = Rc::as_ptr(&state);

        // Build the connection, attach the pool, drive one cycle, then drop.
        {
            let mut conn =
                Connection::from_http1(state, Http1Config::default(), test_request_service());
            conn.attach_pool(&pool, &key);
            let _ = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
        }

        // The pool now holds the state. Verify by checking it out and
        // confirming pointer identity.
        let checked_out = pool
            .checkout(&key)
            .await
            .expect("pool should have an entry after Connection drop");
        match checked_out {
            Checkout::Http1(returned) => {
                assert_eq!(
                    Rc::as_ptr(&returned),
                    state_ptr,
                    "pool returned a different state than the one we checked in"
                );
            }
            Checkout::Http2(_) => panic!("unexpected H2 checkout"),
        }
    }

    /// Multiple acquire-use-checkin cycles via `Connection::from_checkout`
    /// reuse the *same* underlying state across iterations.
    #[rivio::test(test = test_log::test)]
    async fn test_multiple_pool_cycles_reuse_state() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        // The test owns a `Weak` so we can re-enqueue responses between
        // cycles without inflating the strong count (which would block
        // checkin) and without holding buffered bytes that would make
        // `is_socket_alive` reject the connection on the next checkout.
        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        let weak_state: Weak<Http1ConnState<TestSocket>> = Rc::downgrade(&state);
        let state_ptr = Rc::as_ptr(&state);

        // Helper: enqueue the next response on the wrapped socket. Briefly
        // upgrades the `Weak` and drops the upgraded `Rc` so the strong
        // count returns to its previous value.
        let enqueue_next = || {
            let strong = weak_state
                .upgrade()
                .expect("state alive while pool holds it");
            strong.socket().enqueue_recv(&http_response(200, ""));
        };

        // Cycle 1: register fresh connection.
        enqueue_next();
        {
            let mut conn =
                Connection::from_http1(state, Http1Config::default(), test_request_service());
            conn.attach_pool(&pool, &key);
            let _ = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
        }

        // Cycles 2..=4: each goes through pool checkout. Enqueue the next
        // response *after* checkout so the alive-probe sees an empty queue.
        for _ in 0..3 {
            let checkout = pool.checkout(&key).await.expect("pool should be populated");
            assert!(matches!(
                checkout,
                Checkout::Http1(ref s) if Rc::as_ptr(s) == state_ptr
            ));
            enqueue_next();
            let mut conn = Connection::from_checkout(
                checkout,
                &pool,
                &key,
                #[cfg(feature = "http1")]
                Http1Config::default(),
                test_request_service(),
            );
            let _ = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
        }
    }

    /// Server-side `Connection: close` marks the state `DoNotReuse`.
    /// Dropping the connection in that state must NOT return it to the pool.
    #[rivio::test(test = test_log::test)]
    async fn test_drop_does_not_reuse_state_skips_pool() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        let state = Rc::new(Http1ConnState::new(socket));

        {
            let mut conn =
                Connection::from_http1(state, Http1Config::default(), test_request_service());
            conn.attach_pool(&pool, &key);
            let _ = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
            // Connection now in DoNotReuse state.
        }

        assert!(
            pool.checkout(&key).await.is_none(),
            "DoNotReuse state must not be returned to the pool on Drop"
        );
    }

    /// A poisoned state (body dropped before completion) must NOT be
    /// returned to the pool by `Connection::Drop`.
    #[rivio::test(test = test_log::test)]
    async fn test_drop_poisoned_state_skips_pool() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        let socket = TestSocket::new();
        // CL=5 advertised but user drops the response body without reading
        // → body's Drop poisons the state.
        socket.enqueue_recv(&http_response(200, "hello"));
        let state = Rc::new(Http1ConnState::new(socket));

        {
            let mut conn =
                Connection::from_http1(state, Http1Config::default(), test_request_service());
            conn.attach_pool(&pool, &key);
            let response = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
            drop(response); // body unconsumed → state poisoned
            // conn drops at end of scope; Drop must NOT checkin.
        }

        assert!(
            pool.checkout(&key).await.is_none(),
            "Poisoned state must not be returned to the pool on Drop"
        );
    }

    /// A custom `Http1Config` (here: a tight `max_header_size`) is
    /// preserved across pool checkouts. Without the fix, the second cycle
    /// would silently revert to `Http1Config::default()` and accept the big
    /// response that the first cycle's small limit would reject.
    #[rivio::test(test = test_log::test)]
    async fn test_http1_config_preserved_across_pool_checkout() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        // Tight header limit — anything bigger fails with HeaderTooLarge.
        let small_config = Http1Config {
            max_header_size: 256,
            ..Http1Config::default()
        };

        let state = Rc::new(Http1ConnState::new(TestSocket::new()));
        let weak_state: Weak<Http1ConnState<TestSocket>> = Rc::downgrade(&state);

        // Cycle 1: small response that fits within the 256-byte limit.
        weak_state
            .upgrade()
            .unwrap()
            .socket()
            .enqueue_recv(&http_response(200, ""));
        {
            let mut conn =
                Connection::from_http1(state, small_config.clone(), test_request_service());
            conn.attach_pool(&pool, &key);
            let _ = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
        }

        // Cycle 2: enqueue a response whose headers do **not** terminate
        // (no `\r\n\r\n`). `parse_response` returns "incomplete", forcing
        // `receive_response_headers` to fall into the grow loop, which then
        // checks `peek_size >= config.max_header_size` — that check is the
        // only place `max_header_size` is observed. With the user's tight
        // 256-byte limit and the default 1 KiB initial peek, the very first
        // iteration trips it. With the bug (config silently reset to
        // default 64 KiB), the loop would keep growing.
        let checkout = pool.checkout(&key).await.expect("state should be in pool");
        let unterminated = format!("HTTP/1.1 200 OK\r\nX-Long: {}\r\n", "a".repeat(400));
        weak_state
            .upgrade()
            .unwrap()
            .socket()
            .enqueue_recv(unterminated.as_bytes());

        let mut conn =
            Connection::from_checkout(checkout, &pool, &key, small_config, test_request_service());
        let err = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap_err();
        assert!(
            matches!(err.current_context(), ClientError::HeaderTooLarge),
            "small max_header_size config must be preserved across pool checkout, got: {:?}",
            err.current_context()
        );
    }

    /// `PoolConfig::max_idle_per_origin = 0` disables pooling rather
    /// than the previous degenerate "always one entry" behaviour.
    #[rivio::test(test = test_log::test)]
    async fn test_pool_disabled_when_max_idle_zero() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig {
            max_idle_per_origin: 0,
            ..PoolConfig::default()
        }));
        let key = test_pool_key();

        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, ""));
        let state = Rc::new(Http1ConnState::new(socket));

        {
            let mut conn =
                Connection::from_http1(state, Http1Config::default(), test_request_service());
            conn.attach_pool(&pool, &key);
            let _ = conn
                .request(Method::Get, "http://example.com/")
                .send(Empty)
                .await
                .unwrap();
        }

        assert!(
            pool.checkout(&key).await.is_none(),
            "max_idle_per_origin=0 must disable pooling — no checkin should have happened"
        );
    }

    fn settings_frame_h2() -> Vec<u8> {
        build_frame(SETTINGS, 0, 0, &[])
    }
    fn settings_ack_h2() -> Vec<u8> {
        build_frame(SETTINGS, ACK, 0, &[])
    }

    /// Dropping a `Connection<Http2>` when it is the last user handle
    /// signals shutdown to the driver task; the driver then sends GOAWAY
    /// and exits. We can't observe the wire post-hoc reliably with the
    /// driver model (it may have already consumed the socket), so this
    /// test asserts only that `user_handles` decrements to 0 on drop.
    #[rivio::test(test = test_log::test)]
    async fn test_drop_h2_connection_decrements_handle_count() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame_h2());
        socket.enqueue_recv(&settings_ack_h2());

        let conn_arc = http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap();
        let conn_weak = Rc::downgrade(&conn_arc);

        let conn = Connection::from_http2(Rc::clone(&conn_arc), test_request_service());
        assert_eq!(conn_arc.user_handle_count(), 1);
        drop(conn);
        // After drop, user_handles is decremented back to 0.
        let observer = conn_weak.upgrade().expect("conn still alive via our Rc");
        assert_eq!(observer.user_handle_count(), 0);
        drop(conn_arc);
        drop(observer);
        // Yield to let the driver task observe shutdown_notify.
        let _ = rivio::time::Timer::new(std::time::Duration::ZERO).await;
    }

    /// `conn.close().await` on an HTTP/2 connection signals shutdown
    /// and returns `Ok(())`.
    #[rivio::test(test = test_log::test)]
    async fn test_close_h2_connection_returns_ok() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame_h2());
        socket.enqueue_recv(&settings_ack_h2());

        let conn_arc = http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap();
        let conn = Connection::from_http2(conn_arc, test_request_service());

        conn.close().await.unwrap();
    }

    /// `try_into_mux` on an HTTP/2 connection returns the inner
    /// `Rc<Http2Connection>` plus the pool/key info that `Drop` would
    /// have used.
    #[rivio::test(test = test_log::test)]
    async fn test_try_into_mux_http2_extracts_conn_and_pool_info() {
        let pool = Rc::new(Pool::<TestSocket>::new(PoolConfig::default()));
        let key: Origin = "https://example.com".parse().unwrap();

        let socket = TestSocket::new();
        socket.enqueue_recv(&settings_frame_h2());
        socket.enqueue_recv(&settings_ack_h2());
        let conn_arc = http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap();
        let conn_ptr = Rc::as_ptr(&conn_arc);

        let mut conn = Connection::from_http2(conn_arc, test_request_service());
        conn.attach_pool(&pool, &key);

        let (extracted, returned_pool, returned_key, _request_service) =
            conn.try_into_mux().unwrap();
        assert_eq!(Rc::as_ptr(&extracted), conn_ptr);
        assert!(returned_pool.is_some(), "pool weak must be passed through");
        assert_eq!(returned_key, Some(key));
    }

    /// `try_into_mux` on an HTTP/1 connection returns `Err(self)`. The
    /// caller drops the returned `Connection` so the standard
    /// `Connection::Drop` runs — `try_checkin_h1` returns the state to
    /// the pool instead of leaking the socket.
    #[rivio::test(test = test_log::test)]
    async fn test_try_into_mux_http1_preserves_connection_for_pool_checkin() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response(200, ""));
        let state = Rc::new(Http1ConnState::new(socket));
        let state_ptr = Rc::as_ptr(&state);

        let mut conn =
            Connection::from_http1(state, Http1Config::default(), test_request_service());
        conn.attach_pool(&pool, &key);
        let _ = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        let returned = conn
            .try_into_mux()
            .err()
            .expect("H1 connection must round-trip through Err");

        drop(returned);

        let checked_out = pool
            .checkout(&key)
            .await
            .expect("pool should have the state after Drop");
        match checked_out {
            Checkout::Http1(s) => assert_eq!(Rc::as_ptr(&s), state_ptr),
            Checkout::Http2(_) => panic!("unexpected H2 checkout"),
        }
    }

    /// Helper: builds an upgrade request using the zero-copy `RequestBuilder`.
    fn upgrade_request(
        uri: &str,
        headers: &[(&str, &str)],
    ) -> OutgoingRequest<BoxBody<TestSocket>> {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, Method::Get, path, Version::Http11);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        for (name, value) in headers {
            builder.header(name, value.as_bytes());
        }
        builder.body(BoxBody::new(Empty))
    }

    /// `Connection::upgrade()` on an HTTP/1.1 connection that receives 101
    /// successfully returns an `Upgraded` holding the raw socket.
    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_success_extracts_socket() {
        let socket = TestSocket::new();
        socket.enqueue_recv(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: upgrade\r\n\r\n",
        );
        let conn = make_h1_conn(socket);

        let request = upgrade_request(
            "http://example.com/ws",
            &[("Upgrade", "websocket"), ("Connection", "upgrade")],
        );

        let upgraded = conn.upgrade(request).await.unwrap();
        assert_eq!(upgraded.response_parts().status, 101);
    }

    /// `Connection::upgrade()` on an HTTP/2 connection fails immediately
    /// with `ClientError::UpgradeOnHttp2`.
    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_on_http2_returns_error() {
        let socket = TestSocket::new();
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        let conn_arc = http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap();
        let conn = Connection::from_http2(conn_arc, test_request_service());

        let request = upgrade_request(
            "http://example.com/ws",
            &[("Upgrade", "websocket"), ("Connection", "upgrade")],
        );

        let err = conn.upgrade(request).await.unwrap_err();
        assert!(matches!(err.current_context(), ClientError::UpgradeOnHttp2));
    }

    /// `Connection::upgrade()` when the server rejects (non-101 response)
    /// returns `ClientError::UpgradeRejected` with the response status.
    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_rejected_returns_response() {
        let socket = TestSocket::new();
        socket.enqueue_recv(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
        let conn = make_h1_conn(socket);

        let request = upgrade_request(
            "http://example.com/ws",
            &[("Upgrade", "websocket"), ("Connection", "upgrade")],
        );

        let err = conn.upgrade(request).await.unwrap_err();
        match err.current_context() {
            ClientError::UpgradeRejected(status) => {
                assert_eq!(*status, crate::status::StatusCode::from_u16(400).unwrap());
            }
            other => panic!("expected UpgradeRejected, got: {other:?}"),
        }
    }

    /// An upgrade on a pooled HTTP/1.1 connection does NOT return the
    /// socket to the pool (pool is discarded).
    #[rivio::test(test = test_log::test)]
    async fn test_upgrade_does_not_return_to_pool() {
        let pool: Rc<Pool<TestSocket>> = Rc::new(Pool::new(PoolConfig::default()));
        let key = test_pool_key();

        let socket = TestSocket::new();
        socket.enqueue_recv(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: upgrade\r\n\r\n",
        );
        let state = Rc::new(Http1ConnState::new(socket));

        let mut conn =
            Connection::from_http1(state, Http1Config::default(), test_request_service());
        conn.attach_pool(&pool, &key);

        let request = upgrade_request(
            "http://example.com/ws",
            &[("Upgrade", "websocket"), ("Connection", "upgrade")],
        );

        let _upgraded = conn.upgrade(request).await.unwrap();

        assert!(
            pool.checkout(&key).await.is_none(),
            "upgraded connection must not be returned to the pool"
        );
    }
}
