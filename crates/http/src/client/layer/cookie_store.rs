//! Cookie storage layer for automatic session persistence.
//!
//! [`CookieLayer`] wraps the inner service and automatically:
//! - Injects a `Cookie` header on outgoing requests with matching stored cookies
//! - Parses `Set-Cookie` headers from responses and stores them for future requests
//!
//! Cookie matching follows [RFC 6265](https://datatracker.ietf.org/doc/html/rfc6265):
//! domain/path matching, expiry handling, and Secure attribute enforcement.
//!
//! # Layer ordering with redirects
//!
//! Redirects are handled by [`Client::send()`](crate::client::Client) *outside* the
//! layer stack. Each redirect hop calls through the full service stack, so the cookie
//! layer naturally handles redirects: cookies set during a redirect response are stored,
//! and subsequent hops automatically include matching cookies.
//!
//! # Examples
//!
//! ```rust,no_run
//! use std::rc::Rc;
//! use rivio_http::prelude::*;
//! use rivio_http::client::layer::CookieLayer;
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::builder()
//!         .layer(CookieLayer::default_store())
//!         .build();
//!
//!     // First request: server sets a session cookie via Set-Cookie header
//!     let _resp = client.request(Method::Get, "http://example.com/login")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//!
//!     // Second request: the cookie layer automatically injects the Cookie header
//!     let _resp = client.request(Method::Get, "http://example.com/dashboard")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//! }
//! ```

use std::cell::RefCell;
use std::fmt;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use error_stack::Report;
use futures_util::future::FusedFuture;
use pin_project::pin_project;
use rivio::net::socket::SocketMethods;
use rivio_service::Service;
use rivio_service::layer::Layer;

use crate::body::incoming::IncomingBody;
use crate::client::error::ClientError;
use crate::client::request_service::SendableRequest;
use crate::origin::Origin;
use crate::response::IncomingResponse;

/// A name–value pair to be sent in a `Cookie` request header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CookieHeader {
    name: String,
    value: String,
}

impl CookieHeader {
    /// Returns the cookie name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the cookie value.
    pub fn value(&self) -> &str {
        &self.value
    }
}

/// Pluggable cookie backend.
///
/// All methods take `&self` because the store lives behind [`Rc`] and the
/// runtime is single-threaded (`!Send`). Implementations use interior
/// mutability (e.g. [`RefCell`]) for storage.
pub trait CookieStore {
    /// Returns an iterator of cookies matching the given request URL.
    ///
    /// Matching follows RFC 6265:
    /// - Domain matching (exact or subdomain)
    /// - Path matching (prefix with `/` boundary)
    /// - Secure attribute (only for HTTPS origins)
    /// - Expiry filtering (expired cookies are excluded)
    fn cookies_for_request<'a>(
        &'a self,
        origin: &Origin,
        path: &str,
    ) -> Box<dyn Iterator<Item = CookieHeader> + 'a>;

    /// Stores a cookie parsed from a `Set-Cookie` response header.
    ///
    /// The `request_origin` is used for domain validation — a cookie cannot
    /// set a domain it does not belong to. Malformed values are silently
    /// ignored.
    fn store_cookie(&self, raw_set_cookie: &[u8], request_origin: &Origin, request_path: &str);
}

struct StoredCookie {
    name: String,
    value: String,
    /// Lowercase effective domain.
    domain: String,
    path: String,
    /// Seconds since UNIX epoch; `None` = session cookie.
    expires_at: Option<u64>,
    secure: bool,
    /// `true` when no `Domain` attribute was set — only exact host matches.
    host_only: bool,
}

/// In-memory cookie store.
///
/// Stores cookies in a flat list with linear scanning. Suitable for
/// typical browser-like usage patterns (hundreds of cookies). The data is
/// stored inside the object itself (which is `!Send`), fitting the
/// thread-per-core architecture.
pub struct MemoryCookieStore {
    cookies: RefCell<Vec<StoredCookie>>,
}

impl MemoryCookieStore {
    /// Creates a new empty cookie store.
    pub fn new() -> Self {
        Self {
            cookies: RefCell::new(Vec::new()),
        }
    }
}

impl Default for MemoryCookieStore {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for MemoryCookieStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryCookieStore")
            .field("cookies", &self.cookies.borrow().len())
            .finish()
    }
}

impl CookieStore for MemoryCookieStore {
    fn cookies_for_request<'a>(
        &'a self,
        origin: &Origin,
        path: &str,
    ) -> Box<dyn Iterator<Item = CookieHeader> + 'a> {
        let now = now_secs();
        let host = origin.host().to_ascii_lowercase();
        let is_secure = origin.is_tls();
        let path = path.to_owned();

        // Collect matching cookies. We borrow the RefCell once and collect
        // to avoid holding the borrow across the returned iterator.
        let cookies = self.cookies.borrow();
        let matched: Vec<CookieHeader> = cookies
            .iter()
            .filter(|c| {
                // Expiry check
                if let Some(exp) = c.expires_at
                    && exp <= now
                {
                    return false;
                }
                // Secure check
                if c.secure && !is_secure {
                    return false;
                }
                // Domain check
                if c.host_only {
                    if c.domain != host {
                        return false;
                    }
                } else if !domain_matches(&host, &c.domain) {
                    return false;
                }
                // Path check
                path_matches(&path, &c.path)
            })
            .map(|c| CookieHeader {
                name: c.name.clone(),
                value: c.value.clone(),
            })
            .collect();

        Box::new(matched.into_iter())
    }

    fn store_cookie(&self, raw_set_cookie: &[u8], request_origin: &Origin, request_path: &str) {
        let Ok(raw_str) = std::str::from_utf8(raw_set_cookie) else {
            return;
        };

        let Ok(parsed) = cookie::Cookie::parse(raw_str) else {
            return;
        };

        let name = parsed.name().to_owned();
        let value = parsed.value().to_owned();
        let request_host = request_origin.host().to_ascii_lowercase();

        // Domain attribute handling (RFC 6265 §5.3 step 5-6)
        let (domain, host_only) = match parsed.domain() {
            Some(d) => {
                let mut effective = d.to_ascii_lowercase();
                // Strip leading dot (legacy behavior)
                if effective.starts_with('.') {
                    effective = effective[1..].to_owned();
                }
                // Domain must match request host
                if !domain_matches(&request_host, &effective) {
                    return; // Reject: cookie domain doesn't match request
                }
                (effective, false)
            }
            None => (request_host, true),
        };

        // Path attribute (RFC 6265 §5.3 step 7)
        let path = match parsed.path() {
            Some(p) if p.starts_with('/') => p.to_owned(),
            _ => default_path(request_path),
        };

        // Expiry: Max-Age takes priority over Expires (RFC 6265 §5.3 step 3-4)
        let expires_at = if let Some(max_age) = parsed.max_age() {
            let secs = max_age.whole_seconds();
            if secs <= 0 {
                Some(0) // Expire immediately → will be filtered on next request
            } else {
                Some(now_secs().saturating_add(secs.unsigned_abs()))
            }
        } else if let Some(expires) = parsed.expires_datetime() {
            // Convert OffsetDateTime to seconds since epoch
            let ts = expires.unix_timestamp();
            Some(u64::try_from(ts).unwrap_or(0))
        } else {
            None // Session cookie
        };

        let secure = parsed.secure().unwrap_or(false);

        let new_cookie = StoredCookie {
            name,
            value,
            domain,
            path,
            expires_at,
            secure,
            host_only,
        };

        // Replace existing cookie with same (name, domain, path)
        let mut cookies = self.cookies.borrow_mut();
        cookies.retain(|c| {
            !(c.name == new_cookie.name
                && c.domain == new_cookie.domain
                && c.path == new_cookie.path)
        });
        cookies.push(new_cookie);
    }
}

/// A layer that provides automatic cookie management.
///
/// Wraps the inner service to inject `Cookie` headers on outgoing requests
/// and store `Set-Cookie` headers from responses.
///
/// # Examples
///
/// ```rust,no_run
/// use std::rc::Rc;
/// use rivio_http::prelude::*;
/// use rivio_http::client::layer::{CookieLayer, MemoryCookieStore};
///
/// #[rivio::main]
/// async fn main() {
///     // Use the built-in in-memory store:
///     let client = Client::builder()
///         .layer(CookieLayer::default_store())
///         .build();
///
///     // Or bring your own store:
///     let store = Rc::new(MemoryCookieStore::new());
///     let client = Client::builder()
///         .layer(CookieLayer::new(store))
///         .build();
/// }
/// ```
pub struct CookieLayer<Store = MemoryCookieStore> {
    store: Rc<Store>,
}

impl<Store: fmt::Debug> fmt::Debug for CookieLayer<Store> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CookieLayer")
            .field("store", &self.store)
            .finish()
    }
}

impl<Store> CookieLayer<Store> {
    /// Creates a new cookie layer backed by the given store.
    pub fn new(store: Rc<Store>) -> Self {
        Self { store }
    }
}

impl CookieLayer<MemoryCookieStore> {
    /// Creates a new cookie layer with a default in-memory store.
    pub fn default_store() -> Self {
        Self {
            store: Rc::new(MemoryCookieStore::new()),
        }
    }
}

impl<S, Store> Layer<S> for CookieLayer<Store> {
    type Service = CookieService<S, Store>;

    fn layer(self, inner: S) -> Self::Service {
        CookieService {
            inner,
            store: self.store,
        }
    }
}

/// Service that manages cookies around the inner request service.
///
/// Created by [`CookieLayer`]. See its documentation for usage details.
pub struct CookieService<S, Store = MemoryCookieStore> {
    inner: S,
    store: Rc<Store>,
}

impl<S: fmt::Debug, Store: fmt::Debug> fmt::Debug for CookieService<S, Store> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CookieService")
            .field("inner", &self.inner)
            .field("store", &self.store)
            .finish()
    }
}

impl<S, Socket, Store> Service<SendableRequest<Socket>> for CookieService<S, Store>
where
    Socket: SocketMethods + 'static,
    S: Service<
            SendableRequest<Socket>,
            Response = IncomingResponse<IncomingBody<Socket>>,
            Error = Report<ClientError>,
        >,
    S::Future: 'static,
    Store: CookieStore + 'static,
{
    type Response = IncomingResponse<IncomingBody<Socket>>;
    type Error = Report<ClientError>;
    type Future = CookieFuture<S::Future, Store>;

    async fn call(&self, mut req: SendableRequest<Socket>) -> Result<Self::Future, Self::Error> {
        let origin = req.origin.clone();
        let path = extract_path(&req);

        // Inject Cookie header for matching cookies
        if let Some(ref origin) = origin {
            let mut header_buf = String::new();
            for cookie in self.store.cookies_for_request(origin, &path) {
                if !header_buf.is_empty() {
                    header_buf.push_str("; ");
                }
                header_buf.push_str(cookie.name());
                header_buf.push('=');
                header_buf.push_str(cookie.value());
            }
            if !header_buf.is_empty() {
                req.request.append_header("cookie", header_buf.as_bytes());
            }
        }

        let fut = self.inner.call(req).await?;
        Ok(CookieFuture {
            inner: fut,
            store: self.store.clone(),
            origin,
            path,
        })
    }
}

/// Future that intercepts the response to store `Set-Cookie` headers.
#[must_use = "futures do nothing unless polled"]
#[pin_project]
pub struct CookieFuture<Fut, Store> {
    #[pin]
    inner: Fut,
    store: Rc<Store>,
    origin: Option<Origin>,
    path: String,
}

impl<Fut, Store> fmt::Debug for CookieFuture<Fut, Store> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CookieFuture").finish_non_exhaustive()
    }
}

impl<Fut, Socket, Store> std::future::Future for CookieFuture<Fut, Store>
where
    Socket: SocketMethods,
    Fut: std::future::Future<
            Output = Result<IncomingResponse<IncomingBody<Socket>>, Report<ClientError>>,
        >,
    Store: CookieStore,
{
    type Output = Result<IncomingResponse<IncomingBody<Socket>>, Report<ClientError>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(response)) => {
                if let Some(origin) = this.origin.as_ref() {
                    for set_cookie in response.headers().get_all("set-cookie") {
                        this.store.store_cookie(set_cookie, origin, this.path);
                    }
                }
                Poll::Ready(Ok(response))
            }
        }
    }
}

impl<Fut, Socket, Store> FusedFuture for CookieFuture<Fut, Store>
where
    Socket: SocketMethods,
    Fut: FusedFuture<Output = Result<IncomingResponse<IncomingBody<Socket>>, Report<ClientError>>>,
    Store: CookieStore,
{
    fn is_terminated(&self) -> bool {
        self.inner.is_terminated()
    }
}

/// RFC 6265 §5.1.3: domain matching.
///
/// Returns `true` if `request_host` exactly equals `cookie_domain` or if
/// `request_host` ends with `.{cookie_domain}` (and `request_host` is not an
/// IP address).
fn domain_matches(request_host: &str, cookie_domain: &str) -> bool {
    if request_host == cookie_domain {
        return true;
    }
    // request_host must end with ".{cookie_domain}"
    if request_host.ends_with(cookie_domain)
        && request_host.as_bytes()[request_host.len() - cookie_domain.len() - 1] == b'.'
        && !is_ip_address(request_host)
    {
        return true;
    }
    false
}

/// RFC 6265 §5.1.4: path matching.
///
/// The request path matches the cookie path if:
/// - They are identical, or
/// - The cookie path is a prefix of the request path and either
///   the cookie path ends with `/` or the character following the prefix
///   in the request path is `/`.
fn path_matches(request_path: &str, cookie_path: &str) -> bool {
    if request_path == cookie_path {
        return true;
    }
    if request_path.starts_with(cookie_path) {
        if cookie_path.ends_with('/') {
            return true;
        }
        if request_path.as_bytes().get(cookie_path.len()) == Some(&b'/') {
            return true;
        }
    }
    false
}

/// RFC 6265 §5.1.4: default-path algorithm.
///
/// 1. If the request path is empty or does not start with `/`, return `/`.
/// 2. If the path contains only one `/`, return `/`.
/// 3. Return the path up to (but not including) the rightmost `/`.
fn default_path(request_path: &str) -> String {
    if !request_path.starts_with('/') {
        return "/".to_owned();
    }
    match request_path.rfind('/') {
        Some(0) | None => "/".to_owned(),
        Some(pos) => request_path[..pos].to_owned(),
    }
}

/// Heuristic to detect IP addresses (v4 and v6) to prevent domain-matching
/// against numeric hosts.
fn is_ip_address(host: &str) -> bool {
    // IPv6 addresses contain colons; IPv4 addresses are all digits and dots
    host.contains(':') || host.chars().all(|c| c.is_ascii_digit() || c == '.')
}

fn extract_path<S: SocketMethods>(req: &SendableRequest<S>) -> String {
    let uri = req.request.uri();
    let path = uri.path();
    if path.is_empty() {
        "/".to_owned()
    } else {
        path.to_owned()
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use std::fmt::Write;
    use std::rc::Rc;

    use crate::body::outgoing::Empty;
    use crate::client::connection::Connection;
    use crate::client::http1::Http1Config;
    use crate::client::request_service::{RawSendService, RequestService};
    use crate::codec::http1::state::Http1ConnState;
    use crate::method::Method;
    use crate::tests::utils::TestSocket;

    use super::*;

    fn http_response(status: u16) -> Vec<u8> {
        format!("HTTP/1.1 {status} OK\r\nContent-Length: 0\r\n\r\n").into_bytes()
    }

    fn http_response_with_set_cookie(status: u16, cookies: &[&str]) -> Vec<u8> {
        let mut resp = format!("HTTP/1.1 {status} OK\r\n");
        for c in cookies {
            let _ = write!(resp, "Set-Cookie: {c}\r\n");
        }
        resp.push_str("Content-Length: 0\r\n\r\n");
        resp.into_bytes()
    }

    fn make_cookie_service(store: Rc<MemoryCookieStore>) -> RequestService<TestSocket> {
        rivio_service::util::SharedService::new(CookieLayer::new(store).layer(RawSendService))
    }

    fn make_conn_with_service(
        socket: TestSocket,
        request_service: RequestService<TestSocket>,
    ) -> Connection<TestSocket> {
        let state = Rc::new(Http1ConnState::new(socket));
        let mut conn = Connection::from_http1(state, Http1Config::default(), request_service);
        conn.fields.pool_key = Some("http://example.com".parse().unwrap());
        conn
    }

    #[test_log::test]
    fn test_exact_domain_match() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        store.store_cookie(b"session=abc123", &origin, "/");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/").collect();
        assert_eq!(cookies.len(), 1, "should match exact domain");
        assert_eq!(cookies[0].name(), "session");
        assert_eq!(cookies[0].value(), "abc123");
    }

    #[test_log::test]
    fn test_subdomain_match() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        store.store_cookie(b"id=1; Domain=example.com", &origin, "/");

        let sub: Origin = "http://sub.example.com".parse().unwrap();
        let cookies: Vec<_> = store.cookies_for_request(&sub, "/").collect();
        assert_eq!(cookies.len(), 1, "domain cookie should match subdomain");
        assert_eq!(cookies[0].name(), "id");
    }

    #[test_log::test]
    fn test_host_only_rejects_subdomain() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        // No Domain attribute → host-only
        store.store_cookie(b"id=1", &origin, "/");

        let sub: Origin = "http://sub.example.com".parse().unwrap();
        let cookies: Vec<_> = store.cookies_for_request(&sub, "/").collect();
        assert!(
            cookies.is_empty(),
            "host-only cookie must not match subdomain"
        );
    }

    #[test_log::test]
    fn test_path_prefix_match() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        store.store_cookie(b"token=x; Path=/api", &origin, "/api");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/api/users").collect();
        assert_eq!(cookies.len(), 1, "cookie path /api should match /api/users");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/other").collect();
        assert!(
            cookies.is_empty(),
            "cookie path /api should not match /other"
        );
    }

    #[test_log::test]
    fn test_path_boundary() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        store.store_cookie(b"token=x; Path=/app", &origin, "/app");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/application").collect();
        assert!(
            cookies.is_empty(),
            "cookie path /app must not match /application (no / boundary)"
        );

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/app/page").collect();
        assert_eq!(
            cookies.len(),
            1,
            "cookie path /app should match /app/page (/ boundary)"
        );
    }

    #[test_log::test]
    fn test_secure_flag_https_only() {
        let store = MemoryCookieStore::new();
        let https: Origin = "https://example.com".parse().unwrap();

        store.store_cookie(b"secret=val; Secure", &https, "/");

        let cookies: Vec<_> = store.cookies_for_request(&https, "/").collect();
        assert_eq!(cookies.len(), 1, "secure cookie should match HTTPS origin");

        let http: Origin = "http://example.com".parse().unwrap();
        let cookies: Vec<_> = store.cookies_for_request(&http, "/").collect();
        assert!(
            cookies.is_empty(),
            "secure cookie must not match HTTP origin"
        );
    }

    #[test_log::test]
    fn test_expiry_filters_expired() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        // Max-Age=0 means expire immediately
        store.store_cookie(b"gone=yes; Max-Age=0", &origin, "/");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/").collect();
        assert!(cookies.is_empty(), "expired cookie should be excluded");
    }

    #[test_log::test]
    fn test_cookie_replacement() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        store.store_cookie(b"key=old", &origin, "/");
        store.store_cookie(b"key=new", &origin, "/");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/").collect();
        assert_eq!(
            cookies.len(),
            1,
            "should have exactly one cookie after replacement"
        );
        assert_eq!(cookies[0].value(), "new", "value should be the replacement");
    }

    #[test_log::test]
    fn test_cross_origin_domain_rejected() {
        let store = MemoryCookieStore::new();
        let origin: Origin = "http://example.com".parse().unwrap();

        // Attempt to set a cookie for a different domain
        store.store_cookie(b"evil=1; Domain=evil.com", &origin, "/");

        let evil: Origin = "http://evil.com".parse().unwrap();
        let cookies: Vec<_> = store.cookies_for_request(&evil, "/").collect();
        assert!(
            cookies.is_empty(),
            "cookie with mismatched domain must be rejected"
        );

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/").collect();
        assert!(
            cookies.is_empty(),
            "rejected cookie should not be stored at all"
        );
    }

    #[test_log::test]
    fn test_default_path_algorithm() {
        assert_eq!(default_path("/a/b/c"), "/a/b");
        assert_eq!(default_path("/"), "/");
        assert_eq!(default_path(""), "/");
        assert_eq!(default_path("no-slash"), "/");
        assert_eq!(default_path("/single"), "/");
    }

    #[test_log::test]
    fn test_domain_matches_logic() {
        assert!(domain_matches("example.com", "example.com"));
        assert!(domain_matches("sub.example.com", "example.com"));
        assert!(!domain_matches("notexample.com", "example.com"));
        assert!(!domain_matches("example.com", "sub.example.com"));
        // IP addresses should not domain-match
        assert!(!domain_matches("192.168.1.1", "168.1.1"));
    }

    #[test_log::test]
    fn test_path_matches_logic() {
        assert!(path_matches("/", "/"));
        assert!(path_matches("/api/users", "/api"));
        assert!(path_matches("/api/", "/api/"));
        assert!(!path_matches("/application", "/app"));
        assert!(path_matches("/app/x", "/app"));
        assert!(path_matches("/app", "/app"));
    }

    /// Response with Set-Cookie stores the cookie; subsequent request gets Cookie header.
    #[rivio::test(test = test_log::test)]
    async fn test_injects_cookie_header() {
        let store = Rc::new(MemoryCookieStore::new());
        let svc = make_cookie_service(store.clone());

        // First request: response sets a cookie
        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response_with_set_cookie(
            200,
            &["session=abc; Path=/"],
        ));
        socket.enqueue_recv(&http_response(200));

        let mut conn = make_conn_with_service(socket.clone(), svc);

        let _resp = conn
            .request(Method::Get, "http://example.com/")
            .send(Empty)
            .await
            .unwrap();

        // Second request: should have Cookie header
        let _resp = conn
            .request(Method::Get, "http://example.com/page")
            .send(Empty)
            .await
            .unwrap();

        let sent = String::from_utf8_lossy(&socket.sent_bytes()).into_owned();
        assert!(
            sent.contains("cookie: session=abc"),
            "expected cookie header in second request, got:\n{sent}"
        );
    }

    /// Set-Cookie headers are parsed and stored from the response.
    #[rivio::test(test = test_log::test)]
    async fn test_stores_set_cookie_from_response() {
        let store = Rc::new(MemoryCookieStore::new());
        let svc = make_cookie_service(store.clone());

        let socket = TestSocket::new();
        socket.enqueue_recv(&http_response_with_set_cookie(
            200,
            &["a=1; Path=/", "b=2; Path=/api"],
        ));

        let mut conn = make_conn_with_service(socket, svc);

        let _resp = conn
            .request(Method::Get, "http://example.com/test")
            .send(Empty)
            .await
            .unwrap();

        let origin: Origin = "http://example.com".parse().unwrap();
        let cookies: Vec<_> = store.cookies_for_request(&origin, "/").collect();
        assert_eq!(cookies.len(), 1, "only 'a' matches path /");

        let cookies: Vec<_> = store.cookies_for_request(&origin, "/api/v1").collect();
        assert_eq!(cookies.len(), 2, "both 'a' and 'b' match path /api/v1");
    }

    /// Cookies for one domain are not sent to a different domain.
    #[rivio::test(test = test_log::test)]
    async fn test_no_cookie_for_different_domain() {
        let store = Rc::new(MemoryCookieStore::new());

        let origin_a: Origin = "http://a.com".parse().unwrap();
        store.store_cookie(b"x=1", &origin_a, "/");

        let origin_b: Origin = "http://b.com".parse().unwrap();
        let cookies: Vec<_> = store.cookies_for_request(&origin_b, "/").collect();
        assert!(
            cookies.is_empty(),
            "cookie for a.com must not be sent to b.com"
        );
    }
}
