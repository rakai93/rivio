# HTTP

HTTP/1.1 and HTTP/2 client and server.

## What Is rivio-http?

`rivio-http` provides HTTP client and server implementations built on
rivio's io_uring-based runtime. Both client and server support HTTP/1.1
and HTTP/2 with zero-copy I/O. The client performs automatic protocol
negotiation via ALPN; the server dispatches connections based on the
negotiated protocol.

The crate is feature-gated: you enable exactly the capabilities you need.

## Feature Matrix

| Feature | Description |
|---------|-------------|
| `client` | HTTP client (`Client`) |
| `server` | HTTP server (`serve`, `serve_http1`, `serve_http2`) |
| `http1` | HTTP/1.1 protocol support |
| `http2` | HTTP/2 protocol support (requires `tls`) |
| `tls` | TLS support via rivio-ktls |
| `json` | JSON request/response helpers via `send_json` / `.json()` / `.json_body()` |
| `xml` | XML request/response helpers via `send_xml` / `.xml()` / `.xml_body()` |
| `form` | URL-encoded form body helper via `send_form` / `.form()` / `.form_body()` |
| `cookie-store` | Automatic cookie persistence layer |
| `router` | Regex-based request router |
| `mime-guess` | MIME type guessing for file serving |
| `proxy` | HTTP CONNECT proxy support |
| `aws_lc_rs` | AWS-LC as the TLS crypto backend |
| `ring` | ring as the TLS crypto backend |
| `full` | All of the above |

**Constraints**: HTTP/2 cleartext (h2c) is not supported — `http2` requires
`tls` (for ALPN-based negotiation).

## Client: Making HTTP Requests

### Basic Usage

`Client` is the entry point for sending HTTP requests. It handles DNS
resolution, TCP connection, optional TLS handshake, and HTTP version
negotiation:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::new();

    let response = client.get("http://example.com/")
        .send(Empty)
        .await
        .unwrap();
    println!("Status: {}", response.status());
}
```

Convenience methods are available for all common HTTP methods:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::new();

    let _get    = client.get("http://example.com/").send(Empty).await;
    let _post   = client.post("http://example.com/data").send(Full::from(b"body".as_slice())).await;
    let _put    = client.put("http://example.com/item/1").send(Empty).await;
    let _delete = client.delete("http://example.com/item/1").send(Empty).await;
    let _head   = client.head("http://example.com/").send(Empty).await;
}
```

### Custom Headers

Append headers to any request before sending:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::new();
    let mut request = client.get("http://api.example.com/data");
    request.header("authorization", b"Bearer my-token");
    request.header("accept", b"application/json");
    let response = request.send(Empty).await.unwrap();
}
```

### JSON Requests and Responses

The `json` feature provides traits for ergonomic JSON handling on both client
and server:

```rust,no_run
use rivio_http::prelude::*;

#[derive(serde::Serialize)]
struct CreateUser {
    name: String,
    email: String,
}

#[derive(serde::Deserialize)]
struct User {
    id: u64,
    name: String,
}

#[rivio::main]
async fn main() {
    let client = Client::new();

    // Send JSON body (sets Content-Type: application/json automatically)
    let payload = CreateUser { name: "Alice".into(), email: "alice@example.com".into() };
    let mut conn = client.connection("http://api.example.com/").await.unwrap();
    let response = conn.post("http://api.example.com/users").send_json(&payload).await.unwrap();

    // Deserialize JSON response body
    let user: User = response.json().await.unwrap();
    println!("Created user {} with id {}", user.name, user.id);
}
```

On the server side, `JsonBody` and `JsonResponseBody` are available on
`IncomingRequest` and `ResponseBuilder` respectively:

```rust,no_run
use rivio_http::prelude::*;

#[derive(serde::Deserialize, serde::Serialize)]
struct Item { id: u64 }

async fn handler(
    req: IncomingRequest<IncomingBody<impl rivio::prelude::SocketMethods>>,
) -> Result<OutgoingResponse<Full<rivio::memory::io::UsingIoBufferWrite>>, error_stack::Report<BodyError>> {
    let item: Item = req.json().await?;
    ResponseBuilder::new(StatusCode::OK).json_body(&item)
}
```

### URL-Encoded Form Data

The `form` feature provides traits for form-encoded bodies:

```rust,no_run
use rivio_http::prelude::*;

#[derive(serde::Serialize)]
struct LoginForm {
    username: String,
    password: String,
}

#[rivio::main]
async fn main() {
    let client = Client::new();
    let form = LoginForm { username: "user".into(), password: "pass".into() };
    let mut conn = client.connection("http://example.com/").await.unwrap();
    let _response = conn.post("http://example.com/login").send_form(&form).await.unwrap();
}
```

On the server side, use `FormBody` on incoming requests and `FormResponseBody`
on `ResponseBuilder`:

```rust,no_run
use rivio_http::prelude::*;

#[derive(serde::Deserialize)]
struct LoginForm { username: String, password: String }

async fn handler(
    req: IncomingRequest<IncomingBody<impl rivio::prelude::SocketMethods>>,
) -> Result<OutgoingResponse<Full<rivio::uring::op::UsingBuf<&'static [u8]>>>, error_stack::Report<BodyError>> {
    let _form: LoginForm = req.form().await?;
    Ok(Response::ok(Full::from(b"OK".as_slice())))
}
```

`form_body` serializes via `serde_urlencoded` and sets
`Content-Type: application/x-www-form-urlencoded`.

### Multipart Form Data

For file uploads and mixed-content forms, use `MultipartBuilder`:

```rust,no_run
use rivio::memory::io::IoBuffer;
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::new();

    let body = MultipartBuilder::new()
        .text("field", "value")
        .part(
            Part::new("avatar")
                .filename("photo.png")
                .content_type("image/png")
                .body(IoBuffer::copy_from_slice(b"PNG data here"))
        )
        .build()
        .await
        .unwrap();

    // Must set the Content-Type header with the boundary
    let content_type = body.content_type_value();

    // Multipart bodies are not Clone, so use a connection handle
    // (see "Connection Handles" below for details on this API).
    let mut conn = client.connection("http://example.com/").await.unwrap();
    let mut request = conn.request(Method::Post, "http://example.com/upload");
    request.header("content-type", content_type.as_bytes());
    let response = request.send(body).await.unwrap();
}
```

`Part` can be constructed directly for custom headers:

```rust,no_run
use rivio::memory::io::IoBuffer;
use rivio_http::body::outgoing::{MultipartBuilder, Part};

#[rivio::main]
async fn main() {
    let body = MultipartBuilder::new()
        .part(
            Part::new("metadata")
                .content_type("application/json")
                .body(IoBuffer::copy_from_slice(b"{\"key\":\"value\"}"))
        )
        .text("description", "A file upload")
        .build()
        .await
        .unwrap();
}
```

### TLS Configuration

When the `tls` feature is enabled, the client automatically negotiates TLS
for `https://` URIs:

```rust,no_run
use std::sync::Arc;

use rivio_http::prelude::*;
use rivio_ktls::rustls::{self, ClientConfig, RootCertStore};

#[rivio::main]
async fn main() {
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut client_config = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    // Required: enable secret extraction so kTLS can install session keys.
    client_config.enable_secret_extraction = true;
    let custom_config = Arc::new(client_config);

    let mut builder = Client::builder();
    builder.tls_config(custom_config);
    let client = builder.build();

    let response = client.get("https://example.com/")
        .send(Empty)
        .await
        .unwrap();
}
```

The client uses a type-state pattern for TLS policy:
- `Client<NoTls>` — TLS disabled, only `http://` works
- `Client` (default, uses `MaybeTls`) — TLS for `https://`, plain for `http://`
- `Client<ForceTls>` — TLS required for all connections

Force HTTPS-only via `ClientBuilder::https_only()`:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .https_only()
        .build();
    // All requests use TLS regardless of URI scheme.
}
```

### Protocol Negotiation

With TLS enabled, ALPN negotiation determines the HTTP version:
- Server offers `h2` → HTTP/2 connection
- Server offers `http/1.1` → HTTP/1.1 connection
- No ALPN → defaults to HTTP/1.1

### Connection Pooling

Enable connection pooling to reuse connections across requests. Idle HTTP/1.1
sockets are cached per origin, and HTTP/2 connections are multiplexed
automatically:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .pool(PoolConfig::default())
        .build();

    // Both requests may reuse the same connection.
    let r1 = client.get("http://example.com/a").send(Empty).await.unwrap();
    drop(r1);
    let r2 = client.get("http://example.com/b").send(Empty).await.unwrap();
}
```

`PoolConfig` options:
- `max_idle_per_origin` — maximum idle HTTP/1.1 connections per origin (default: 8)
- `idle_timeout` — how long idle connections survive before eviction (default: 90s)
- `max_h2_connections` — maximum HTTP/2 connections per origin (default: 1)

When pooling is enabled:
- HTTP/1.1: completed response bodies return the socket to the pool via `Drop`
- HTTP/2: connections remain pooled; each request uses a new stream

### Connection Handles

For explicit connection management — or when sending non-`Clone` body types
like `Multipart` or `StreamBody` — use `Client::connection()` to acquire
a sequential handle:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .pool(PoolConfig::default())
        .build();

    // Acquire a connection (from pool or freshly established).
    let mut conn = client.connection("http://example.com/").await.unwrap();

    // Sequential requests — must drop the response before the next send.
    let resp = conn.request(Method::Get, "http://example.com/first").send(Empty).await.unwrap();
    println!("first: {}", resp.status());
    drop(resp);

    let resp = conn.request(Method::Get, "http://example.com/second").send(Empty).await.unwrap();
    println!("second: {}", resp.status());
    drop(resp);

    // Connection returned to pool on drop.
}
```

`Connection::request().send()` returns `BoundIncomingBody<'_, S>` which ties
the response lifetime to the connection. The borrow checker prevents issuing
a new request while a response body is alive.

Redirect following does not apply to `Connection`-level requests since they
operate on a fixed connection.

### Request Retry

Both `Client::request` and `Connection::request` support `send_with_retry`
for automatic retry with backoff:

```rust,no_run
use std::time::Duration;

use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .pool(PoolConfig::default())
        .build();

    // Retry policy: retry 503s with 100ms backoff, up to 3 attempts
    let response = client.get("http://api.example.com/data")
        .send_with_retry(Empty, |result, attempt| {
            if attempt >= 3 {
                return None; // give up
            }
            match result {
                Ok(resp) if resp.status() == 503 => Some(Duration::from_millis(100)),
                Err(_) => Some(Duration::from_millis(100)),
                _ => None, // accept
            }
        })
        .await
        .unwrap();
}
```

When combined with redirects, each hop in the redirect chain is individually
retried. The retry attempt counter is shared across all hops.

### Redirect Following

The client automatically follows HTTP redirects (301, 302, 303, 307, 308):

```rust,no_run
use rivio_http::prelude::*;
use rivio_http::client::RedirectPolicy;

#[rivio::main]
async fn main() {
    // Default: up to 10 redirects, blocks HTTPS→HTTP, strips auth on cross-origin
    let client = Client::builder()
        .redirect(RedirectPolicy::default())
        .build();

    // Custom policy
    let client = Client::builder()
        .redirect(
            RedirectPolicy::new()
                .max_redirects(5)
                .follow_https_to_http(true)
                .remove_authorization_on_cross_origin(false)
        )
        .build();

    // Disable redirects entirely
    let client = Client::builder()
        .redirect(RedirectPolicy::new().max_redirects(0))
        .build();
}
```

Redirect behavior:
- **301/302/303**: Method changes to GET, body dropped
- **307/308**: Method and body preserved
- HTTPS→HTTP downgrade blocked by default (returns the 3xx response as-is)
- `Authorization` header stripped on cross-origin redirects by default
- Loop detection (same URL visited twice → `ClientError::RedirectLoop`)

### HTTP Upgrade (101 Switching Protocols)

For protocols that start with an HTTP handshake and then switch to a
different wire format (e.g. WebSocket), use `Connection::upgrade()`:

```rust,no_run
use rivio_http::prelude::*;
use rivio_http::body::outgoing::BoxBody;
use rivio_http::request_builder::{RequestBuilder, split_uri};

#[rivio::main]
async fn main() {
    let client = Client::new();
    let conn = client.connection("http://example.com/").await.unwrap();

    let uri = "http://example.com/ws";
    let (_, path) = split_uri(uri);
    let buffer = rivio::alloc_io_buffer(512);
    let mut builder = RequestBuilder::new(buffer, Method::Get, path, Version::Http11);
    builder.header("host", b"example.com");
    builder.header("upgrade", b"websocket");
    builder.header("connection", b"upgrade");
    builder.header("sec-websocket-version", b"13");
    builder.header("sec-websocket-key", b"dGhlIHNhbXBsZSBub25jZQ==");
    let request = builder.body(BoxBody::new(Empty));

    let upgraded = conn.upgrade(request).await.unwrap();

    // The 101 response headers are available for validation:
    let _accept = upgraded.response_parts().headers().get("sec-websocket-accept");

    // Extract the raw socket for the new protocol:
    let socket = upgraded.into_socket();
    // `socket` now speaks WebSocket, not HTTP.
}
```

`upgrade(self)` consumes the connection — after a successful upgrade, the
socket no longer speaks HTTP and is never returned to the pool. If the server
declines the upgrade (responds with any status other than 101), the error
contains the full response head for inspection.

### HTTP/2 Multiplexed Connections

For concurrent requests over a single HTTP/2 connection, use
`Client::multiplexed_connection()`:

```rust,no_run
use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .pool(PoolConfig::default())
        .build();

    // Acquire an HTTP/2 connection with up to 4 concurrent streams.
    let _conn = client
        .multiplexed_connection(4, "https://api.example.com/")
        .await
        .unwrap();

    // Concurrent requests — each gets its own HTTP/2 stream.
    // Client::get/post/etc. routes through the pooled HTTP/2 connection automatically.
    let (r1, r2) = rivio::join!(
        client.get("https://api.example.com/a").send(Empty),
        client.get("https://api.example.com/b").send(Empty),
    );
    println!("a: {}", r1.unwrap().status());
    println!("b: {}", r2.unwrap().status());
}
```

A semaphore limits concurrency to `num_streams` — excess requests block
until a stream slot is freed (when a response body is dropped).

### HTTP/2 Server Push

When a server sends `PUSH_PROMISE` frames, the client can accept or reject
each push via a user-provided service:

```rust,no_run
use std::convert::Infallible;

use rivio_http::prelude::*;
use rivio_http::client::PushedResponse;
use rivio::net::socket::SocketMethods;
use rivio_service::service_fn;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .on_push(service_fn(|pushed: PushedResponse<_>| async move {
            // Inspect the promised request
            println!("Server pushing: {} {}", pushed.request().method(), pushed.request().uri());

            // Accept the push and consume the body
            if let Some(response) = pushed.into_response().await {
                println!("Push response status: {}", response.status());
            }
            // Or drop `pushed` without calling into_response() to reject (RST_STREAM)
            Ok::<_, Infallible>(())
        }))
        .pool(PoolConfig::default())
        .build();
}
```

If `on_push` is not called, the client advertises `ENABLE_PUSH=0` in
SETTINGS and rejects all pushes.

### Cookie Storage

The `cookie-store` feature provides automatic cookie management following
[RFC 6265](https://datatracker.ietf.org/doc/html/rfc6265):

```rust,no_run
use rivio_http::prelude::*;
use rivio_http::client::layer::CookieLayer;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .layer(CookieLayer::default_store())
        .pool(PoolConfig::default())
        .build();

    // First request: server sets session cookie via Set-Cookie
    let _resp = client.get("http://example.com/login").send(Empty).await.unwrap();

    // Second request: Cookie header is automatically injected
    let _resp = client.get("http://example.com/dashboard").send(Empty).await.unwrap();
}
```

The cookie layer:
- Injects a `Cookie` header with matching stored cookies on outgoing requests
- Parses `Set-Cookie` headers from responses and stores them for future use
- Supports domain/path matching, Secure attribute, and expiry handling
- Works with redirects: cookies set during a redirect response are stored and
  included on subsequent hops

Custom cookie stores can implement the `CookieStore` trait:

```rust,no_run
use std::rc::Rc;

use rivio_http::prelude::*;
use rivio_http::client::layer::{CookieLayer, MemoryCookieStore};

#[rivio::main]
async fn main() {
    let store = Rc::new(MemoryCookieStore::new());
    let client = Client::builder()
        .layer(CookieLayer::new(store.clone()))
        .build();
}
```

### Service Layers (Middleware)

The client supports two independent layer stacks for composing middleware:

**Request layers** (`ClientBuilder::layer`) wrap every request's send
operation. They apply uniformly regardless of how the request is sent —
via `Client::get`, `Connection::request`, or a pooled multiplexed connection.
Use cases: concurrency limiting, per-request timeouts, rate limiting, cookies.

**Connect layers** (`ClientBuilder::connect_layer`) wrap connection
establishment (DNS + TCP + TLS + ALPN). They only run when a new
connection is created, not on every request. Use cases: connect timeouts,
connect retries.

```rust,no_run
use std::time::Duration;

use rivio_http::prelude::*;
use rivio_service::layer::ConcurrencyLimitLayer;

#[rivio::main]
async fn main() {
    let mut builder = Client::builder()
        // Request layer: applied to every send().
        .layer(ConcurrencyLimitLayer::new(50));
    // Connect timeout: abort slow connection establishment.
    builder.connect_timeout(Duration::from_secs(5));
    builder.pool(PoolConfig::default());
    let client = builder.build();

    let response = client.get("http://example.com/")
        .send(Empty)
        .await
        .unwrap();
}
```

Layers compose in onion order — the last layer added is the outermost
(first to see the request, last to see the response).

#### Available layers

Generic layers from `rivio_service`:

| Layer | Effect | Typical stack |
|-------|--------|--------------|
| `ConcurrencyLimitLayer` | Limits in-flight requests via semaphore | Request |
| `TimeoutLayer` | Fails if operation exceeds deadline | Connect* |
| `RateLimitLayer` | Token-bucket rate limiting | Request |
| `RetryLayer` | Retries on failure with backoff | Connect |
| `FilterLayer` | Rejects requests that fail a predicate | Request |
| `LoadShedLayer` | Rejects immediately when overloaded | Request |

*`TimeoutLayer` wraps errors in `timeout::Error<E>`. For use as a request
layer, pair it with `MapErrorService` to convert back to `Report<ClientError>`.
Alternatively, use `connect_timeout()` on the builder for connection timeouts.

HTTP-specific layers from `rivio-http`:

| Layer | Effect | Feature |
|-------|--------|---------|
| `DefaultHeadersLayer` | Injects headers into every request (unless already present) | — |
| `CookieLayer` | Automatic cookie persistence | `cookie-store` |

#### Shared state across all send paths

Request layers are backed by a single shared service instance (`Rc`-cloned).
This means a `ConcurrencyLimitLayer::new(50)` limits the total number of
in-flight requests across *all* connections from the same `Client` — not
per-connection. The per-connection stream limit for HTTP/2 is handled
separately by `MultiplexedConnection`'s semaphore.

```rust,no_run
use rivio_http::prelude::*;
use rivio_service::layer::ConcurrencyLimitLayer;

#[rivio::main]
async fn main() {
    let client = Client::builder()
        .layer(ConcurrencyLimitLayer::new(10))
        .pool(PoolConfig::default())
        .build();

    // Both paths share the same concurrency semaphore:
    let response = client.get("http://a.com/").send(Empty).await.unwrap();
    drop(response);

    let mut conn = client.connection("http://b.com/").await.unwrap();
    let response = conn.request(Method::Get, "http://b.com/").send(Empty).await.unwrap();
}
```

#### Default Headers

`DefaultHeadersLayer` injects headers into every outgoing request, but only
when the request does not already contain the corresponding header name.
Per-request headers always take precedence.

```rust,no_run
use rivio_http::prelude::*;
use rivio_http::client::layer::DefaultHeadersLayer;
use rivio_http::headers::OwnedHeaders;

#[rivio::main]
async fn main() {
    let mut defaults = OwnedHeaders::new();
    defaults.append("authorization", b"Bearer tok");
    defaults.append("accept", b"application/json");

    let client = Client::builder()
        .layer(DefaultHeadersLayer::new(defaults))
        .build();

    // Both defaults are injected automatically.
    let response = client.get("http://api.example.com/data")
        .send(Empty)
        .await
        .unwrap();
}
```

**Built-in User-Agent**: The client always applies a default `User-Agent`
header (`rivio-http-client <version>`) as the outermost request layer. If
a request already contains a `User-Agent` header — whether set directly or
via a user-provided `DefaultHeadersLayer` — the built-in default is not
injected. This means user layers can override the User-Agent by including
it in their own `DefaultHeadersLayer`.

### HTTP/1.1 Configuration

Fine-tune HTTP/1.1 protocol behavior via the builder:

```rust,no_run
use std::time::Duration;

use rivio_http::prelude::*;

#[rivio::main]
async fn main() {
    let mut builder = Client::builder();
    builder.http1_max_header_size(128 * 1024);    // 128 KiB header limit
    builder.http1_max_header_count(256);           // max 256 response headers
    builder.http1_keep_alive(true);                // send Connection: keep-alive
    builder.http1_expect_continue_timeout(Duration::from_secs(2));
    let client = builder.build();
}
```

## Body Types

`rivio-http` provides several body types for different use cases:

| Type | Use case | `Clone` | Content-Length |
|------|----------|---------|----------------|
| `Empty` | No body (GET, HEAD, DELETE) | Yes | `Some(0)` |
| `Full<B>` | In-memory body (small payloads) | Yes | `Some(len)` |
| `FullZc<B>` | In-memory with zero-copy send (`MSG_ZEROCOPY`) | No | `Some(len)` |
| `FileSend<F>` | Zero-copy file serving via `splice` | No | `Some(file_size)` |
| `StreamBody<S>` | Streaming / chunked body | No | `None` |
| `Multipart` | Multipart form-data | No | `Some(total)` |
| `WithTrailers<B>` | Body with HTTP trailer headers | No | `None` (chunked) |
| `BoxBody<S>` | Type-erased body (used in routers) | No | Delegates |

`Full` is the most common body type and supports conversion from common
buffer types (`&[u8]`, `IoBuffer`, etc.) via `From`.

`FullZc` uses `MSG_ZEROCOPY` for zero-copy sending on plain sockets. It is
incompatible with kTLS sockets (TLS connections must use `Full` instead).

`FileSend` uses the `splice` syscall for zero-copy file→socket transfer,
bypassing userspace entirely.

**Note on `Clone`**: `Client::get/post/etc.send()` requires `B: Clone`
because redirect following may need to re-send the body. Non-`Clone` body
types (`Multipart`, `StreamBody`, `FileSend`) must be sent via a
`Connection` handle where redirect following is not performed.

## Server: Handling HTTP Requests

### Basic Server Setup

```rust,no_run
use std::convert::Infallible;
use std::net::Ipv4Addr;

use rivio::net::TcpListener;
use rivio::net::socket::SocketMethods;
use rivio::uring::Ipv4SocketAddr;
use rivio_http::prelude::*;
use rivio_http::server::{AcceptContext, CatchErrorsLayer, ServerConfig};
use rivio_service::{Layer, service_fn};

#[rivio::main]
async fn main() {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::UNSPECIFIED, 3000);
    let listener = TcpListener::bind(addr).await.unwrap();
    let config = Http1Config::default();

    let accept_service = service_fn(move |ctx: AcceptContext<_>| {
        let config = config.clone();
        async move {
            let service = CatchErrorsLayer::internal_server_error()
                .layer(service_fn(handler));
            serve_http1(ctx.socket, config, service).await;
            Ok::<(), Infallible>(())
        }
    });

    serve(listener, accept_service, rivio::signal::shutdown(), ServerConfig::default()).await;
}

async fn handler(
    _req: IncomingRequest<IncomingBody<impl SocketMethods>>,
) -> Result<OutgoingResponse<Empty>, Infallible> {
    Ok(Response::ok(Empty))
}
```

The server:
1. Accepts connections from the listener
2. Spawns a task per connection via the accept service
3. Dispatches to the connection service (HTTP/1.1 or HTTP/2)
4. On shutdown signal, stops accepting and drains in-flight connections

Use `serve_http1` or `serve_http2` to serve a single connection with the
desired protocol. In a TLS setup, inspect the ALPN result to decide which
to call (see [TLS & kTLS](tls.md) for details).

### Service Pattern

The server uses `rivio_service::Service` for both the accept and connection
layers. The `service_fn` helper wraps an async function:

```rust,no_run
use std::convert::Infallible;

use rivio::net::TcpStream;
use rivio::uring::AnySocketAddr;
use rivio_http::prelude::*;
use rivio_service::service_fn;

#[rivio::main]
async fn main() {
    let service = service_fn(|req: IncomingRequest<IncomingBody<TcpStream<AnySocketAddr>>>| async move {
        Ok::<_, Infallible>(Response::ok(Empty))
    });
}
```

### Request Routing

The `router` feature provides a regex-based router with dynamic dispatch:

```rust,no_run
use std::convert::Infallible;

use rivio::prelude::*;
use rivio::uring::op::UsingBuf;
use rivio_http::body::incoming::IncomingBody;
use rivio_http::body::outgoing::Full;
use rivio_http::prelude::*;
use rivio_http::request::Request;
use rivio_http::server::router::Router;
use rivio_service::service_fn;

async fn index(
    _req: IncomingRequest<IncomingBody<impl SocketMethods>>,
) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
    Ok(Response::ok(Full::from(b"Hello, World!".as_slice())))
}

async fn greet(
    req: IncomingRequest<IncomingBody<impl SocketMethods>>,
) -> Result<OutgoingResponse<Full<UsingBuf<&'static [u8]>>>, Infallible> {
    Ok(Response::ok(Full::from(b"Hi there!".as_slice())))
}

async fn run(socket: impl SocketMethods) {
    let router: Router<_> = Router::default()
        .route(Method::Get, "/", service_fn(index))
        .route(Method::Get, "/greet", service_fn(greet));

    serve_http1(socket, Http1Config::default(), router).await;
}
```

Routes are matched in insertion order. Body types are unified via `BoxBody`
— one heap allocation per response. The router returns 404 for unmatched
requests by default.

### Error Handling with CatchErrorsLayer

`CatchErrorsLayer` converts fallible services into infallible ones by
mapping errors to HTTP responses:

```rust,no_run
use std::io;

use rivio::net::TcpStream;
use rivio::net::socket::SocketMethods;
use rivio::uring::AnySocketAddr;
use rivio_http::prelude::*;
use rivio_http::server::CatchErrorsLayer;
use rivio_service::{Layer, service_fn};

#[rivio::main]
async fn main() {
    // Wraps a fallible service — any error becomes 500 Internal Server Error
    let service = CatchErrorsLayer::internal_server_error::<io::Error>()
        .layer(service_fn(|_req: IncomingRequest<IncomingBody<TcpStream<AnySocketAddr>>>| async {
            // Your handler can return any error type
            Ok::<_, io::Error>(Response::ok(Empty))
        }));
}
```

### Multi-Threaded Server

For production deployments, run one executor per CPU core:

```rust,no_run
use std::convert::Infallible;
use std::io;
use std::net::Ipv4Addr;

use rivio::net::TcpListener;
use rivio::uring::Ipv4SocketAddr;
use rivio_http::prelude::*;
use rivio_http::server::{AcceptContext, CatchErrorsLayer, ServerConfig};
use rivio_service::Layer;
use rivio_service::service_fn;

#[rivio::pool(num_threads = 4)]
async fn main(_thread_index: usize) {
    let addr = Ipv4SocketAddr::new(Ipv4Addr::UNSPECIFIED, 3000);
    let listener = TcpListener::bind(addr).await.unwrap();
    let config = Http1Config::default();

    let accept_service = service_fn(move |ctx: AcceptContext<_>| {
        let config = config.clone();
        async move {
            let service = CatchErrorsLayer::internal_server_error()
                .layer(service_fn(|_req: IncomingRequest<IncomingBody<_>>| async {
                    Ok::<_, io::Error>(Response::ok(Empty))
                }));
            serve_http1(ctx.socket, config, service).await;
            Ok::<(), Infallible>(())
        }
    });

    serve(listener, accept_service, rivio::signal::shutdown(), ServerConfig::default()).await;
}
```

With `SO_REUSEPORT`, the kernel distributes incoming connections across threads.

### Server-Side HTTP Upgrade

Enable `Http1Config::allow_upgrades` so that `serve_http1` returns the
extracted socket when a handler responds with `101 Switching Protocols`:

```rust,no_run
use std::convert::Infallible;

use rivio::close_guard::CloseGuard;
use rivio::net::socket::SocketMethods;
use rivio_http::body::outgoing::Empty;
use rivio_http::prelude::*;
use rivio_http::server::{Http1Config, serve_http1};
use rivio_service::service_fn;

async fn upgrade_handler(
    req: IncomingRequest<IncomingBody<impl SocketMethods>>,
) -> Result<OutgoingResponse<Empty>, Infallible> {
    if req.headers().get("upgrade").is_some_and(|v| v == b"websocket") {
        let mut builder = ResponseBuilder::new(StatusCode::SWITCHING_PROTOCOLS);
        builder.header("upgrade", b"websocket");
        builder.header("connection", b"upgrade");
        return Ok(builder.body(Empty));
    }
    Ok(Response::ok(Empty))
}

#[rivio::main]
async fn main() {
    let socket: rivio::close_guard::CloseGuard<rivio::net::TcpStream<rivio::uring::AnySocketAddr>> = todo!();
    let config = Http1Config { allow_upgrades: true, ..Http1Config::default() };

    if let Some(upgraded) = serve_http1(socket, config, service_fn(upgrade_handler)).await {
        let socket = upgraded.into_socket();
        // Drive the WebSocket protocol on `socket`...
    }
}
```

When `allow_upgrades` is `false` (default), handler-generated 101 responses
are still sent but the keep-alive loop exits without extracting the socket.

## Example Binaries

- [`crates/http/examples/client.rs`](../crates/http/examples/client.rs) — HTTP/HTTPS client
- [`crates/http/examples/server.rs`](../crates/http/examples/server.rs) — HTTP/HTTPS server with optional TLS
- [`crates/http/examples/server_advanced.rs`](../crates/http/examples/server_advanced.rs) — Server with routing, JSON, and form handling
- [`crates/http/examples/server_multithread.rs`](../crates/http/examples/server_multithread.rs) — Multi-threaded server with SO_REUSEPORT
- [`crates/http/examples/server_sendfile.rs`](../crates/http/examples/server_sendfile.rs) — Zero-copy file server using splice
- [`crates/http/examples/s3_server.rs`](../crates/http/examples/s3_server.rs) — S3-compatible object storage server

## Related Topics

- [DNS Resolution](dns-resolution.md) — hostname resolution and caching
- [TLS & kTLS](tls.md) — HTTPS encryption layer
- [Networking](networking.md) — TCP primitives used by HTTP
- [Executor & Tasks](executor.md) — task spawning for per-connection handlers

## External References

- [HTTP/1.1 RFC 9110](https://www.rfc-editor.org/rfc/rfc9110)
- [HTTP/2 RFC 9113](https://www.rfc-editor.org/rfc/rfc9113)
- [ALPN RFC 7301](https://www.rfc-editor.org/rfc/rfc7301)
- [Cookies RFC 6265](https://www.rfc-editor.org/rfc/rfc6265)
