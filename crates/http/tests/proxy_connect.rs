//! Integration test: HTTPS CONNECT tunneling through a proxy.
//!
//! Spawns a minimal CONNECT proxy (TCP listener) and a backend HTTPS server,
//! then verifies the client can reach the backend through the proxy.

#![cfg(all(
    feature = "client",
    feature = "http1",
    feature = "tls",
    feature = "proxy"
))]

use std::convert::Infallible;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Buf;
use futures_channel::oneshot;
use futures_util::FutureExt;
use rivio::close_guard::CloseGuard;
use rivio::memory::io::IoRequirements;
use rivio::net::socket::SocketMethods;
use rivio::net::{TcpListener, TcpStream};
use rivio::uring::op::{RecvFlags, SendFlags};
use rivio::uring::{AsSocketAddr, Ipv4SocketAddr};
use rivio_http::body::incoming::IncomingBody;
use rivio_http::body::outgoing::{Empty, Full, OutgoingBody};
use rivio_http::client::Client;
use rivio_http::client::proxy::ProxyConfig;
use rivio_http::prelude::{OutgoingResponse, Response, StatusCode};
use rivio_http::request;
use rivio_http::server::{AcceptContext, Http1Config, ServerConfig, serve, serve_http1};
use rivio_ktls::rustls;
use rivio_service::service_fn;

/// A minimal CONNECT proxy: accepts connections, reads CONNECT request,
/// responds 200, then bidirectionally copies data between client and target.
async fn run_proxy(listener: TcpListener<Ipv4SocketAddr>, shutdown: oneshot::Receiver<()>) {
    let accept_service = service_fn(|ctx: AcceptContext<Ipv4SocketAddr>| async move {
        let client_socket = CloseGuard::new(ctx.socket);
        handle_proxy_connection(client_socket).await;
        Ok::<(), Infallible>(())
    });
    serve(listener, accept_service, shutdown, ServerConfig::default()).await;
}

async fn handle_proxy_connection<S: SocketMethods>(socket: S) {
    // Read CONNECT request
    let buf = rivio::alloc_io_buffer(4096);
    let buf = socket.recv(buf, RecvFlags::empty()).await.unwrap();
    let data = buf.chunk();

    // Parse target from "CONNECT host:port HTTP/1.1\r\n..."
    let request_line = std::str::from_utf8(data).unwrap().lines().next().unwrap();
    assert!(
        request_line.starts_with("CONNECT "),
        "expected CONNECT request, got: {request_line}"
    );

    let target = request_line
        .strip_prefix("CONNECT ")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap();
    let (host, port_str) = target.rsplit_once(':').unwrap();
    let port: u16 = port_str.parse().unwrap();
    let _ = host; // We resolve to localhost regardless

    // Connect to the target backend
    let target_addr = Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, port);
    let target_socket = TcpStream::connect(target_addr).await.unwrap();
    let target_socket = CloseGuard::new(target_socket);

    // Send 200 to the client
    let response = b"HTTP/1.1 200 Connection established\r\n\r\n";
    let mut resp_buf = rivio::alloc_io_buffer(response.len());
    bytes::BufMut::put(&mut resp_buf, response.as_slice());
    socket.send(resp_buf, SendFlags::empty()).await.unwrap();

    // Bidirectional copy: client <-> target
    // We run both directions concurrently
    let client_to_target = async {
        loop {
            let buf = rivio::alloc_io_buffer(8192);
            let buf = match socket.recv(buf, RecvFlags::empty()).await {
                Ok(b) if b.has_remaining() => b,
                _ => break,
            };
            if target_socket.send(buf, SendFlags::empty()).await.is_err() {
                break;
            }
        }
    };

    let target_to_client = async {
        loop {
            let buf = rivio::alloc_io_buffer(8192);
            let buf = match target_socket.recv(buf, RecvFlags::empty()).await {
                Ok(b) if b.has_remaining() => b,
                _ => break,
            };
            if socket.send(buf, SendFlags::empty()).await.is_err() {
                break;
            }
        }
    };

    rivio::select_biased! {
        _ = std::pin::pin!(client_to_target.fuse()) => {},
        _ = std::pin::pin!(target_to_client.fuse()) => {},
    };
}

fn self_signed_cert() -> (Vec<u8>, rustls::pki_types::PrivateKeyDer<'static>) {
    let key_pair = rcgen::KeyPair::generate().expect("keygen");
    let cert_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("valid cert params");
    let cert = cert_params
        .self_signed(&key_pair)
        .expect("self-signed cert");
    let cert_der = cert.der().to_vec();
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());
    (cert_der, key_der)
}

async fn echo_path<S: SocketMethods>(
    req: request::IncomingRequest<IncomingBody<S>>,
) -> Result<OutgoingResponse<impl OutgoingBody<S>>, Infallible> {
    let body = format!("proxied_path={}", req.uri().path());
    Ok(Response::ok(Full::from(body)))
}

/// Full end-to-end: client → CONNECT proxy → HTTPS backend
#[rivio::test(test = test_log::test)]
async fn test_https_connect_tunnel() {
    let (cert_der, key_der) = self_signed_cert();

    let backend_listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind backend");
    let backend_port = backend_listener.local_addr().port().expect("backend port");

    let mut server_tls_config =
        rustls::ServerConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone().into()], key_der.clone_key())
            .expect("server tls config");
    server_tls_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    server_tls_config.enable_secret_extraction = true;
    let server_tls_config = Arc::new(server_tls_config);

    let (backend_shutdown_tx, backend_shutdown_rx) = oneshot::channel::<()>();
    rivio::spawn(async move {
        let tls_config = server_tls_config;
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let tls_config = tls_config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                let tls_stream = rivio_ktls::TlsStream::accept(
                    socket,
                    tls_config.clone(),
                    IoRequirements::default(),
                )
                .await
                .unwrap();
                serve_http1(tls_stream, Http1Config::default(), service_fn(echo_path)).await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            backend_listener,
            accept_service,
            backend_shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    let proxy_listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind proxy");
    let proxy_port = proxy_listener.local_addr().port().expect("proxy port");

    let (proxy_shutdown_tx, proxy_shutdown_rx) = oneshot::channel::<()>();
    rivio::spawn(async move {
        run_proxy(proxy_listener, proxy_shutdown_rx).await;
    })
    .detach();

    // Give servers time to start accepting
    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    let proxy_url = format!("http://127.0.0.1:{proxy_port}");
    let proxy_config = ProxyConfig::https(&proxy_url).unwrap();

    // Build client TLS config that trusts our self-signed cert
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der.into()).expect("add root cert");
    let mut client_tls_config =
        rustls::ClientConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(root_store)
            .with_no_client_auth();
    client_tls_config.enable_secret_extraction = true;
    let client_tls_config = Arc::new(client_tls_config);

    let mut builder = Client::builder();
    builder.proxy(proxy_config);
    builder.tls_config(client_tls_config);
    let client = builder
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    let uri = format!("https://localhost:{backend_port}/tunnel-test");
    let response = client.get(&uri).send(Empty).await.expect("request failed");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "response should be 200 OK"
    );

    let mut body = response.into_body();
    let buf = body.recv(256).await.expect("recv body");
    assert_eq!(buf.chunk(), b"proxied_path=/tunnel-test");

    let _ = proxy_shutdown_tx.send(());
    let _ = backend_shutdown_tx.send(());
}

/// Proxy auth: client sends Proxy-Authorization header in CONNECT request.
#[rivio::test(test = test_log::test)]
async fn test_connect_with_basic_auth() {
    // Proxy that checks for auth header before tunneling
    let proxy_listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind proxy");
    let proxy_port = proxy_listener.local_addr().port().expect("proxy port");

    let (proxy_shutdown_tx, proxy_shutdown_rx) = oneshot::channel::<()>();
    rivio::spawn(async move {
        let accept_service = service_fn(|ctx: AcceptContext<_>| async move {
            let socket = CloseGuard::new(ctx.socket);

            // Read CONNECT request
            let buf = rivio::alloc_io_buffer(4096);
            let buf = socket.recv(buf, RecvFlags::empty()).await.unwrap();
            let data = std::str::from_utf8(buf.chunk()).unwrap().to_owned();

            // Verify auth header is present (case-insensitive)
            let data_lower = data.to_ascii_lowercase();
            if !data_lower.contains("proxy-authorization: basic") {
                let response = b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n";
                let mut resp_buf = rivio::alloc_io_buffer(response.len());
                bytes::BufMut::put(&mut resp_buf, response.as_slice());
                socket.send(resp_buf, SendFlags::empty()).await.unwrap();
                return Ok::<(), Infallible>(());
            }

            // Auth present — respond 200 and close (no need to tunnel for this test)
            let response = b"HTTP/1.1 200 Connection established\r\n\r\n";
            let mut resp_buf = rivio::alloc_io_buffer(response.len());
            bytes::BufMut::put(&mut resp_buf, response.as_slice());
            socket.send(resp_buf, SendFlags::empty()).await.unwrap();
            Ok::<(), Infallible>(())
        });
        serve(
            proxy_listener,
            accept_service,
            proxy_shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Client with proxy auth — the TLS handshake will fail after CONNECT
    // succeeds (no real backend), but that's fine — we're testing that
    // CONNECT with auth succeeds (returns 200, not 407).
    let proxy_url = format!("http://127.0.0.1:{proxy_port}");
    let proxy_config = ProxyConfig::https(&proxy_url)
        .unwrap()
        .basic_auth("user", "secret");

    let mut builder = Client::builder();
    builder.proxy(proxy_config);
    let client = builder
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    // The request will fail at TLS (no backend), but it should get past
    // CONNECT. If auth was missing, proxy would return 407 which would
    // manifest as ProxyConnectRejected.
    let uri = "https://localhost:9999/auth-test";
    let result = client.get(uri).send(Empty).await;
    let err = result.unwrap_err();

    // Should NOT be ProxyConnectRejected (407) — should be a TLS or IO error
    // because the proxy closed the connection after 200.
    assert!(
        !err.to_string().contains("proxy CONNECT rejected"),
        "auth should have been accepted, but got: {err}"
    );

    let _ = proxy_shutdown_tx.send(());
}

/// NO_PROXY bypass: direct connection when target matches bypass rules.
#[rivio::test(test = test_log::test)]
async fn test_no_proxy_bypass() {
    // Start a plain HTTP backend (no proxy needed)
    let backend_listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind backend");
    let backend_port = backend_listener.local_addr().port().expect("backend port");

    let (backend_shutdown_tx, backend_shutdown_rx) = oneshot::channel::<()>();
    rivio::spawn(async move {
        let accept_service = service_fn(move |ctx: AcceptContext<_>| async move {
            let socket = CloseGuard::new(ctx.socket);
            serve_http1(socket, Http1Config::default(), service_fn(echo_path)).await;
            Ok::<(), Infallible>(())
        });
        serve(
            backend_listener,
            accept_service,
            backend_shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Configure proxy for all traffic, but bypass localhost
    use rivio_http::client::proxy::NoProxy;
    let proxy_config = ProxyConfig::all("http://127.0.0.1:1")
        .unwrap()
        .no_proxy(NoProxy::new("localhost,127.0.0.1"));

    let mut builder = Client::builder();
    builder.proxy(proxy_config);
    let client = builder
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    // Should bypass proxy (port 1 is unreachable) and connect directly
    let uri = format!("http://localhost:{backend_port}/bypass");
    let response = client.get(&uri).send(Empty).await.expect("request failed");
    assert_eq!(response.status(), StatusCode::OK);

    let mut body = response.into_body();
    let buf = body.recv(256).await.expect("recv body");
    assert_eq!(buf.chunk(), b"proxied_path=/bypass");

    let _ = backend_shutdown_tx.send(());
}
