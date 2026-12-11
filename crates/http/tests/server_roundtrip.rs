//! Integration tests: HTTP and HTTPS server + client roundtrips over loopback.
//!
//! Both server and client run on the same rivio executor. The server is spawned
//! as a task running the full `serve()` accept loop; the client runs in the main
//! task and signals shutdown after the request completes.

#![cfg(all(
    feature = "client",
    feature = "server",
    any(feature = "http1", feature = "http2")
))]

use std::convert::Infallible;
use std::net::Ipv4Addr;
use std::time::Duration;

#[cfg(feature = "tls")]
use std::cell::RefCell;
#[cfg(feature = "tls")]
use std::io::Write;
#[cfg(feature = "tls")]
use std::rc::Rc;
#[cfg(feature = "tls")]
use std::sync::Arc;

use bytes::Buf;
use rivio::close_guard::CloseGuard;
use rivio::net::TcpListener;
#[cfg(feature = "http1")]
use rivio::net::socket::SocketMethods;
use rivio::uring::{AsSocketAddr, Ipv4SocketAddr};

use futures_channel::oneshot;
#[cfg(feature = "http1")]
use rivio::uring::op::{RecvFlags, SendFlags};
use rivio_http::body::incoming::IncomingBody;
#[cfg(feature = "http1")]
use rivio_http::body::outgoing::OutgoingBody;
use rivio_http::body::outgoing::{Empty, Full};
use rivio_http::client::Client;
use rivio_http::method::Method;
use rivio_http::prelude::{OutgoingResponse, Response, ResponseBuilder, StatusCode};
#[cfg(feature = "http1")]
use rivio_http::request;
use rivio_http::server::{AcceptContext, ServerConfig, serve};
#[cfg(feature = "http1")]
use rivio_http::server::{Http1Config, serve_http1};
use rivio_service::service_fn;

#[cfg(feature = "tls")]
use rivio::memory::io::IoRequirements;
#[cfg(feature = "tls")]
use rivio_http::body::outgoing::FileSend;
#[cfg(feature = "tls")]
use rivio_http::client::PushedResponse;
#[cfg(feature = "tls")]
use rivio_http::server::http2::Pusher;
#[cfg(feature = "tls")]
use rivio_http::server::{Http2Config, serve_http2};
#[cfg(feature = "tls")]
use rivio_ktls::TlsStream;
#[cfg(feature = "tls")]
use rivio_ktls::rustls;

#[cfg(kernel_6_0)]
use rivio_http::body::outgoing::FullZc;

#[cfg(feature = "http1")]
async fn echo_path<S: SocketMethods>(
    req: request::IncomingRequest<IncomingBody<S>>,
) -> Result<OutgoingResponse<impl OutgoingBody<S>>, Infallible> {
    let body = format!("path={}", req.uri().path());
    Ok(Response::ok(Full::from(body)))
}

#[cfg(feature = "http1")]
async fn echo_body<S: SocketMethods>(
    req: request::IncomingRequest<IncomingBody<S>>,
) -> Result<OutgoingResponse<impl OutgoingBody<S>>, Infallible> {
    let mut body = req.into_body();
    let mut received = Vec::new();
    loop {
        let buf = body.recv(1024).await.expect("recv body chunk");
        if !buf.has_remaining() {
            break;
        }
        received.extend_from_slice(buf.chunk());
    }
    Ok(Response::ok(Full::from(received)))
}

#[cfg(feature = "http1")]
#[rivio::test(test = test_log::test)]
async fn test_http11_roundtrip() {
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    // Spawn server with full accept loop.
    rivio::spawn(async move {
        let config = Http1Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let config = config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                serve_http1(socket, config, service_fn(echo_path)).await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    // Give the server task time to submit its multishot accept.
    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Client request from the main task.
    let client = Client::builder()
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    let uri = format!("http://localhost:{port}/hello");
    let response = client.get(&uri).send(Empty).await.expect("request failed");
    assert_eq!(response.status(), 200);

    let mut body = response.into_body();
    let buf = body.recv(128).await.expect("recv body");
    assert_eq!(buf.chunk(), b"path=/hello");

    // Signal server shutdown.
    let _ = shutdown_tx.send(());
}

#[cfg(all(feature = "http1", feature = "tls"))]
#[rivio::test(test = test_log::test)]
async fn test_https_roundtrip() {
    // Generate a self-signed certificate for "localhost".
    let key_pair = rcgen::KeyPair::generate().expect("keygen");
    let cert_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("valid cert params");
    let cert = cert_params
        .self_signed(&key_pair)
        .expect("self-signed cert");
    let cert_der = cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());

    // Build server TLS config.
    let mut server_config =
        rustls::ServerConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .expect("valid server config");
    server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    server_config.enable_secret_extraction = true;
    let server_config = Arc::new(server_config);

    // Build client TLS config that trusts our self-signed cert.
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der).expect("add cert to root store");
    let mut client_config =
        rustls::ClientConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(root_store)
            .with_no_client_auth();
    client_config.enable_secret_extraction = true;
    let client_config = Arc::new(client_config);

    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    // Spawn HTTPS server with full accept loop.
    rivio::spawn(async move {
        let config = Http1Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let server_config = server_config.clone();
            let config = config.clone();
            async move {
                let tls_stream =
                    TlsStream::accept(ctx.socket, server_config, IoRequirements::default())
                        .await
                        .expect("TLS accept failed");
                serve_http1(tls_stream, config, service_fn(echo_path)).await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    // Give the server task time to submit its multishot accept.
    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Client request from the main task.
    let mut builder = Client::builder().with_resolver(rivio_dns::FixedResolver::localhost_v4());
    builder.tls_config(client_config);
    let client = builder.https_only().build();

    let uri = format!("https://localhost:{port}/secure");
    let response = client
        .request(Method::Get, &uri)
        .send(Empty)
        .await
        .expect("HTTPS request failed");
    assert_eq!(response.status(), 200);

    let mut body = response.into_body();
    let buf = body.recv(128).await.expect("recv body");
    assert_eq!(buf.chunk(), b"path=/secure");

    // Signal server shutdown.
    let _ = shutdown_tx.send(());
}

/// HTTP/1.1 `Expect: 100-continue`: the client sends a POST with the Expect
/// header, waits for the server's 100 Continue before transmitting the body,
/// and the server only sends the interim response when the service reads the body.
#[cfg(feature = "http1")]
#[rivio::test(test = test_log::test)]
async fn test_http11_expect_100_continue() {
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    rivio::spawn(async move {
        let config = Http1Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let config = config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                serve_http1(socket, config, service_fn(echo_body)).await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    let client = Client::builder()
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    let payload = b"expect-continue-payload";
    let uri = format!("http://localhost:{port}/upload");
    let mut req = client.request(Method::Post, &uri);
    req.header("expect", b"100-continue");
    let response = req
        .send(Full::from(payload.as_slice()))
        .await
        .expect("request failed");
    assert_eq!(response.status(), 200);

    let mut body = response.into_body();
    let buf = body.recv(128).await.expect("recv body");
    assert_eq!(buf.chunk(), payload);

    let _ = shutdown_tx.send(());
}

/// HTTP/2 sendfile: serves a file via `FileSend` over an h2 connection and
/// verifies the client receives the correct content (multi-frame, flow-controlled).
#[cfg(feature = "tls")]
#[rivio::test(test = test_log::test)]
async fn test_http2_sendfile_roundtrip() {
    // Create a temp file with known content (40 KiB — exceeds default 16384
    // max_frame_size, forcing multi-frame DATA splitting).
    let data: Vec<u8> = (0u8..=255).cycle().take(40 * 1024).collect();
    let tmp_dir = std::env::temp_dir();
    let tmp_path = tmp_dir.join(format!("rivio_h2_sendfile_test_{}", std::process::id()));
    {
        let mut f = std::fs::File::create(&tmp_path).expect("create temp file");
        f.write_all(&data).expect("write temp file");
    }

    // Generate a self-signed certificate for "localhost".
    let key_pair = rcgen::KeyPair::generate().expect("keygen");
    let cert_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("valid cert params");
    let cert = cert_params
        .self_signed(&key_pair)
        .expect("self-signed cert");
    let cert_der = cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());

    // Server TLS config: only h2 ALPN, forcing HTTP/2.
    let mut server_config =
        rustls::ServerConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .expect("valid server config");
    server_config.alpn_protocols = vec![b"h2".to_vec()];
    server_config.enable_secret_extraction = true;
    let server_config = Arc::new(server_config);

    // Client TLS config trusting our self-signed cert, offering h2.
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der).expect("add cert to root store");
    let mut client_config =
        rustls::ClientConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(root_store)
            .with_no_client_auth();
    client_config.alpn_protocols = vec![b"h2".to_vec()];
    client_config.enable_secret_extraction = true;
    let client_config = Arc::new(client_config);

    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    // Spawn HTTP/2 server that serves the temp file via FileSend.
    let server_file_path = tmp_path.clone();
    rivio::spawn(async move {
        let h2_config = Http2Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let server_config = server_config.clone();
            let h2_config = h2_config.clone();
            let file_path = server_file_path.clone();
            async move {
                let tls_stream =
                    TlsStream::accept(ctx.socket, server_config, IoRequirements::default())
                        .await
                        .expect("TLS accept failed");
                let socket = CloseGuard::new(tls_stream);
                let service = service_fn(move |_req: request::IncomingRequest<IncomingBody<_>>| {
                    let file_path = file_path.clone();
                    async move {
                        let file = rivio::fs::File::open(&file_path).await.expect("open file");
                        let body = FileSend::new(CloseGuard::new(file), 0, 40 * 1024);
                        let response = ResponseBuilder::new(StatusCode::OK).body(body);
                        Ok::<_, Infallible>(response)
                    }
                });
                serve_http2(
                    socket,
                    h2_config,
                    service,
                    futures_util::future::pending(),
                    None,
                )
                .await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    // Give server time to accept.
    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Client: connect over HTTPS with h2 ALPN, fetch the file.
    let mut builder = Client::builder().with_resolver(rivio_dns::FixedResolver::localhost_v4());
    builder.tls_config(client_config);
    let client = builder.https_only().build();

    let uri = format!("https://localhost:{port}/file");
    let response = client
        .request(Method::Get, &uri)
        .send(Empty)
        .await
        .expect("HTTP/2 request failed");
    assert_eq!(response.status(), 200);

    // Read the full body.
    let mut body = response.into_body();
    let mut received = Vec::new();
    loop {
        let buf = body.recv(8192).await.expect("recv body chunk");
        if !buf.has_remaining() {
            break;
        }
        received.extend_from_slice(buf.chunk());
    }

    assert_eq!(received.len(), data.len(), "body length mismatch");
    assert_eq!(received, data, "body content mismatch");

    let _ = shutdown_tx.send(());
    let _ = std::fs::remove_file(&tmp_path);
}

/// HTTP/2 server push: server pushes a CSS resource alongside the main
/// response; the client's push service receives it.
#[cfg(feature = "tls")]
#[rivio::test(test = test_log::test)]
async fn test_http2_push_promise_roundtrip() {
    // Generate a self-signed certificate for "localhost".
    let key_pair = rcgen::KeyPair::generate().expect("keygen");
    let cert_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("valid cert params");
    let cert = cert_params
        .self_signed(&key_pair)
        .expect("self-signed cert");
    let cert_der = cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());

    // Server TLS config: h2 only.
    let mut server_config =
        rustls::ServerConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .expect("valid server config");
    server_config.alpn_protocols = vec![b"h2".to_vec()];
    server_config.enable_secret_extraction = true;
    let server_config = Arc::new(server_config);

    // Client TLS config trusting self-signed cert.
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der).expect("add cert to root store");
    let mut client_config =
        rustls::ClientConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(root_store)
            .with_no_client_auth();
    client_config.alpn_protocols = vec![b"h2".to_vec()];
    client_config.enable_secret_extraction = true;
    let client_config = Arc::new(client_config);

    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    // Spawn HTTP/2 server that pushes "/style.css" alongside every response.
    rivio::spawn(async move {
        let h2_config = Http2Config {
            enable_push: true,
            ..Http2Config::default()
        };
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let server_config = server_config.clone();
            let h2_config = h2_config.clone();
            async move {
                let tls_stream =
                    TlsStream::accept(ctx.socket, server_config, IoRequirements::default())
                        .await
                        .expect("TLS accept failed");
                let socket = CloseGuard::new(tls_stream);
                let service = service_fn(
                    |req: request::IncomingRequest<IncomingBody<_>>| async move {
                        // Push a CSS resource if the client supports push.
                        if let Some(pusher) = Pusher::from_request(&req) {
                            let push_resp = Response::ok(Full::from(b"body{color:red}".as_slice()));
                            let _ = pusher
                                .push_request(Method::Get, "/style.css")
                                .push(push_resp)
                                .await;
                        }
                        Ok::<_, Infallible>(Response::ok(Full::from(
                            b"<html>hello</html>".as_slice(),
                        )))
                    },
                );
                serve_http2(
                    socket,
                    h2_config,
                    service,
                    futures_util::future::pending(),
                    None,
                )
                .await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Shared state to capture pushed responses.
    let pushed_requests: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let pushed_bodies: Rc<RefCell<Vec<Vec<u8>>>> = Rc::new(RefCell::new(Vec::new()));

    let push_reqs = Rc::clone(&pushed_requests);
    let push_bods = Rc::clone(&pushed_bodies);

    // Build client with a push service that captures pushed resources.
    let push_service = service_fn(move |pushed: PushedResponse<_>| {
        let reqs = Rc::clone(&push_reqs);
        let bods = Rc::clone(&push_bods);
        async move {
            reqs.borrow_mut().push(pushed.request().uri().to_string());
            if let Some(resp) = pushed.into_response().await {
                let mut body = resp.into_body();
                if let Ok(buf) = body.recv(256).await {
                    bods.borrow_mut().push(buf.chunk().to_vec());
                }
            }
            Ok::<(), Infallible>(())
        }
    });

    let mut builder = Client::builder().with_resolver(rivio_dns::FixedResolver::localhost_v4());
    builder.tls_config(client_config);
    let client = builder.on_push(push_service).https_only().build();

    let uri = format!("https://localhost:{port}/page");
    let response = client
        .request(Method::Get, &uri)
        .send(Empty)
        .await
        .expect("HTTP/2 request failed");
    assert_eq!(response.status(), 200);

    // Read the main response body.
    let mut body = response.into_body();
    let buf = body.recv(128).await.expect("recv body");
    assert_eq!(buf.chunk(), b"<html>hello</html>");

    // Give the push consumer time to process.
    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Verify the pushed resource was received.
    let reqs = pushed_requests.borrow();
    assert_eq!(
        reqs.len(),
        1,
        "expected 1 pushed request, got {}",
        reqs.len()
    );
    assert_eq!(reqs[0], "/style.css");

    let bods = pushed_bodies.borrow();
    assert_eq!(bods.len(), 1, "expected 1 pushed body");
    assert_eq!(bods[0], b"body{color:red}");

    let _ = shutdown_tx.send(());
}

/// HTTP/1.1 upgrade: client sends an Upgrade request, server responds 101,
/// both sides exchange raw bytes on the extracted socket.
#[cfg(feature = "http1")]
#[rivio::test(test = test_log::test)]
async fn test_http11_upgrade_roundtrip() {
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    // Spawn upgrade-capable server.
    rivio::spawn(async move {
        let config = Http1Config {
            allow_upgrades: true,
            ..Http1Config::default()
        };
        let accept_service = service_fn(move |ctx: AcceptContext<Ipv4SocketAddr>| {
            let config = config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                let upgraded = serve_http1(
                    socket,
                    config,
                    service_fn(
                        |req: request::IncomingRequest<IncomingBody<_>>| async move {
                            if req
                                .headers()
                                .get("upgrade")
                                .is_some_and(|v| v == b"custom-proto")
                            {
                                let mut builder =
                                    ResponseBuilder::new(StatusCode::SWITCHING_PROTOCOLS);
                                builder.header("Upgrade", b"custom-proto");
                                builder.header("Connection", b"upgrade");
                                let response = builder.body(Empty);
                                return Ok::<_, Infallible>(response);
                            }
                            Ok(Response::ok(Empty))
                        },
                    ),
                )
                .await;

                // After upgrade: send a greeting on the raw socket.
                if let Some(upgraded) = upgraded {
                    let socket = upgraded.into_socket();
                    let _ = socket
                        .send(b"server-hello".as_slice(), SendFlags::empty())
                        .await;
                }
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    // Give the server task time to submit its multishot accept.
    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    // Client: upgrade the connection.
    let client = Client::builder()
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    let conn = client
        .connection(&format!("http://localhost:{port}/"))
        .await
        .expect("connection failed");

    let uri = format!("http://localhost:{port}/ws");
    let request = {
        use rivio_http::body::outgoing::BoxBody;
        use rivio_http::request_builder::{RequestBuilder, extract_host, split_uri};
        let (_authority, path) = split_uri(&uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(
            buffer,
            Method::Get,
            path,
            rivio_http::version::Version::Http11,
        );
        if let Some(host) = extract_host(&uri) {
            builder.header("host", host.as_bytes());
        }
        builder.header("upgrade", b"custom-proto");
        builder.header("connection", b"upgrade");
        builder.body(BoxBody::new(Empty))
    };

    let upgraded = conn.upgrade(request).await.expect("upgrade failed");
    assert_eq!(
        upgraded.response_parts().status(),
        StatusCode::SWITCHING_PROTOCOLS
    );
    assert_eq!(
        upgraded.response_parts().headers().get("upgrade").unwrap(),
        b"custom-proto"
    );

    // Read the raw "server-hello" bytes from the upgraded socket.
    let socket = upgraded.into_socket();
    let buf = rivio::alloc_io_buffer(64);
    let buf = socket
        .recv(buf, RecvFlags::empty())
        .await
        .expect("recv on upgraded socket");
    assert_eq!(buf.as_ref(), b"server-hello");

    let _ = shutdown_tx.send(());
}

#[cfg(all(feature = "http1", kernel_6_0))]
#[rivio::test(test = test_log::test)]
async fn test_http11_full_zc_body() {
    async fn zc_handler<S: SocketMethods>(
        _req: request::IncomingRequest<IncomingBody<S>>,
    ) -> Result<OutgoingResponse<impl OutgoingBody<S>>, Infallible> {
        let payload = b"zero-copy response body!";
        Ok(Response::ok(FullZc::from(payload.as_slice())))
    }

    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("failed to bind");
    let port = listener.local_addr().port().expect("should have a port");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    rivio::spawn(async move {
        let config = Http1Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let config = config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                serve_http1(socket, config, service_fn(zc_handler)).await;
                Ok::<(), Infallible>(())
            }
        });
        serve(
            listener,
            accept_service,
            shutdown_rx,
            ServerConfig::default(),
        )
        .await;
    })
    .detach();

    let _ = rivio::time::Timer::new(Duration::from_millis(100)).await;

    let client = Client::builder()
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    let uri = format!("http://localhost:{port}/zc");
    let response = client
        .request(Method::Get, &uri)
        .send(Empty)
        .await
        .expect("request failed");
    assert_eq!(response.status(), 200);

    let mut body = response.into_body();
    let buf = body.recv(128).await.expect("recv body");
    assert_eq!(buf.chunk(), b"zero-copy response body!");

    let _ = shutdown_tx.send(());
}
