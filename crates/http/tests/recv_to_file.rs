//! Integration tests: `recv_to_file` across all server configurations.
//!
//! Tests HTTP body upload received via `IncomingBody::recv_to_file` for:
//! - HTTP/1.1 single-shot
//! - HTTP/1.1 multishot (kernel 6.1+)
//! - HTTP/2 single-shot (TLS)
//! - HTTP/2 multishot (TLS + kernel 6.1+)

#![cfg(all(feature = "client", feature = "server"))]

use std::convert::Infallible;
use std::net::Ipv4Addr;
use std::time::Duration;

#[cfg(feature = "tls")]
use std::sync::Arc;

use bytes::Buf;
use futures_channel::oneshot;
use rivio::close_guard::CloseGuard;
use rivio::fs::DioFile;
use rivio::memory::io::IoBuffer;
use rivio::memory::io_view::UsingIoBufferViewWrite;
use rivio::net::TcpListener;
use rivio::net::socket::SocketMethods;
use rivio::uring::{AsSocketAddr, Ipv4SocketAddr};
use rivio_http::body::incoming::IncomingBody;
use rivio_http::body::outgoing::Full;
use rivio_http::client::Client;
use rivio_http::method::Method;
use rivio_http::prelude::{OutgoingResponse, Response};
use rivio_http::request;
use rivio_http::server::{AcceptContext, ServerConfig, serve};
use rivio_service::service_fn;

#[cfg(feature = "http1")]
use rivio_http::server::{Http1Config, serve_http1};

#[cfg(all(feature = "http1", kernel_6_1))]
use rivio_http::server::serve_http1_multishot;

#[cfg(feature = "tls")]
use rivio::memory::io::IoRequirements;
#[cfg(feature = "tls")]
use rivio_http::server::Http2Config;
#[cfg(feature = "tls")]
use rivio_http::server::serve_http2;
#[cfg(feature = "tls")]
use rivio_ktls::TlsStream;
#[cfg(feature = "tls")]
use rivio_ktls::rustls;

#[cfg(all(feature = "tls", kernel_6_1))]
use rivio_http::server::serve_http2_multishot;

/// Handler: receives the body into a DIO file and echoes back the file contents.
async fn recv_to_file_handler<S: SocketMethods>(
    req: request::IncomingRequest<IncomingBody<S>>,
) -> Result<OutgoingResponse<Full<UsingIoBufferViewWrite>>, Infallible> {
    let tmp = tempfile::NamedTempFile::new().expect("create temp file");
    let path = tmp.path().to_path_buf();
    std::mem::forget(tmp);

    let mut body = req.into_body();
    let file = DioFile::create(&path).await.expect("DioFile::create");
    let bytes_written = body
        .recv_to_dio_file(file)
        .await
        .expect("recv_to_dio_file should succeed");

    // Read back via rivio async read → IoBuffer → freeze → Full.
    let read_back: IoBuffer = rivio::fs::read(&path).await.expect("read back file");
    std::fs::remove_file(&path).ok();

    assert_eq!(
        read_back.remaining() as u64,
        bytes_written,
        "file size should match reported bytes_written"
    );

    Ok(Response::ok(Full::from(read_back.freeze())))
}

/// Deterministic 4 KiB payload exceeding typical DIO block size.
fn test_payload() -> Vec<u8> {
    (0..4096).map(|i| (i % 251) as u8).collect()
}

#[cfg(feature = "http1")]
#[rivio::test(test = test_log::test)]
async fn test_recv_to_file_http1_singleshot() {
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let port = listener.local_addr().port().expect("port");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    rivio::spawn(async move {
        let config = Http1Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let config = config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                serve_http1(socket, config, service_fn(recv_to_file_handler)).await;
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

    let _ = rivio::time::Timer::new(Duration::from_millis(50)).await;
    let payload = test_payload();
    assert_roundtrip("http", port, &payload).await;
    let _ = shutdown_tx.send(());
}

#[cfg(all(feature = "http1", kernel_6_1))]
#[rivio::test(test = test_log::test)]
async fn test_recv_to_file_http1_multishot() {
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let port = listener.local_addr().port().expect("port");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    rivio::spawn(async move {
        let config = Http1Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let config = config.clone();
            async move {
                let socket = CloseGuard::new(ctx.socket);
                let group = rivio::executor::Executor::current()
                    .expect("executor")
                    .provided_buffer_groups_mut()
                    .alloc_group(64 * 1024, 16 * 1024);
                serve_http1_multishot(socket, config, service_fn(recv_to_file_handler), group)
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

    let _ = rivio::time::Timer::new(Duration::from_millis(50)).await;
    let payload = test_payload();
    assert_roundtrip("http", port, &payload).await;
    let _ = shutdown_tx.send(());
}

#[cfg(all(feature = "http2", feature = "tls"))]
#[rivio::test(test = test_log::test)]
async fn test_recv_to_file_http2_singleshot() {
    let (server_tls, client_tls) = make_tls_configs();
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let port = listener.local_addr().port().expect("port");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    rivio::spawn(async move {
        let h2_config = Http2Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let tls_cfg = server_tls.clone();
            let h2_config = h2_config.clone();
            async move {
                let tls_stream = TlsStream::accept(ctx.socket, tls_cfg, IoRequirements::default())
                    .await
                    .expect("TLS accept");
                let socket = CloseGuard::new(tls_stream);
                serve_http2(
                    socket,
                    h2_config,
                    service_fn(recv_to_file_handler),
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

    let _ = rivio::time::Timer::new(Duration::from_millis(50)).await;
    let payload = test_payload();
    assert_h2_roundtrip(client_tls, port, &payload).await;
    let _ = shutdown_tx.send(());
}

#[cfg(all(feature = "http2", feature = "tls", kernel_6_1))]
#[rivio::test(test = test_log::test)]
async fn test_recv_to_file_http2_multishot() {
    let (server_tls, client_tls) = make_tls_configs();
    let listener = TcpListener::bind(Ipv4SocketAddr::new(Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let port = listener.local_addr().port().expect("port");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    rivio::spawn(async move {
        let h2_config = Http2Config::default();
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            let tls_cfg = server_tls.clone();
            let h2_config = h2_config.clone();
            async move {
                let tls_stream = TlsStream::accept(ctx.socket, tls_cfg, IoRequirements::default())
                    .await
                    .expect("TLS accept");
                let socket = CloseGuard::new(tls_stream);
                let group = rivio::executor::Executor::current()
                    .expect("executor")
                    .provided_buffer_groups_mut()
                    .alloc_group(64 * 1024, 16 * 1024);
                serve_http2_multishot(
                    socket,
                    h2_config,
                    service_fn(recv_to_file_handler),
                    futures_util::future::pending(),
                    None,
                    group,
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

    let _ = rivio::time::Timer::new(Duration::from_millis(50)).await;
    let payload = test_payload();
    assert_h2_roundtrip(client_tls, port, &payload).await;
    let _ = shutdown_tx.send(());
}

/// Sends a POST over plain HTTP and asserts the response matches the payload.
async fn assert_roundtrip(scheme: &str, port: u16, payload: &[u8]) {
    let client = Client::builder()
        .with_resolver(rivio_dns::FixedResolver::localhost_v4())
        .build();

    let uri = format!("{scheme}://localhost:{port}/upload");
    let response = client
        .request(Method::Post, &uri)
        .send(Full::from(IoBuffer::copy_from_slice(payload)))
        .await
        .expect("request failed");
    assert_eq!(response.status(), 200);

    let mut response_body = response.into_body();
    let mut received = Vec::new();
    loop {
        let buf = response_body.recv(8192).await.expect("recv response");
        if !buf.has_remaining() {
            break;
        }
        received.extend_from_slice(buf.chunk());
    }
    assert_eq!(received, payload, "file contents should match sent payload");
}

/// Sends a POST over HTTPS (h2) and asserts the response matches the payload.
#[cfg(feature = "tls")]
async fn assert_h2_roundtrip(client_tls: Arc<rustls::ClientConfig>, port: u16, payload: &[u8]) {
    let mut builder = Client::builder().with_resolver(rivio_dns::FixedResolver::localhost_v4());
    builder.tls_config(client_tls);
    let client = builder.https_only().build();

    let uri = format!("https://localhost:{port}/upload");
    let response = client
        .request(Method::Post, &uri)
        .send(Full::from(IoBuffer::copy_from_slice(payload)))
        .await
        .expect("request failed");
    assert_eq!(response.status(), 200);

    let mut response_body = response.into_body();
    let mut received = Vec::new();
    loop {
        let buf = response_body.recv(8192).await.expect("recv response");
        if !buf.has_remaining() {
            break;
        }
        received.extend_from_slice(buf.chunk());
    }
    assert_eq!(received, payload, "file contents should match sent payload");
}

#[cfg(feature = "tls")]
fn make_tls_configs() -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>) {
    let key_pair = rcgen::KeyPair::generate().expect("keygen");
    let cert_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("valid cert params");
    let cert = cert_params
        .self_signed(&key_pair)
        .expect("self-signed cert");
    let cert_der = cert.der().clone();
    let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());

    let mut server_config =
        rustls::ServerConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der.clone()], key_der)
            .expect("valid server config");
    server_config.alpn_protocols = vec![b"h2".to_vec()];
    server_config.enable_secret_extraction = true;

    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der).expect("add cert");
    let mut client_config =
        rustls::ClientConfig::builder_with_provider(rivio_ktls::global_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(root_store)
            .with_no_client_auth();
    client_config.alpn_protocols = vec![b"h2".to_vec()];
    client_config.enable_secret_extraction = true;

    (Arc::new(server_config), Arc::new(client_config))
}
