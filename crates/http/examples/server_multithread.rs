//! Multi-threaded HTTP/HTTPS server using rivio-http.
//!
//! Each thread binds to the same port with SO_REUSEPORT, letting the kernel
//! round-robin incoming connections across threads.

use std::convert::Infallible;
use std::net::IpAddr;
use std::rc::Rc;
use std::time::Duration;

#[cfg(feature = "tls")]
use std::sync::Arc;

use clap::Parser;
use mimalloc::MiMalloc;
use rivio::prelude::*;
use rivio::sync::Latch;
use rivio_http::prelude::*;
use rivio_http::server::{AcceptContext, ServerConfig};
use rivio_service::layer::{ConcurrencyLimitLayer, ConcurrencyLimitService, Layer};
use rivio_service::service_fn;

#[cfg(kernel_6_1)]
use rivio_http::server::serve_http1_multishot;
#[cfg(kernel_6_1)]
use rivio_http::server::serve_http2_multishot;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Multi-threaded HTTP/HTTPS server using rivio-http.
///
/// Each thread binds to the same port with SO_REUSEPORT, letting the kernel
/// round-robin incoming connections across threads.
#[derive(Clone, Parser)]
#[command(version, about)]
struct Args {
    /// IP address to bind to
    #[arg(short, long, default_value = "0.0.0.0")]
    bind: IpAddr,

    /// Port to listen on
    #[arg(short, long, default_value_t = 3000)]
    port: u16,

    /// Number of worker threads
    #[arg(short = 'n', long, default_value_t = 4)]
    threads: usize,

    /// If given, I/O memory will be pre-allocated and pre-registered with the kernel
    #[arg(long)]
    io_memory: Option<usize>,

    /// Enable SQPOLL mode for io_uring kernel-side submission polling
    #[arg(long, default_value_t = false)]
    sqpoll: bool,

    /// SQPOLL idle timeout in milliseconds (kernel poll thread sleeps after this)
    #[arg(long, default_value_t = 1000)]
    sqpoll_idle: u64,

    /// Graceful shutdown drain timeout in seconds
    #[arg(long, default_value_t = 30)]
    drain_timeout: u64,

    /// Path to TLS certificate file (PEM format)
    #[cfg(feature = "tls")]
    #[arg(long)]
    cert: Option<String>,

    /// Path to TLS private key file (PEM format)
    #[cfg(feature = "tls")]
    #[arg(long)]
    key: Option<String>,

    /// Use multishot recvmsg for the HTTP/1.1 server loop (kernel 6.1+)
    #[cfg(kernel_6_1)]
    #[arg(long, default_value_t = false)]
    multishot: bool,

    /// Maximum number of concurrent connections per thread. Sets ring size and
    /// applies a concurrency limit layer so the server never overwhelms the
    /// submission queue. The total server-wide limit is this value × `--threads`.
    #[arg(long)]
    max_connections: Option<usize>,
}

#[cfg(feature = "tls")]
type TlsConfig = Option<Arc<rivio_ktls::rustls::ServerConfig>>;
#[cfg(not(feature = "tls"))]
type TlsConfig = ();

fn before(builder: &mut ExecutorPoolBuilder) -> (Args, TlsConfig) {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    builder.num_threads(args.threads);

    let io_memory = args.io_memory;
    let max_connections = args.max_connections;
    builder.before(move |executor_builder| {
        if let Some(io_memory) = io_memory {
            executor_builder.io_memory(io_memory);
        }
        if let Some(max_conn) = max_connections {
            let entries =
                u32::try_from(max_conn * 4 + 64).expect("max_connections too large for ring size");
            executor_builder.with_uring_builder(|uring| {
                uring.entries(entries);
            });
        }
    });

    if args.sqpoll {
        builder.shared_sqpoll(rivio::uring::Sqpoll::new(Duration::from_millis(
            args.sqpoll_idle,
        )));
    }

    #[cfg(feature = "tls")]
    let tls_config = load_tls_config(&args);
    #[cfg(not(feature = "tls"))]
    let tls_config = ();

    #[cfg(feature = "tls")]
    let scheme = if tls_config.is_some() {
        "https"
    } else {
        "http"
    };
    #[cfg(not(feature = "tls"))]
    let scheme = "http";

    println!(
        "Starting {threads} worker threads on {scheme}://{bind}:{port}",
        threads = args.threads,
        bind = args.bind,
        port = args.port,
    );

    (args, tls_config)
}

#[rivio::pool(before_pool = before)]
async fn main(thread_id: usize, (args, tls_config): (Args, TlsConfig)) {
    let drain_timeout = Duration::from_secs(args.drain_timeout);
    let listener = rivio::net::TcpListenerBuilder::new()
        .reuseport(true)
        .bind((args.bind, args.port))
        .await
        .expect("failed to bind listener");

    #[cfg(feature = "http1")]
    let h1_config = Http1Config::default();
    #[cfg(feature = "http2")]
    let h2_config = Http2Config::default();

    let shutdown = Rc::new(Latch::new());
    let trigger = Rc::clone(&shutdown);
    rivio::spawn(async move {
        let _ = rivio::signal::shutdown().await;
        trigger.trigger();
    })
    .detach();

    #[cfg(feature = "tls")]
    if let Some(tls_config) = tls_config {
        let shutdown_for_serve = Rc::clone(&shutdown);
        let accept_service = service_fn(move |ctx: AcceptContext<_>| {
            #[cfg(feature = "http1")]
            let h1_config = h1_config.clone();
            #[cfg(feature = "http2")]
            let h2_config = h2_config.clone();
            let tls_config = tls_config.clone();
            #[cfg(feature = "http2")]
            let shutdown_fut = shutdown.clone().triggered_owned();
            #[cfg(kernel_6_1)]
            let multishot = args.multishot;
            async move {
                let tls_stream = match rivio_ktls::TlsStream::accept(
                    ctx.socket,
                    tls_config,
                    rivio::memory::io::IoRequirements::default(),
                )
                .await
                {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::error!("TLS handshake failed: {e}");
                        return Ok(());
                    }
                };
                let socket = CloseGuard::new(tls_stream);
                let alpn = socket.alpn_protocol().map(<[u8]>::to_vec);
                match alpn.as_deref() {
                    #[cfg(feature = "http2")]
                    Some(b"h2") => {
                        #[cfg(kernel_6_1)]
                        if multishot {
                            let group = rivio::executor::Executor::current()
                                .expect("executor must be running")
                                .provided_buffer_groups_mut()
                                .alloc_group(128 * 16 * 1024, 16 * 1024);
                            serve_http2_multishot(
                                socket,
                                h2_config,
                                service_fn(move |_req| {
                                    let body = format!("Hello from thread {thread_id}!\n");
                                    async move { Ok::<_, Infallible>(Response::ok(Full::from(body))) }
                                }),
                                shutdown_fut,
                                Some(Duration::from_secs(30)),
                                group,
                            )
                            .await;
                            return Ok(());
                        }
                        serve_http2(
                            socket,
                            h2_config,
                            service_fn(move |_req| {
                                let body = format!("Hello from thread {thread_id}!\n");
                                async move { Ok::<_, Infallible>(Response::ok(Full::from(body))) }
                            }),
                            shutdown_fut,
                            Some(Duration::from_secs(30)),
                        )
                        .await;
                    }
                    #[cfg(feature = "http1")]
                    Some(b"http/1.1") | None => {
                        serve_http1(
                            socket,
                            h1_config,
                            service_fn(move |_req| {
                                let body = format!("Hello from thread {thread_id}!\n");
                                async move { Ok::<_, Infallible>(Response::ok(Full::from(body))) }
                            }),
                        )
                        .await;
                    }
                    Some(other) => {
                        tracing::warn!(
                            alpn = %String::from_utf8_lossy(other),
                            "No enabled protocol matched negotiated ALPN, closing"
                        );
                    }
                    #[cfg(not(feature = "http1"))]
                    None => {}
                }
                Ok::<(), Infallible>(())
            }
        });

        serve(
            listener,
            limit_concurrency(accept_service, args.max_connections),
            shutdown_for_serve.triggered(),
            ServerConfig {
                drain_timeout: Some(drain_timeout),
            },
        )
        .await;
        return;
    }

    // Plaintext path: HTTP/1.1 only.
    let shutdown_for_serve = Rc::clone(&shutdown);
    let accept_service = service_fn(move |ctx: AcceptContext<_>| {
        #[cfg(feature = "http1")]
        let h1_config = h1_config.clone();
        #[cfg(kernel_6_1)]
        let multishot = args.multishot;
        async move {
            let socket = CloseGuard::new(ctx.socket);
            #[cfg(feature = "http1")]
            {
                #[cfg(kernel_6_1)]
                if multishot {
                    let group = rivio::executor::Executor::current()
                        .expect("executor must be running")
                        .provided_buffer_groups_mut()
                        .alloc_group(128 * 16 * 1024, 16 * 1024);
                    serve_http1_multishot(
                        socket,
                        h1_config,
                        service_fn(move |_req| {
                            let body = format!("Hello from thread {thread_id}!\n");
                            async move { Ok::<_, Infallible>(Response::ok(Full::from(body))) }
                        }),
                        group,
                    )
                    .await;
                    return Ok(());
                }
                serve_http1(
                    socket,
                    h1_config,
                    service_fn(move |_req| {
                        let body = format!("Hello from thread {thread_id}!\n");
                        async move { Ok::<_, Infallible>(Response::ok(Full::from(body))) }
                    }),
                )
                .await;
            }
            Ok::<(), Infallible>(())
        }
    });

    serve(
        listener,
        limit_concurrency(accept_service, args.max_connections),
        shutdown_for_serve.triggered(),
        ServerConfig {
            drain_timeout: Some(drain_timeout),
        },
    )
    .await;
}

fn limit_concurrency<S>(service: S, max_connections: Option<usize>) -> ConcurrencyLimitService<S> {
    let limit = max_connections.unwrap_or(usize::MAX);
    ConcurrencyLimitLayer::new(limit).layer(service)
}

#[cfg(feature = "tls")]
fn load_tls_config(args: &Args) -> Option<Arc<rivio_ktls::rustls::ServerConfig>> {
    let (cert_path, key_path) = match (&args.cert, &args.key) {
        (Some(c), Some(k)) => (c, k),
        (None, None) => return None,
        _ => {
            eprintln!("error: both --cert and --key are required for TLS");
            std::process::exit(1);
        }
    };

    let cert_pem = std::fs::read(cert_path).expect("failed to read certificate file");
    let key_pem = std::fs::read(key_path).expect("failed to read key file");

    let certs: Vec<_> = rustls_pemfile::certs(&mut &cert_pem[..])
        .map(|r| r.expect("invalid certificate PEM"))
        .collect();
    let key = rustls_pemfile::private_key(&mut &key_pem[..])
        .expect("failed to parse key PEM")
        .expect("no private key found in PEM file");

    let mut config = rivio_ktls::rustls::ServerConfig::builder_with_provider(
        rivio_ktls::global_crypto_provider(),
    )
    .with_safe_default_protocol_versions()
    .expect("no safe default protocol versions available")
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .expect("invalid certificate/key");
    config.alpn_protocols = Vec::new();
    #[cfg(feature = "http2")]
    config.alpn_protocols.push(b"h2".to_vec());
    #[cfg(feature = "http1")]
    config.alpn_protocols.push(b"http/1.1".to_vec());
    config.enable_secret_extraction = true;

    Some(Arc::new(config))
}
