//! HTTP/HTTPS client example using the native rivio-http client.
//!
//! Fetches a URL and prints the response status and body.

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use bytes::Buf;
use clap::Parser;
use mimalloc::MiMalloc;
use rivio::executor::ExecutorBuilder;
use rivio_http::prelude::*;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// Fetch a URL and print the response.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// If given, I/O memory will be pre-allocated and pre-registered with the kernel
    #[arg(long)]
    io_memory: Option<usize>,

    /// Enable SQPOLL mode for io_uring kernel-side submission polling
    #[arg(long, default_value_t = false)]
    sqpoll: bool,

    /// SQPOLL idle timeout in milliseconds (kernel poll thread sleeps after this)
    #[arg(long, default_value_t = 1000)]
    sqpoll_idle: u64,

    /// URL to fetch
    url: String,

    /// Path to a CA certificate file to trust (PEM format)
    #[arg(long)]
    cacert: Option<String>,
}

fn before(builder: &mut ExecutorBuilder) -> Args {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    if let Some(io_memory) = args.io_memory {
        builder.io_memory(io_memory);
    }
    if args.sqpoll {
        builder.sqpoll(&rivio::uring::Sqpoll::new(Duration::from_millis(
            args.sqpoll_idle,
        )));
    }
    args
}

#[rivio::main(before = before)]
async fn main(args: Args) {
    let mut builder = Client::builder();
    if let Some(cacert_path) = &args.cacert {
        let pem = std::fs::read(cacert_path).expect("failed to read CA cert");
        let certs = rustls_pemfile::certs(&mut pem.as_slice())
            .collect::<Result<Vec<_>, _>>()
            .expect("failed to parse CA cert PEM");
        let mut root_store = rivio_ktls::rustls::RootCertStore::empty();
        for cert in certs {
            root_store.add(cert).expect("failed to add CA cert");
        }
        let mut tls_config = rivio_ktls::rustls::ClientConfig::builder_with_provider(
            rivio_ktls::global_crypto_provider(),
        )
        .with_safe_default_protocol_versions()
        .expect("no safe default protocol versions available")
        .with_root_certificates(root_store)
        .with_no_client_auth();
        tls_config.enable_secret_extraction = true;
        builder.tls_config(Arc::new(tls_config));
    }
    let client = builder.build();

    tracing::info!(url = %args.url, "Sending request");

    let response = match client.request(Method::Get, &args.url).send(Empty).await {
        Ok(r) => r,
        Err(e) => {
            eprintln!("request failed: {e:?}");
            std::process::exit(1);
        }
    };

    let status = response.status();
    println!(
        "HTTP {} {}",
        status.as_u16(),
        status.canonical_reason().unwrap_or("")
    );

    let mut body = response.into_body();
    let mut total_bytes = 0usize;
    loop {
        let buf = body.recv(4096).await.expect("recv failed");
        if buf.remaining() == 0 {
            break;
        }
        let chunk = buf.chunk();
        total_bytes += chunk.len();
        std::io::stdout().write_all(chunk).expect("write stdout");
    }

    tracing::info!(%status, total_bytes, "Response received");
}
