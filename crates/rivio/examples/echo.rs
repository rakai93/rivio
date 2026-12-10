use std::{net::IpAddr, time::Duration};

use bytes::Buf;
use clap::Parser;
use futures_util::TryStreamExt;
use mimalloc::MiMalloc;
use rivio::uring::{
    AnySocketAddr,
    op::{AcceptFlags, RecvFlags, SendFlags},
};
use rivio::{
    executor::ExecutorBuilder,
    memory::io::using_io_buffer_write,
    net::{TcpListener, TcpStream, socket::SocketMethods},
    prelude::*,
};

#[cfg(kernel_6_1)]
use futures_util::StreamExt;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// TCP echo server using rivio
#[derive(clap::Parser)]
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

    /// The IP address to bind to
    #[arg(short, long, default_value = "127.0.0.1")]
    bind: IpAddr,

    /// The port to bind to
    #[arg(short, long, default_value_t = 3000)]
    port: u16,

    /// Buffer size for recv/send operations (bytes)
    #[arg(long, default_value_t = 4096)]
    buffer_size: usize,

    /// If set, uses multishot accept to accept multiple connections efficiently
    #[arg(long, default_value_t = false)]
    multishot_accept: bool,

    /// If set, uses multishot recv with provided buffer groups per connection
    #[cfg_attr(not(kernel_6_1), arg(long, default_value_t = false, hide = true))]
    #[cfg_attr(kernel_6_1, arg(long, default_value_t = false))]
    multishot_recv: bool,

    /// If set, applies a per-recv timeout (in seconds) to each connection
    #[arg(long)]
    recv_timeout: Option<u64>,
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
        builder.sqpoll(&rivio_uring::Sqpoll::new(Duration::from_millis(
            args.sqpoll_idle,
        )));
    }
    args
}

#[rivio::main(before = before)]
async fn main(args: Args) -> rivio::Result<()> {
    echo(args).await
}

async fn echo(args: Args) -> rivio::Result<()> {
    let listener = TcpListener::bind((args.bind, args.port)).await?;
    tracing::info!(
        "Listening for incoming connections at {}",
        listener.local_addr()
    );

    let recv_timeout = args.recv_timeout.map(Duration::from_secs);

    if args.multishot_accept {
        accept_many(
            &listener,
            args.multishot_recv,
            recv_timeout,
            args.buffer_size,
        )
        .await
    } else {
        accept_loop(
            &listener,
            args.multishot_recv,
            recv_timeout,
            args.buffer_size,
        )
        .await
    }
}

async fn accept_loop(
    listener: &TcpListener<AnySocketAddr>,
    multishot_recv: bool,
    recv_timeout: Option<Duration>,
    buffer_size: usize,
) -> rivio::Result<()> {
    loop {
        let connection = listener.accept(AcceptFlags::default()).await?;
        tracing::info!("Got new connection from {}", connection.peer_addr());
        #[cfg(kernel_6_1)]
        if multishot_recv {
            rivio::spawn(handle_multishot_recv(connection)).detach();
            continue;
        }
        let _ = multishot_recv;
        rivio::spawn(handle_single_recv(connection, recv_timeout, buffer_size)).detach();
    }
}

async fn accept_many(
    listener: &TcpListener<AnySocketAddr>,
    multishot_recv: bool,
    recv_timeout: Option<Duration>,
    buffer_size: usize,
) -> rivio::Result<()> {
    let mut accept_stream = std::pin::pin!(listener.accept_many(AcceptFlags::default()));
    while let Some(connection) = accept_stream.as_mut().try_next().await? {
        tracing::info!("Got new connection from {}", connection.peer_addr());
        #[cfg(kernel_6_1)]
        if multishot_recv {
            rivio::spawn(handle_multishot_recv(connection)).detach();
            continue;
        }
        let _ = multishot_recv;
        rivio::spawn(handle_single_recv(connection, recv_timeout, buffer_size)).detach();
    }
    Ok(())
}

async fn handle_single_recv(
    connection: TcpStream<AnySocketAddr>,
    recv_timeout: Option<Duration>,
    buffer_size: usize,
) {
    let mut buffer = rivio::alloc_io_buffer(buffer_size);

    loop {
        let recv_future = connection.recv(buffer, RecvFlags::default());
        buffer = match if let Some(timeout) = recv_timeout {
            recv_future.timeout(timeout).await
        } else {
            recv_future.await
        } {
            Ok(buf) => buf,
            Err(err) => {
                if err
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::TimedOut)
                {
                    tracing::warn!("Connection from {} timed out", connection.peer_addr());
                } else {
                    tracing::warn!(
                        "Error while receiving data from {}: {err}",
                        connection.peer_addr()
                    );
                }
                let _ = connection.close().await;
                return;
            }
        };

        if buffer.as_ref().is_empty() {
            break;
        }

        let num_bytes = buffer.remaining();

        while buffer.has_remaining() {
            match connection
                .send(using_io_buffer_write(buffer), SendFlags::default())
                .await
            {
                Ok((b, _)) => {
                    buffer = b;
                }
                Err(err) => {
                    tracing::warn!(
                        "Error while sending data to {}: {err}",
                        connection.peer_addr()
                    );
                    return;
                }
            }
        }

        tracing::info!(
            "Echoed {num_bytes} bytes back to {}",
            connection.peer_addr()
        );
        buffer.reset();
    }

    tracing::info!("Connection from {} closed", connection.peer_addr());
    let _ = connection.close().await;
}

#[cfg(kernel_6_1)]
async fn handle_multishot_recv(connection: TcpStream<AnySocketAddr>) {
    let group = Executor::current()
        .unwrap()
        .provided_buffer_groups_mut()
        .alloc_group(2048, 512);
    rivio::await_group_ready(&group).await;

    {
        let mut stream =
            std::pin::pin!(connection.recv_many(using_group(group), RecvFlags::default()));

        while let Some(result) = stream.as_mut().next().await {
            match result {
                Ok(mut buffer) => {
                    if buffer.as_ref().is_empty() {
                        break;
                    }
                    let num_bytes = buffer.remaining();

                    while buffer.has_remaining() {
                        match connection
                            .send(using_io_buffer_write(buffer), SendFlags::default())
                            .await
                        {
                            Ok((b, _)) => {
                                buffer = b;
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "Error while sending data to {}: {err}",
                                    connection.peer_addr()
                                );
                                return;
                            }
                        }
                    }

                    tracing::info!(
                        "Echoed {num_bytes} bytes back to {}",
                        connection.peer_addr()
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        "Error while receiving data from {}: {err}",
                        connection.peer_addr()
                    );
                    return;
                }
            }
        }
    }

    tracing::info!("Connection from {} closed", connection.peer_addr());
    let _ = connection.close().await;
}
