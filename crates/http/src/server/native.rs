//! Native HTTP server accept loop.
//!
//! The [`serve`] function accepts connections from a listener and dispatches
//! them to an accept service. The accept service's work future runs the
//! entire connection lifecycle as a spawned task.

use std::fmt::Display;
use std::future::Future;

use futures_util::{FutureExt, StreamExt};
use rivio::net::TcpListener;
use rivio::task_set::TaskSet;
use rivio::uring::AsSocketAddr;
use rivio::uring::op::AcceptFlags;
use rivio_service::Service;

use super::{AcceptContext, ServerConfig};

/// Accepts connections and serves them using the provided accept service.
///
/// The accept service controls admission (global backpressure) and produces
/// a work future per connection that runs the entire connection lifecycle.
///
/// # Shutdown behavior
///
/// The loop runs until the `shutdown` future resolves. After shutdown:
///
/// 1. **No new connections are accepted** — the accept loop exits
///    immediately.
/// 2. **In-flight connections continue running** — they are NOT cancelled.
///    This gives connection handlers time to drain gracefully (e.g.,
///    finish writing responses, send GOAWAY on HTTP/2 connections).
/// 3. **A drain deadline is enforced** — if `drain_timeout` is `Some`,
///    connections that haven't finished within the deadline are cancelled.
///    If `None`, `serve` waits indefinitely for all connections to
///    complete.
///
/// # Graceful shutdown pattern
///
/// For HTTP/2 connections to drain cleanly, they need to know that
/// shutdown was requested. Use a [`Latch`](rivio::sync::Latch) to
/// broadcast the signal to both the accept loop and all active
/// connections simultaneously:
///
/// ```rust,no_run
/// use std::convert::Infallible;
/// use std::rc::Rc;
/// use std::time::Duration;
///
/// use rivio::prelude::*;
/// use rivio::sync::Latch;
/// use rivio_http::prelude::*;
/// use rivio_http::server::{AcceptContext, ServerConfig};
/// use rivio_service::service_fn;
///
/// # async fn run() {
/// # let listener: rivio::net::TcpListener<rivio::uring::Ipv4SocketAddr> = todo!();
/// let shutdown = Rc::new(Latch::new());
///
/// // Bridge OS signal → latch.
/// let trigger = Rc::clone(&shutdown);
/// rivio::spawn(async move {
///     rivio::signal::shutdown().await;
///     trigger.trigger();
/// }).detach();
///
/// let accept_service = service_fn(move |ctx: AcceptContext<_>| {
///     let shutdown_fut = shutdown.clone().triggered_owned();
///     async move {
///         let socket = CloseGuard::new(ctx.socket);
///         serve_http2(
///             socket,
///             Http2Config::default(),
///             service_fn(|_req| async {
///                 Ok::<_, Infallible>(Response::ok(Empty))
///             }),
///             shutdown_fut,
///             Some(Duration::from_secs(30)),
///         ).await;
///         Ok::<(), Infallible>(())
///     }
/// });
///
/// // The same latch stops the accept loop AND signals connections.
/// let config = ServerConfig { drain_timeout: Some(Duration::from_secs(30)) };
/// serve(listener, accept_service, shutdown.triggered(), config).await;
/// # }
/// ```
///
/// # Accept service contract
///
/// - `Service<AcceptContext<A>>` — receives the accepted socket
/// - `Response = ()` — the work future completes with unit on success
/// - `Error: Display` — admission/work errors are logged, not propagated
/// - `Future: 'static` — the work future is spawned into a task set
pub async fn serve<A, Svc>(
    listener: TcpListener<A>,
    accept_service: Svc,
    shutdown: impl Future,
    config: ServerConfig,
) where
    A: AsSocketAddr,
    Svc: Service<AcceptContext<A>, Response = ()>,
    Svc::Error: Display,
    Svc::Future: Future<Output = Result<(), Svc::Error>> + 'static,
{
    let mut set: TaskSet<()> = TaskSet::new();
    let mut accept = std::pin::pin!(listener.accept_many(AcceptFlags::default()));
    let mut shutdown = std::pin::pin!(shutdown.fuse());

    tracing::info!("Accept loop started");

    loop {
        rivio::select_biased! {
            _ = shutdown => {
                tracing::info!("Shutdown signal received, stopping accept loop");
                break;
            },
            socket = accept.next() => {
                let Some(socket) = socket else { break };
                let socket = match socket {
                    Ok(s) => s,
                    Err(e) => {
                        tracing::warn!("Accept failed: {e}");
                        continue;
                    }
                };
                tracing::debug!("Accepted new connection");
                let ctx = AcceptContext { socket };
                match accept_service.call(ctx).await {
                    Ok(work) => {
                        set.spawn(async move {
                            if let Err(err) = work.await {
                                tracing::error!("Connection failed: {err}");
                            }
                        });
                    }
                    Err(e) => {
                        tracing::debug!("Connection rejected: {e}");
                    }
                }
            },
        }
    }

    // Drain: give in-flight connections time to finish gracefully.
    // Connection handlers that received a shutdown signal (e.g., via a
    // shared Latch) will actively drain; others will complete naturally.
    if let Some(timeout) = config.drain_timeout {
        let mut timer = std::pin::pin!(rivio::time::Timer::new(timeout).fuse());
        loop {
            let mut next = std::pin::pin!(set.next().fuse());
            rivio::select_biased! {
                result = next => {
                    if result.is_none() { break; }
                },
                _ = timer => {
                    tracing::debug!("Drain timeout reached, cancelling remaining connections");
                    set.cancel_all();
                    break;
                },
            }
        }
    } else {
        while set.next().await.is_some() {}
    }

    // The accept stream (pinned on the stack) is dropped here, releasing
    // the borrow on listener before we close it.
    #[allow(clippy::drop_non_drop)] // Intentional: ends the borrow on `listener`
    drop(accept);
    let _ = listener.close().await;
}
