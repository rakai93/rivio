//! Multishot recvmsg variant of the HTTP/2 server loop.
//!
//! [`serve_http2_multishot`] uses a single `recvmsg_multishot` operation for
//! the entire connection lifetime, delivering data into provided buffers.
//! The driver reassembles HTTP/2 frames from arbitrary buffer boundaries
//! via [`FrameReader`](crate::codec::http2::frame_reader::FrameReader).

use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use rivio::memory::io::IoMemory;
use rivio::net::socket::SocketMethods;
use rivio::uring::memory::provided_buffer::Group;
use rivio::uring::op::{RecvMsgFlags, RecvMsgMultishotModifier};
use rivio_service::Service;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::OutgoingBody;
use crate::codec::http2::connection::Http2Config;
use crate::codec::http2::driver::run_driver_reader_multishot;
use crate::codec::http2::write_queue::run_driver_writer;
use crate::request::IncomingRequest;
use crate::response::OutgoingResponse;

use super::{handshake_preface, run_h2_accept_loop};

/// Serves HTTP/2 requests on a connection using multishot recvmsg.
///
/// This is a kernel 6.1+ alternative to [`super::serve_http2`] that uses a
/// single `recvmsg_multishot` operation for the entire connection lifetime,
/// reducing per-frame I/O submission overhead.
///
/// # Buffer group sizing
///
/// Each provided buffer chunk must be large enough for the `io_uring_recvmsg_out`
/// header, socket address, control messages, and payload. For TLS connections,
/// `TlsStream::recvmsg_many` reserves at least `CMSG_SPACE(1)` (24 bytes on
/// `x86_64`) for kTLS control message headers. A chunk size of 16–32 KiB is
/// recommended for HTTP/2 (matching `max_frame_size` + overhead).
///
/// # Backpressure
///
/// When the provided buffer group is exhausted, the kernel fails the multishot
/// operation and the connection is closed.
///
/// # Panics
///
/// Panics if the number of in-flight stream handlers exceeds
/// `config.max_concurrent_streams` (or 256 if unset).
pub async fn serve_http2_multishot<Svc, Sock, B, Sig>(
    socket: Sock,
    config: Http2Config,
    service: Svc,
    shutdown_signal: Sig,
    drain_timeout: Option<Duration>,
    group: Group<IoMemory>,
) where
    Sock: SocketMethods + 'static,
    Svc: Service<
            IncomingRequest<IncomingBody<Sock>>,
            Response = OutgoingResponse<B>,
            Error = Infallible,
        > + 'static,
    Svc::Future: 'static,
    <Svc::Future as Future>::Output: 'static,
    B: OutgoingBody<Sock> + 'static,
    B::Error: fmt::Debug,
    Sig: Future<Output = ()>,
{
    let (conn, events, write_tx, write_rx, acc) =
        match Box::pin(handshake_preface(socket, &config)).await {
            Ok(c) => c,
            Err(e) => {
                tracing::debug!("H2 multishot preface failed: {e}");
                return;
            }
        };

    // Ensure the provided buffer group is registered with the kernel.
    rivio::await_group_ready(&group).await;

    conn.start_multishot_stream(
        group,
        RecvMsgFlags::default(),
        RecvMsgMultishotModifier::default(),
    );

    rivio::spawn_background(run_driver_reader_multishot(Rc::clone(&conn), write_tx, acc)).detach();
    rivio::spawn_background(run_driver_writer(Rc::clone(&conn), write_rx)).detach();

    run_h2_accept_loop(
        conn,
        events,
        service,
        &config,
        shutdown_signal,
        drain_timeout,
    )
    .await;
}
