//! Client-side HTTP/2 connection management.
//!
//! Contains the client preface exchange ([`dial`]) and request sending
//! ([`send_request`]) — orchestration logic that bridges protocol-level
//! connection operations with client-specific body and error types.

use std::mem;
use std::rc::Rc;

use error_stack::{Report, ResultExt};
use rivio::memory::io::IoBuffer;
use rivio::net::socket::SocketMethods;
use rivio::uring::op::SendFlags;
use rivio_codec::BufAccumulator;
use rivio_service::Service;

use crate::body::incoming::IncomingBody;
use crate::body::outgoing::{BoxBody, OutgoingBody};
use crate::codec::http2::Http2ErrorCode;
use crate::codec::http2::connection::{
    Http2Config, Http2Connection, MuxState, header_list_size, recv_frame,
};
use crate::codec::http2::driver::{HeadDelivery, run_driver_reader};
use crate::codec::http2::frame::{FrameType, flags};
use crate::codec::http2::frame_reader::Http2FrameDecoder;
use crate::codec::http2::settings::Settings;
use crate::codec::http2::stream_channel::StreamEvent;
use crate::codec::http2::write_queue::{
    ControlMessage, HeadersKind, run_driver_writer, send_headers_via_writer,
};
use crate::request::OutgoingRequest;
use crate::response::{IncomingResponse, Response};
use crate::version::Version;

use super::error::ClientError;
use super::push::{PushedResponse, run_push_consumer};

/// RAII guard that cleans up an in-flight HTTP/2 stream on drop.
///
/// Removes the stream slot from `StreamTable`, decrements the connection's
/// `active_streams` counter, and conservatively sends `RST_STREAM(CANCEL)`
/// to the peer on a detached background task — covering all error and
/// cancellation paths between [`Http2Connection::allocate_stream_id`] (which bumps
/// `active_streams`) and the construction of [`IncomingBody::http2`].
struct StreamCleanupGuard<'a, S: SocketMethods> {
    conn: &'a Rc<Http2Connection<S>>,
    stream_id: u32,
}

impl<S: SocketMethods + 'static> Drop for StreamCleanupGuard<'_, S> {
    fn drop(&mut self) {
        self.conn.streams().borrow_mut().remove(self.stream_id);
        self.conn.remove_stream_send_window(self.stream_id);
        self.conn.decrement_active_streams();

        if self.conn.state() == MuxState::Active {
            let conn = Rc::clone(self.conn);
            let stream_id = self.stream_id;
            rivio::spawn_background(async move {
                let _ = conn
                    .write_tx()
                    .send(ControlMessage::rst_stream(
                        stream_id,
                        Http2ErrorCode::Cancel,
                    ))
                    .await;
            })
            .detach();
        }
    }
}

/// Performs the client-side HTTP/2 connection preface exchange and spawns
/// the driver task.
///
/// Sends the client magic + SETTINGS, receives server SETTINGS, exchanges
/// SETTINGS ACKs, and collects any `WINDOW_UPDATE`s received during the
/// preface. Constructs the [`Http2Connection`] and spawns [`run_driver`]
/// as the sole reader. Returns an `Rc` to the connection.
///
/// If `push_service` is `Some`, spawns a background push consumer that
/// receives `PUSH_PROMISE` events and drives the service. Otherwise,
/// the events channel is dropped and push promises are silently discarded
/// by the driver.
pub(crate) async fn dial<S, Svc>(
    socket: S,
    config: Http2Config,
    push_service: Option<Rc<Svc>>,
) -> Result<Rc<Http2Connection<S>>, Report<ClientError>>
where
    S: SocketMethods + 'static,
    Svc: Service<PushedResponse<S>, Response = (), Error = std::convert::Infallible> + 'static,
    Svc::Future: 'static,
{
    let local_settings = Settings {
        enable_push: config.enable_push,
        initial_window_size: config.initial_window_size,
        max_frame_size: config.max_frame_size,
        max_header_list_size: config.max_header_list_size,
        ..Settings::default()
    };

    // Send connection preface: magic + SETTINGS
    let preface = IoBuffer::copy_from_slice(crate::codec::http2::CONNECTION_PREFACE);
    socket
        .send(preface, SendFlags::MORE)
        .await
        .change_context(ClientError::Io)
        .attach("sending connection preface")?;

    let settings_frame = local_settings.to_frame();
    socket
        .send(settings_frame, SendFlags::empty())
        .await
        .change_context(ClientError::Io)
        .attach("sending initial SETTINGS")?;

    // Receive server SETTINGS
    let mut peer_settings = Settings::default();
    let decoder = Http2FrameDecoder::new();
    let acc = BufAccumulator::new();
    let (header, payload, mut decoder, mut acc) = recv_frame(&socket, decoder, acc)
        .await
        .change_context(ClientError::Http2Protocol)?;
    if header.frame_type != Some(FrameType::Settings) || header.flags & flags::ACK != 0 {
        return Err(
            Report::new(ClientError::Http2Protocol).attach("first server frame is not SETTINGS")
        );
    }
    if let Some(ref payload) = payload {
        peer_settings
            .apply(payload.as_ref())
            .change_context(ClientError::Http2Protocol)?;
    }

    // Send SETTINGS ACK
    let ack = Settings::ack_frame();
    socket
        .send(ack, SendFlags::empty())
        .await
        .change_context(ClientError::Io)
        .attach("sending SETTINGS ACK")?;

    // Wait for server's ACK of our SETTINGS.
    // Collect WINDOW_UPDATEs received before the ACK.
    let mut preface_window_increments: Vec<(u32, u32)> = Vec::new();
    loop {
        let (h, p, d, a) = recv_frame(&socket, decoder, acc)
            .await
            .change_context(ClientError::Http2Protocol)?;
        decoder = d;
        acc = a;
        if h.frame_type == Some(FrameType::Settings) && h.flags & flags::ACK != 0 {
            break;
        }
        if h.frame_type == Some(FrameType::WindowUpdate)
            && let Some(ref buf) = p
            && buf.as_ref().len() == 4
        {
            let data = buf.as_ref();
            let increment = u32::from_be_bytes([data[0] & 0x7F, data[1], data[2], data[3]]);
            preface_window_increments.push((h.stream_id, increment));
        }
    }

    let (write_tx, write_rx) = rivio::channel::mpsc::unbounded();
    let (events_tx, events_rx) =
        rivio::channel::mpsc::channel(config.effective_event_buffer_size());
    let conn = Rc::new(Http2Connection::new(
        socket,
        peer_settings,
        &local_settings,
        &config,
        &preface_window_increments,
        /* is_server */ false,
        write_tx.clone(),
        events_tx,
    ));
    rivio::spawn_background(run_driver_reader(Rc::clone(&conn), write_tx, acc)).detach();
    rivio::spawn_background(run_driver_writer(Rc::clone(&conn), write_rx)).detach();
    if let Some(service) = push_service {
        rivio::spawn_background(run_push_consumer(Rc::clone(&conn), events_rx, service)).detach();
    }
    tracing::debug!("H2 connection established");
    Ok(conn)
}

/// Sends an HTTP request over an HTTP/2 connection and returns the response.
///
/// Allocates a new stream, registers a [`StreamChannel`] with the driver,
/// validates header list size, sends HEADERS + body DATA frames, and awaits
/// the response head via the driver-delivered [`StreamEvent::Headers`].
pub(crate) async fn send_request<S: SocketMethods + 'static>(
    conn: Rc<Http2Connection<S>>,
    request: OutgoingRequest<BoxBody<S>>,
) -> Result<IncomingResponse<IncomingBody<S>>, Report<ClientError>> {
    let stream_id = conn
        .allocate_stream_id()
        .await
        .ok_or_else(|| Report::new(ClientError::ConnectionClosing))?;

    tracing::trace!(stream_id, "Allocated H2 stream");

    let cleanup_guard = StreamCleanupGuard {
        conn: &conn,
        stream_id,
    };

    // Re-check the connection state inside the guard scope. `allocate_stream_id`
    // self-promotes to `Draining` when it hands out the last legal client
    // stream ID; catch that here before any I/O.
    if conn.state() != MuxState::Active {
        return Err(Report::new(ClientError::ConnectionClosing));
    }

    let (parts, body) = request.into_parts();

    // Validate header list size against peer's max_header_list_size
    {
        let peer_settings = conn.peer_settings.borrow_mut();
        if let Some(max_size) = peer_settings.max_header_list_size {
            let size = header_list_size(&parts, Some(b"https"));
            if size > u64::from(max_size) {
                return Err(Report::new(ClientError::HeaderListTooLarge));
            }
        }
    }

    // Register the slot with a StreamChannel for grant-based delivery.
    let channel = conn
        .streams()
        .borrow_mut()
        .allocate_stream(stream_id, conn.initial_window_size());
    conn.register_stream_send_window(stream_id);

    // Encode and send HEADERS.
    let has_body = body.content_length() != Some(0);
    send_headers_via_writer(
        conn.write_tx(),
        stream_id,
        HeadersKind::Request {
            head: parts,
            scheme: Some(b"https".to_vec()),
        },
        !has_body,
    )
    .await
    .change_context(ClientError::Io)?;

    // Send body as DATA frames
    if has_body {
        let trailers = body.trailers();
        let max_frame_size = conn.peer_max_frame_size();
        let mut writer =
            crate::body::outgoing::BodyWriter::http2(&conn, stream_id, max_frame_size, None);
        body.write_to(&mut writer)
            .await
            .change_context(ClientError::Io)?;
        writer
            .finish(trailers.as_ref())
            .await
            .change_context(ClientError::Io)?;
    }

    // Await the response head from the driver via the StreamChannel.
    // The driver may have stored the event before we reach this point,
    // so check first; headers_ready uses a pending counter so the
    // notification is not lost even without a registered waiter.
    let event = loop {
        if let Some(ev) = channel.take_event() {
            break ev;
        }
        channel.headers_ready.notified().await;
    };
    let (decoded, end_stream) = match event {
        StreamEvent::Headers {
            head: HeadDelivery::Response(decoded),
            end_stream,
        } => (decoded, end_stream),
        StreamEvent::Reset(code) => {
            tracing::trace!(stream_id, ?code, "H2 stream RST received");
            return Err(Report::new(ClientError::StreamReset(code)));
        }
        StreamEvent::Headers { .. } => {
            return Err(Report::new(ClientError::Http2Protocol)
                .attach("unexpected non-response headers on client stream"));
        }
    };

    let response = Response::from_raw(
        decoded.buffer.freeze(),
        decoded.status,
        Version::H2,
        decoded.headers,
        (),
    );

    let body = IncomingBody::http2(Rc::clone(&conn), stream_id, channel, end_stream);

    // Past this point the cleanup contract belongs to the `IncomingBody`'s
    // own `Drop`. Forgetting the guard does **not** leak — the guard only
    // borrows; the long-lived `Rc<Http2Connection>` lives in this frame.
    mem::forget(cleanup_guard);

    let (resp_parts, ()) = response.into_parts();
    Ok(Response::from_parts(resp_parts, body))
}

#[cfg(test)]
mod tests {
    use loona_hpack::Encoder;

    use super::*;
    use crate::body::outgoing::{BoxBody, Empty};
    use crate::client::http2;
    use crate::request::OutgoingRequest;
    use crate::request_builder::{RequestBuilder, extract_host, split_uri};
    use crate::tests::utils::TestSocket;

    fn make_h2_request(
        method: crate::method::Method,
        uri: &str,
    ) -> OutgoingRequest<BoxBody<TestSocket>> {
        let (_authority, path) = split_uri(uri);
        let buffer = rivio::alloc_io_buffer(512);
        let mut builder = RequestBuilder::new(buffer, method, path, crate::version::Version::H2);
        if let Some(host) = extract_host(uri) {
            builder.header("host", host.as_bytes());
        }
        builder.body(BoxBody::new(Empty))
    }

    const HEADERS: u8 = 0x1;
    const SETTINGS: u8 = 0x4;
    const ACK: u8 = 0x1;
    const END_STREAM: u8 = 0x1;
    const END_HEADERS: u8 = 0x4;

    #[allow(clippy::cast_possible_truncation)]
    fn build_frame(frame_type: u8, frame_flags: u8, stream_id: u32, payload: &[u8]) -> Vec<u8> {
        let len = payload.len();
        let mut frame = Vec::with_capacity(9 + len);
        frame.push((len >> 16) as u8);
        frame.push((len >> 8) as u8);
        frame.push(len as u8);
        frame.push(frame_type);
        frame.push(frame_flags);
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    fn encode_response_headers(status: u16) -> Vec<u8> {
        let mut encoder = Encoder::new();
        let mut buf = Vec::new();
        let status_str = status.to_string();
        let pairs: Vec<(&[u8], &[u8])> = vec![(b":status", status_str.as_bytes())];
        encoder
            .encode_into(pairs, &mut buf)
            .expect("hpack encode succeeds");
        buf
    }

    /// End-to-end smoke test of the driver-based client path: dial spawns
    /// the driver, `send_request` registers a slot channel, the driver
    /// dispatches the response HEADERS frame into that channel, and the
    /// caller observes the response status. This is the only direct
    /// test of the full driver round-trip and covers the production
    /// happy path that the deleted cooperative-reader tests used to
    /// exercise.
    #[rivio::test(test = test_log::test)]
    async fn test_driver_roundtrip_get_request_returns_status() {
        let socket = TestSocket::new();
        // Preface frames the driver consumes during connection setup.
        socket.enqueue_recv(&build_frame(SETTINGS, 0, 0, &[]));
        socket.enqueue_recv(&build_frame(SETTINGS, ACK, 0, &[]));
        // Response: status 204, empty body, end-of-stream on HEADERS.
        let hpack_block = encode_response_headers(204);
        socket.enqueue_recv(&build_frame(
            HEADERS,
            END_HEADERS | END_STREAM,
            1,
            &hpack_block,
        ));

        let conn = http2::dial(
            socket,
            Http2Config::default(),
            None::<Rc<crate::client::push::NoPush>>,
        )
        .await
        .unwrap();
        let request = make_h2_request(crate::method::Method::Get, "https://example.com/");
        let response = http2::send_request(conn.clone(), request).await.unwrap();

        assert_eq!(response.status(), 204);
        assert!(response.body().is_complete());

        // Drop ordering: response (with body) first, then conn, so the
        // driver's shutdown signaling sees user_handles transition to 0
        // cleanly.
        drop(response);
        drop(conn);
    }
}
