//! Per-stream coordination channel for DATA frame delivery.
//!
//! [`StreamChannel`] replaces the mpsc channel between the driver and stream
//! handlers. The driver stores a [`FrameGrant`] describing the DATA frame; the
//! handler reads the grant and — if the payload is not fully buffered — reads
//! the remaining bytes directly from the socket (single-shot) or multishot
//! stream.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;

use rivio::memory::io_view::IoBufferView;
use rivio::sync::Notify;

use super::Http2ErrorCode;
use super::driver::HeadDelivery;
use crate::headers::OwnedHeaders;

/// How the handler should read remaining payload bytes from the socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectionMode {
    /// Read directly from the socket via single-shot `recv`.
    SingleShot,
    /// Read from the multishot receive stream (kernel 6.1+).
    #[cfg(kernel_6_1)]
    Multishot,
}

/// Non-DATA event delivered to a stream handler by the driver.
pub(crate) enum StreamEvent {
    /// Initial or trailing HEADERS frame delivered to the stream.
    Headers {
        head: HeadDelivery,
        end_stream: bool,
    },
    /// Peer sent `RST_STREAM` for this stream.
    Reset(Http2ErrorCode),
}

/// Describes a DATA frame payload that the handler should read.
pub(crate) struct FrameGrant {
    /// Bytes already in the driver's accumulator (extracted before handing off).
    /// `None` if no bytes were buffered (the entire payload must be received).
    pub(crate) buffered: Option<IoBufferView>,
    /// Total payload length of the DATA frame (from the frame header).
    pub(crate) payload_len: usize,
    /// Whether `END_STREAM` is set on this frame.
    pub(crate) end_stream: bool,
    /// How the handler should read remaining payload bytes.
    pub(crate) mode: ConnectionMode,
    /// Trailing HEADERS delivered as the final grant on the stream.
    /// When present, `payload_len` is 0 and `end_stream` is true.
    pub(crate) trailers: Option<OwnedHeaders>,
}

impl FrameGrant {
    /// Number of bytes the handler must read from the socket/stream.
    #[must_use]
    pub(crate) fn remaining(&self) -> usize {
        self.payload_len - self.buffered_len()
    }

    /// Number of bytes already available in `buffered`.
    #[must_use]
    pub(crate) fn buffered_len(&self) -> usize {
        self.buffered.as_ref().map_or(0, IoBufferView::len)
    }
}

/// Per-stream coordination state shared between the driver and handler.
///
/// The driver writes grants and events; the handler reads them. Coordination
/// uses [`Notify`] primitives (no mpsc channel overhead).
pub(crate) struct StreamChannel {
    /// Pending DATA frame grants. Written by driver, taken by handler.
    grants: RefCell<VecDeque<FrameGrant>>,
    /// Pending non-DATA event. Written by driver, taken by handler.
    event: Cell<Option<StreamEvent>>,
    /// Wakes the handler when a grant or RST event is stored.
    pub(crate) data_ready: Notify,
    /// Wakes the handler waiting for initial HEADERS delivery.
    ///
    /// Separate from `data_ready` to avoid spurious wakeups in the body's
    /// `recv()` loop when the HEADERS notification is consumed before the
    /// body starts listening.
    pub(crate) headers_ready: Notify,
    /// Wakes the driver when the handler finishes reading from the socket.
    pub(crate) read_complete: Notify,
    /// Leftover bytes from multishot over-read. The handler stores excess
    /// bytes here; the driver prepends them to the accumulator.
    leftover: Cell<Option<IoBufferView>>,
}

impl StreamChannel {
    pub(crate) fn new() -> Self {
        Self {
            grants: RefCell::new(VecDeque::new()),
            event: Cell::new(None),
            data_ready: Notify::new(),
            headers_ready: Notify::new(),
            read_complete: Notify::new(),
            leftover: Cell::new(None),
        }
    }

    /// Stores a frame grant for the handler to consume.
    pub(crate) fn store_grant(&self, grant: FrameGrant) {
        self.grants.borrow_mut().push_back(grant);
    }

    /// Takes the next pending grant. Returns `None` if no grant is stored.
    pub(crate) fn take_grant(&self) -> Option<FrameGrant> {
        self.grants.borrow_mut().pop_front()
    }

    /// Stores a non-DATA event for the handler.
    pub(crate) fn store_event(&self, event: StreamEvent) {
        self.event.set(Some(event));
    }

    /// Takes the pending event. Returns `None` if no event is stored.
    pub(crate) fn take_event(&self) -> Option<StreamEvent> {
        self.event.take()
    }

    /// Stores leftover bytes from a multishot over-read.
    #[cfg(kernel_6_1)]
    pub(crate) fn store_leftover(&self, view: IoBufferView) {
        self.leftover.set(Some(view));
    }

    /// Takes leftover bytes (driver prepends to accumulator).
    pub(crate) fn take_leftover(&self) -> Option<IoBufferView> {
        self.leftover.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_store_and_take_grant() {
        let ch = StreamChannel::new();
        assert!(ch.take_grant().is_none());

        ch.store_grant(FrameGrant {
            buffered: Some(IoBufferView::copy_from_slice(b"hello")),
            payload_len: 100,
            end_stream: false,
            mode: ConnectionMode::SingleShot,
            trailers: None,
        });

        let grant = ch.take_grant().unwrap();
        assert_eq!(grant.payload_len, 100);
        assert_eq!(grant.buffered_len(), 5);
        assert_eq!(grant.remaining(), 95);
        assert!(!grant.end_stream);

        // Second take returns None
        assert!(ch.take_grant().is_none());
    }

    #[test_log::test]
    fn test_grant_fully_buffered() {
        let grant = FrameGrant {
            buffered: Some(IoBufferView::copy_from_slice(b"full")),
            payload_len: 4,
            end_stream: true,
            mode: ConnectionMode::SingleShot,
            trailers: None,
        };
        assert_eq!(grant.remaining(), 0);
        assert_eq!(grant.buffered_len(), 4);
    }

    #[test_log::test]
    fn test_grant_no_buffered() {
        let grant = FrameGrant {
            buffered: None,
            payload_len: 16384,
            end_stream: false,
            mode: ConnectionMode::SingleShot,
            trailers: None,
        };
        assert_eq!(grant.remaining(), 16384);
        assert_eq!(grant.buffered_len(), 0);
    }

    #[test_log::test]
    fn test_store_and_take_event() {
        let ch = StreamChannel::new();
        assert!(ch.take_event().is_none());

        ch.store_event(StreamEvent::Reset(Http2ErrorCode::Cancel));
        let event = ch.take_event().unwrap();
        assert!(matches!(event, StreamEvent::Reset(Http2ErrorCode::Cancel)));
        assert!(ch.take_event().is_none());
    }

    #[cfg(kernel_6_1)]
    #[test_log::test]
    fn test_leftover_roundtrip() {
        let ch = StreamChannel::new();
        assert!(ch.take_leftover().is_none());

        ch.store_leftover(IoBufferView::copy_from_slice(b"excess"));
        let leftover = ch.take_leftover().unwrap();
        assert_eq!(leftover.as_ref(), b"excess");
        assert!(ch.take_leftover().is_none());
    }
}
