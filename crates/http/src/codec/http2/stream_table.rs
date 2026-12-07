//! Per-stream buffer table for HTTP/2 multiplexing.
//!
//! [`StreamTable`] manages the lifecycle of individual HTTP/2 streams within a
//! multiplexed connection. The cooperative reader dispatches incoming frames to
//! the appropriate stream's buffer via this table.

use std::collections::HashMap;
use std::rc::Rc;

use crate::codec::http2::flow::FlowController;

use super::Http2ErrorCode;

use super::stream_channel::StreamChannel;

/// RFC 9218 priority signals for a stream.
///
/// Urgency ranges from 0 (highest) to 7 (lowest); the default is 3.
/// The `incremental` flag indicates whether partial delivery is useful.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamPriority {
    pub urgency: u8,
    pub incremental: bool,
}

impl Default for StreamPriority {
    fn default() -> Self {
        Self {
            urgency: 3,
            incremental: false,
        }
    }
}

/// Per-stream buffered state within a multiplexed HTTP/2 connection.
///
/// Wraps `HashMap<u32, StreamSlot>`. Provides typed methods for stream
/// lifecycle management and data dispatch.
pub(crate) struct StreamTable(HashMap<u32, StreamSlot>);

/// State for a single HTTP/2 stream, filled by the cooperative reader.
pub(crate) struct StreamSlot {
    /// Whether `END_STREAM` has been received for this stream.
    pub(crate) end_stream: bool,
    /// Error received via `RST_STREAM` or `GOAWAY` targeting this stream.
    pub(crate) error: Option<Http2ErrorCode>,
    /// Per-stream receive-side flow controller for adaptive `WINDOW_UPDATE` sizing.
    pub(crate) recv_flow: FlowController,
    /// Grant-based channel for socket-lending delivery. `Some` for slots
    /// allocated via [`StreamTable::allocate_stream`]. The driver uses this
    /// for DATA frames; the body handler reads grants and performs direct
    /// socket recv for remaining payload bytes.
    pub(crate) channel: Option<Rc<StreamChannel>>,
    /// RFC 9218 priority signals for this stream.
    pub(crate) priority: StreamPriority,
}

impl StreamTable {
    /// Creates an empty stream table.
    pub fn new() -> Self {
        Self(HashMap::new())
    }

    /// Allocates a stream slot wired to a grant-based [`StreamChannel`]
    /// (for HEADERS + DATA delivery).
    ///
    /// Returns the [`StreamChannel`] `Rc` so the caller can pass it to the
    /// stream handler or body constructor.
    pub fn allocate_stream(
        &mut self,
        stream_id: u32,
        initial_window_size: u32,
    ) -> Rc<StreamChannel> {
        let channel = Rc::new(StreamChannel::new());
        let slot = self
            .0
            .entry(stream_id)
            .or_insert_with(|| StreamSlot::new(initial_window_size));
        slot.channel = Some(Rc::clone(&channel));
        channel
    }

    /// Removes a stream from the table.
    pub fn remove(&mut self, stream_id: u32) {
        self.0.remove(&stream_id);
    }

    /// Records an error for a stream (`RST_STREAM` or `GOAWAY`).
    pub fn push_error(&mut self, stream_id: u32, code: Http2ErrorCode) {
        if let Some(slot) = self.0.get_mut(&stream_id) {
            slot.error = Some(code);
        }
    }

    /// Marks a stream as having received `END_STREAM`.
    pub fn mark_end_stream(&mut self, stream_id: u32) {
        if let Some(slot) = self.0.get_mut(&stream_id) {
            slot.end_stream = true;
        }
    }

    /// Returns a reference to a stream slot, if it exists.
    pub fn get(&self, stream_id: u32) -> Option<&StreamSlot> {
        self.0.get(&stream_id)
    }

    /// Returns a mutable reference to a stream slot, if it exists.
    pub fn get_mut(&mut self, stream_id: u32) -> Option<&mut StreamSlot> {
        self.0.get_mut(&stream_id)
    }

    /// Updates the priority of an existing stream. No-op if the stream doesn't exist.
    pub(crate) fn update_priority(&mut self, stream_id: u32, priority: StreamPriority) {
        if let Some(slot) = self.0.get_mut(&stream_id) {
            slot.priority = priority;
        }
    }
}

impl StreamSlot {
    fn new(initial_window_size: u32) -> Self {
        Self {
            end_stream: false,
            error: None,
            recv_flow: FlowController::new(initial_window_size),
            channel: None,
            priority: StreamPriority::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_allocate_stream_and_get() {
        let mut table = StreamTable::new();
        let _channel = table.allocate_stream(1, 65_535);
        assert!(table.get(1).is_some());
        assert!(table.get(3).is_none());
    }

    #[test_log::test]
    fn test_remove() {
        let mut table = StreamTable::new();
        let _channel = table.allocate_stream(1, 65_535);
        table.remove(1);
        assert!(table.get(1).is_none());
    }

    #[test_log::test]
    fn test_mark_end_stream() {
        let mut table = StreamTable::new();
        let _channel = table.allocate_stream(1, 65_535);
        assert!(!table.get(1).unwrap().end_stream);
        table.mark_end_stream(1);
        assert!(table.get(1).unwrap().end_stream);
    }

    #[test_log::test]
    fn test_push_error() {
        let mut table = StreamTable::new();
        let _channel = table.allocate_stream(1, 65_535);
        table.push_error(1, Http2ErrorCode::Cancel);
        assert_eq!(table.get(1).unwrap().error, Some(Http2ErrorCode::Cancel));
    }

    #[test_log::test]
    fn test_push_error_unknown_stream() {
        let mut table = StreamTable::new();
        // push_error to non-existent stream is a silent no-op
        table.push_error(99, Http2ErrorCode::Cancel);
        assert!(table.get(99).is_none());
    }

    #[test_log::test]
    fn test_default_priority() {
        let mut table = StreamTable::new();
        let _channel = table.allocate_stream(1, 65_535);
        let priority = table.get(1).unwrap().priority;
        assert_eq!(priority, StreamPriority::default());
        assert_eq!(priority.urgency, 3);
        assert!(!priority.incremental);
    }

    #[test_log::test]
    fn test_update_priority() {
        let mut table = StreamTable::new();
        let _channel = table.allocate_stream(1, 65_535);
        let new_priority = StreamPriority {
            urgency: 1,
            incremental: true,
        };
        table.update_priority(1, new_priority);
        assert_eq!(table.get(1).unwrap().priority, new_priority);
    }

    #[test_log::test]
    fn test_update_priority_unknown_stream() {
        let mut table = StreamTable::new();
        // update_priority on a non-existent stream is a silent no-op
        table.update_priority(
            99,
            StreamPriority {
                urgency: 0,
                incremental: false,
            },
        );
        assert!(table.get(99).is_none());
    }

    #[test_log::test]
    fn test_allocate_stream_provides_channel() {
        let mut table = StreamTable::new();
        let channel = table.allocate_stream(1, 65_535);
        assert!(Rc::ptr_eq(
            &channel,
            table.get(1).unwrap().channel.as_ref().unwrap()
        ));
    }
}
