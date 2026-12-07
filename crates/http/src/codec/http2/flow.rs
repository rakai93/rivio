//! HTTP/2 flow control (RFC 9113 §6.9).
//!
//! Provides [`FlowController`] for tracking send/receive windows at both
//! connection and stream levels. Uses adaptive window sizing driven lazily
//! by the read path — no background tasks required.
//!
//! [`FlowState`] aggregates connection-level and per-stream flow control
//! into a single composite used by [`Http2Connection`](super::connection::Http2Connection).

use std::collections::HashMap;
use std::time::Instant;

use rivio::memory::io::IoBuffer;
use rivio::sync::Notify;
use rivio::uring::utils::MutCell;

use super::frame::{self, FrameHeader, FrameType};

/// Default initial window size per RFC 9113 §6.9.2.
const DEFAULT_WINDOW_SIZE: u32 = 65_535;

/// Minimum window increment before sending `WINDOW_UPDATE` (avoids tiny updates).
const MIN_UPDATE_SIZE: u32 = 1024;

/// Tracks flow control state for a connection or stream.
///
/// The adaptive strategy increases the target window when throughput is high
/// (window drains quickly) and shrinks it when the connection is idle.
/// All logic is driven by [`consume`](Self::consume) calls — no timers needed.
#[derive(Debug)]
pub struct FlowController {
    /// Current window size (can go negative if peer sends SETTINGS reducing it).
    window: i32,
    /// Bytes consumed since last `WINDOW_UPDATE` was sent.
    consumed: u32,
    /// Target window size (adaptive, starts at `initial_window_size`).
    target: u32,
    /// Timestamp of last consume call (for throughput estimation).
    last_consume: Option<Instant>,
    /// Bytes consumed in the current measurement interval.
    interval_bytes: u32,
}

impl FlowController {
    /// Creates a flow controller with the given initial window size.
    #[must_use]
    pub fn new(initial_window_size: u32) -> Self {
        Self {
            window: initial_window_size.cast_signed(),
            consumed: 0,
            target: initial_window_size,
            last_consume: None,
            interval_bytes: 0,
        }
    }

    /// Returns the current window size available for sending/receiving.
    pub fn window(&self) -> i32 {
        self.window
    }

    /// Records that `n` bytes were consumed from the window.
    ///
    /// Call this when DATA frame bytes are received (receiver side) or
    /// acknowledged (sender side tracking peer's window).
    pub fn consume(&mut self, n: u32) {
        self.window -= n.cast_signed();
        self.consumed += n;
        self.interval_bytes += n;

        let now = Instant::now();
        if let Some(last) = self.last_consume {
            let elapsed = now.duration_since(last);
            // If we consumed more than half the target in under 100ms,
            // the window is draining fast — increase the target.
            if elapsed.as_millis() < 100 && self.interval_bytes > self.target / 2 {
                self.target = (self.target * 2).min(16_777_215);
                self.interval_bytes = 0;
            } else if elapsed.as_secs() > 10 {
                // Idle for 10+ seconds — shrink target toward default.
                self.target = self.target.max(DEFAULT_WINDOW_SIZE);
                self.interval_bytes = 0;
            }
        }
        self.last_consume = Some(now);
    }

    /// Checks if a `WINDOW_UPDATE` should be sent.
    ///
    /// Returns `Some(increment)` when enough bytes have been consumed to
    /// warrant an update. The threshold is adaptive: half the target window
    /// or when consumed exceeds `MIN_UPDATE_SIZE`, whichever is larger.
    #[must_use]
    pub fn window_update_needed(&self) -> Option<u32> {
        let threshold = (self.target / 2).max(MIN_UPDATE_SIZE);
        if self.consumed >= threshold {
            Some(self.consumed)
        } else {
            None
        }
    }

    /// Acknowledges that a `WINDOW_UPDATE` was sent. Resets consumed counter
    /// and increases window by the increment.
    pub fn update_sent(&mut self, increment: u32) {
        self.window += increment.cast_signed();
        self.consumed = 0;
    }

    /// Applies a `WINDOW_UPDATE` received from the peer (sender-side tracking).
    pub fn apply_increment(&mut self, increment: u32) {
        self.window += increment.cast_signed();
    }

    /// Decrements the window by `n` bytes (send-side tracking).
    ///
    /// Called after successfully sending a DATA frame to reflect the
    /// consumed window capacity. Unlike [`consume`](Self::consume) this
    /// does not track consumed bytes for `WINDOW_UPDATE` generation
    /// (the send side never sends `WINDOW_UPDATE` for its own window —
    /// only the receiver does).
    pub fn decrement(&mut self, n: u32) {
        self.window -= n.cast_signed();
    }
}

/// Serializes a `WINDOW_UPDATE` frame for the given stream.
///
/// Use `stream_id = 0` for connection-level flow control.
#[must_use]
pub fn window_update_frame(stream_id: u32, increment: u32) -> IoBuffer {
    let header = FrameHeader {
        length: 4,
        frame_type: Some(FrameType::WindowUpdate),
        flags: 0,
        stream_id,
    };

    let payload = (increment & 0x7FFF_FFFF).to_be_bytes();
    frame::serialize_frame(&header, &payload)
}

/// Composite flow control state for an HTTP/2 connection.
///
/// Tracks the connection-level receive-side flow controller plus per-stream
/// send windows. The [`Notify`] is signaled when a `WINDOW_UPDATE` is
/// processed, allowing blocked writers to retry.
pub struct FlowState {
    /// Connection-level receive-side flow controller (consumed by DATA recv).
    pub(crate) conn_recv: MutCell<FlowController>,
    /// Per-stream send windows (decremented when sending DATA, incremented on
    /// `WINDOW_UPDATE` from peer). Keyed by stream ID.
    pub(crate) stream_send_windows: MutCell<HashMap<u32, i32>>,
    /// Connection-level send window (decremented when sending DATA).
    pub(crate) conn_send_window: MutCell<FlowController>,
    /// Signaled whenever a `WINDOW_UPDATE` is received, unblocking writers that
    /// are waiting for send window capacity.
    pub(crate) window_notify: Notify,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_new_default_window() {
        let fc = FlowController::new(DEFAULT_WINDOW_SIZE);
        assert_eq!(fc.window(), 65_535);
        assert_eq!(fc.window_update_needed(), None);
    }

    #[test_log::test]
    fn test_consume_reduces_window() {
        let mut fc = FlowController::new(1000);
        fc.consume(400);
        assert_eq!(fc.window(), 600);
    }

    #[test_log::test]
    fn test_consume_to_zero() {
        let mut fc = FlowController::new(100);
        fc.consume(100);
        assert_eq!(fc.window(), 0);
    }

    #[test_log::test]
    fn test_window_update_needed_threshold() {
        let mut fc = FlowController::new(10_000);
        // Threshold is target/2 = 5000
        fc.consume(4999);
        assert_eq!(fc.window_update_needed(), None);
        fc.consume(1);
        assert_eq!(fc.window_update_needed(), Some(5000));
    }

    #[test_log::test]
    fn test_window_update_needed_min_size() {
        let mut fc = FlowController::new(1000);
        // Threshold is max(target/2=500, MIN_UPDATE_SIZE=1024) = 1024
        // But target is 1000, so threshold = max(500, 1024) = 1024
        fc.consume(1000);
        // consumed=1000 < threshold=1024
        assert_eq!(fc.window_update_needed(), None);
        fc.consume(24);
        assert_eq!(fc.window_update_needed(), Some(1024));
    }

    #[test_log::test]
    fn test_update_sent_resets_consumed() {
        let mut fc = FlowController::new(10_000);
        fc.consume(6000);
        let increment = fc.window_update_needed().unwrap();
        fc.update_sent(increment);
        assert_eq!(fc.window(), 10_000); // 10000 - 6000 + 6000
        assert_eq!(fc.window_update_needed(), None);
    }

    #[test_log::test]
    fn test_apply_increment() {
        let mut fc = FlowController::new(100);
        fc.consume(100);
        assert_eq!(fc.window(), 0);
        fc.apply_increment(200);
        assert_eq!(fc.window(), 200);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_window_update_frame_connection_level() {
        let buf = window_update_frame(0, 32_768);
        let header = FrameHeader::parse(buf.as_ref()).unwrap();

        assert_eq!(header.frame_type, Some(FrameType::WindowUpdate));
        assert_eq!(header.length, 4);
        assert_eq!(header.stream_id, 0);

        let payload = &buf.as_ref()[frame::FRAME_HEADER_SIZE..];
        let increment = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
        assert_eq!(increment, 32_768);
    }

    #[rivio::test(test = test_log::test)]
    async fn test_window_update_frame_stream_level() {
        let buf = window_update_frame(5, 1024);
        let header = FrameHeader::parse(buf.as_ref()).unwrap();

        assert_eq!(header.stream_id, 5);
        assert_eq!(header.length, 4);
    }

    #[test_log::test]
    fn test_decrement_reduces_window() {
        let mut fc = FlowController::new(1000);
        fc.decrement(400);
        assert_eq!(fc.window(), 600);
        fc.decrement(600);
        assert_eq!(fc.window(), 0);
    }
}
