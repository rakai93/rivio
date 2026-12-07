//! Buffer accumulation for incremental, zero-copy parsing.
//!
//! [`BufAccumulator`] manages a chain of received buffers and exposes operations
//! for peeking, consuming, and searching across buffer boundaries without copying.
//!
//! # Design Principles
//!
//! - **No implicit copies.** All methods return borrows (`&[u8]`) or zero-copy
//!   [`IoBufferView`] handles. If contiguous data is needed for a parser that
//!   requires `&[u8]`, callers copy explicitly.
//! - **`consume(n)` stops at the first buffer boundary.** This is intentional:
//!   provided buffer group chunks should be returned to the kernel promptly.
//!   Use [`consume_exact`](BufAccumulator::consume_exact) when you need exactly N
//!   bytes spanning multiple buffers.
//! - **`*_into` variants reuse allocations.** Hot decode loops can pre-allocate a
//!   Vec and pass it to [`peek_exact_into`](BufAccumulator::peek_exact_into) /
//!   [`consume_exact_into`](BufAccumulator::consume_exact_into) to avoid repeated allocation.

use std::collections::VecDeque;
use std::fmt;

use bytes::BufMut;
use rivio::alloc_io_buffer;
use rivio::memory::io::IoBuffer;
use rivio::memory::io_view::IoBufferView;

/// A chain of buffer views supporting incremental, zero-copy parsing.
///
/// Buffers are pushed at the tail (via [`push`](Self::push)) and consumed from the head.
/// Internally, each buffer is frozen into an [`IoBufferView`] on push, enabling zero-copy
/// slicing without ownership concerns.
///
/// # Example
///
/// ```rust
/// use rivio::memory::io::IoBuffer;
/// use rivio_codec::BufAccumulator;
///
/// let mut acc = BufAccumulator::new();
///
/// // Simulate receiving two buffers from the network.
/// acc.push(IoBuffer::copy_from_slice(b"GET /index"));
/// acc.push(IoBuffer::copy_from_slice(b".html HTTP/1.1\r\n\r\n"));
///
/// // Search for the header terminator across buffer boundaries.
/// let header_end = acc.find(b"\r\n\r\n").unwrap();
/// assert_eq!(header_end, 24);
///
/// // Consume the header bytes.
/// let header_views = acc.consume_exact(header_end + 4);
/// assert_eq!(acc.remaining(), 0);
/// ```
#[must_use]
pub struct BufAccumulator {
    buffers: VecDeque<IoBufferView>,
    available: usize,
}

impl BufAccumulator {
    /// Creates an empty accumulator.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio_codec::BufAccumulator;
    ///
    /// let acc = BufAccumulator::new();
    /// assert!(acc.is_empty());
    /// assert_eq!(acc.remaining(), 0);
    /// ```
    pub fn new() -> Self {
        Self {
            buffers: VecDeque::new(),
            available: 0,
        }
    }

    /// Appends a buffer to the chain. Empty buffers are silently ignored.
    ///
    /// The buffer is frozen into an [`IoBufferView`] for zero-copy slicing.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"hello"));
    /// assert_eq!(acc.remaining(), 5);
    ///
    /// // Empty buffers are ignored.
    /// acc.push(IoBuffer::copy_from_slice(b""));
    /// assert_eq!(acc.remaining(), 5);
    /// ```
    #[inline]
    pub fn push(&mut self, buf: IoBuffer) {
        let view = buf.freeze();
        if !view.is_empty() {
            self.available += view.len();
            self.buffers.push_back(view);
        }
    }

    /// Pushes a buffer to the front of the chain.
    ///
    /// Useful for re-injecting leftover data that was read past a frame boundary
    /// (e.g., body bytes that arrived alongside headers). Empty buffers are ignored.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"world"));
    /// acc.prepend(IoBuffer::copy_from_slice(b"hello "));
    /// assert_eq!(acc.peek(6).unwrap(), b"hello ");
    /// ```
    pub fn prepend(&mut self, buf: IoBuffer) {
        let view = buf.freeze();
        if !view.is_empty() {
            self.available += view.len();
            self.buffers.push_front(view);
        }
    }

    /// Inserts a view at the front of the buffer queue.
    ///
    /// Used to "put back" partially consumed data so it will be read next.
    pub fn prepend_view(&mut self, view: IoBufferView) {
        if !view.is_empty() {
            self.available += view.len();
            self.buffers.push_front(view);
        }
    }

    /// Total readable bytes across all buffers.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"hello"));
    /// acc.push(IoBuffer::copy_from_slice(b" world"));
    /// assert_eq!(acc.remaining(), 11);
    /// ```
    #[inline]
    pub fn remaining(&self) -> usize {
        self.available
    }

    /// Returns `true` if no readable bytes are available.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.available == 0
    }

    /// Borrows up to `n` bytes from the front buffer only.
    ///
    /// Returns `None` if the accumulator is empty. The returned slice may be
    /// shorter than `n` if the front buffer has fewer bytes. Does **not** cross
    /// buffer boundaries. No copy, no consumption.
    ///
    /// This is the fastest peek operation — use it when you know the data you
    /// need fits within a single buffer (common for protocol headers that are
    /// smaller than the recv buffer size).
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"HTTP/1.1 200 OK\r\n"));
    ///
    /// // Peek at the first 8 bytes (version).
    /// assert_eq!(acc.peek(8).unwrap(), b"HTTP/1.1");
    ///
    /// // Peeking does not consume — remaining is unchanged.
    /// assert_eq!(acc.remaining(), 17);
    /// ```
    pub fn peek(&self, n: usize) -> Option<&[u8]> {
        let front = self.buffers.front()?;
        let data: &[u8] = front;
        let len = data.len().min(n);
        Some(&data[..len])
    }

    /// Returns slices covering exactly `n` bytes across the buffer chain.
    ///
    /// Each element in the returned Vec is a borrow of one internal buffer.
    /// No copy, no consumption. Useful for inspecting data that may span
    /// multiple buffers without committing to consuming it.
    ///
    /// # Panics
    ///
    /// Panics if `remaining() < n`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"hel"));
    /// acc.push(IoBuffer::copy_from_slice(b"lo"));
    ///
    /// let slices = acc.peek_exact(5);
    /// assert_eq!(slices, vec![b"hel".as_slice(), b"lo".as_slice()]);
    /// ```
    pub fn peek_exact(&self, n: usize) -> Vec<&[u8]> {
        let mut result = Vec::new();
        self.peek_exact_into(n, &mut result);
        result
    }

    /// Same as [`peek_exact`](Self::peek_exact) but appends into a caller-supplied Vec.
    ///
    /// This avoids allocating a new Vec on every call — useful in hot decode loops
    /// where the Vec can be cleared and reused between iterations.
    ///
    /// # Panics
    ///
    /// Panics if `remaining() < n`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"abc"));
    /// acc.push(IoBuffer::copy_from_slice(b"def"));
    ///
    /// let mut slices = Vec::new();
    /// acc.peek_exact_into(4, &mut slices);
    /// assert_eq!(slices[0], b"abc");
    /// assert_eq!(slices[1], b"d");
    ///
    /// // Reuse the Vec for the next peek.
    /// slices.clear();
    /// acc.peek_exact_into(6, &mut slices);
    /// assert_eq!(slices.len(), 2);
    /// ```
    pub fn peek_exact_into<'a>(&'a self, n: usize, dst: &mut Vec<&'a [u8]>) {
        assert!(
            self.available >= n,
            "peek_exact: requested {n} bytes but only {} available",
            self.available
        );
        let mut remaining = n;
        for view in &self.buffers {
            if remaining == 0 {
                break;
            }
            let data: &[u8] = view;
            let take = data.len().min(remaining);
            dst.push(&data[..take]);
            remaining -= take;
        }
    }

    /// Scans for a byte pattern across the buffer chain.
    ///
    /// Returns the byte offset from the logical start if found, or `None`.
    /// Uses `memchr` for efficient single-byte and multi-byte searches,
    /// including patterns that span buffer boundaries.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"GET / HTTP/1.1\r\n"));
    /// acc.push(IoBuffer::copy_from_slice(b"\r\nbody"));
    ///
    /// // Find the double CRLF header terminator (spans buffers).
    /// assert_eq!(acc.find(b"\r\n\r\n"), Some(14));
    ///
    /// // Single-byte search.
    /// assert_eq!(acc.find(b"/"), Some(4));
    ///
    /// // Not found.
    /// assert_eq!(acc.find(b"MISSING"), None);
    /// ```
    #[inline]
    pub fn find(&self, needle: &[u8]) -> Option<usize> {
        if needle.is_empty() {
            return Some(0);
        }
        if needle.len() == 1 {
            return self.find_single_byte(needle[0]);
        }
        self.find_multi_byte(needle)
    }

    /// Consumes up to `n` bytes from the front buffer only.
    ///
    /// Returns an [`IoBufferView`] of the consumed portion. If the front buffer
    /// has fewer than `n` bytes, all of them are consumed (the view is shorter
    /// than `n`). Never crosses buffer boundaries.
    ///
    /// This is a zero-copy operation: the returned view shares the same
    /// underlying memory as the original buffer.
    ///
    /// # Panics
    ///
    /// Panics if the accumulator is empty.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"hello world"));
    ///
    /// let view = acc.consume(5);
    /// assert_eq!(&*view, b"hello");
    /// assert_eq!(acc.remaining(), 6);
    ///
    /// // Requesting more than available in front buffer stops at boundary.
    /// acc.push(IoBuffer::copy_from_slice(b"!"));
    /// let view = acc.consume(100); // front buffer has 6 bytes
    /// assert_eq!(&*view, b" world");
    /// assert_eq!(acc.remaining(), 1); // "!" remains
    /// ```
    pub fn consume(&mut self, n: usize) -> IoBufferView {
        let front = self.buffers.front().expect("consume on empty accumulator");
        let chunk_len = front.len();
        let take = chunk_len.min(n);

        if take == chunk_len {
            let view = self.buffers.pop_front().unwrap();
            self.available -= take;
            view
        } else {
            let front = self.buffers.front().unwrap();
            let consumed = front.slice(..take);
            let remainder = front.slice(take..);
            *self.buffers.front_mut().unwrap() = remainder;
            self.available -= take;
            consumed
        }
    }

    /// Consumes exactly `n` bytes, spanning as many buffers as needed.
    ///
    /// Returns one [`IoBufferView`] per buffer touched. The last view may be a
    /// slice of its original buffer (if `n` doesn't align with a buffer boundary).
    ///
    /// All returned views are zero-copy handles into the original buffer memory.
    ///
    /// # Panics
    ///
    /// Panics if `remaining() < n`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"hel"));
    /// acc.push(IoBuffer::copy_from_slice(b"lo world"));
    ///
    /// let views = acc.consume_exact(7);
    /// assert_eq!(views.len(), 2);
    /// assert_eq!(&*views[0], b"hel");   // entire first buffer
    /// assert_eq!(&*views[1], b"lo w");  // first 4 bytes of second buffer
    /// assert_eq!(acc.remaining(), 4);   // "orld" remains
    /// ```
    pub fn consume_exact(&mut self, n: usize) -> Vec<IoBufferView> {
        let mut result = Vec::new();
        self.consume_exact_into(n, &mut result);
        result
    }

    /// Same as [`consume_exact`](Self::consume_exact) but appends into a caller-supplied Vec.
    ///
    /// Avoids repeated allocation in hot decode loops. Clear the Vec between calls
    /// to reuse its capacity.
    ///
    /// # Panics
    ///
    /// Panics if `remaining() < n`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio::memory::io_view::IoBufferView;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"frame1frame2"));
    ///
    /// let mut views: Vec<IoBufferView> = Vec::new();
    ///
    /// // Consume first frame.
    /// acc.consume_exact_into(6, &mut views);
    /// assert_eq!(&*views[0], b"frame1");
    ///
    /// // Reuse the Vec for the second frame.
    /// views.clear();
    /// acc.consume_exact_into(6, &mut views);
    /// assert_eq!(&*views[0], b"frame2");
    /// ```
    pub fn consume_exact_into(&mut self, n: usize, dst: &mut Vec<IoBufferView>) {
        assert!(
            self.available >= n,
            "consume_exact: requested {n} bytes but only {} available",
            self.available
        );
        let mut remaining = n;
        while remaining > 0 {
            let view = self.consume(remaining);
            remaining -= view.len();
            dst.push(view);
        }
    }

    /// Consumes up to `n` bytes and returns them as a single contiguous [`IoBufferView`].
    ///
    /// If the front buffer contains at least `n` bytes, a zero-copy slice is returned
    /// (no allocation, no copy). Otherwise, a fresh buffer is allocated and the next
    /// `n` bytes are copied into it from across multiple internal buffers.
    ///
    /// If fewer than `n` bytes are available (EOF), all remaining bytes are assembled.
    /// Returns an empty view if the accumulator is empty.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"hel"));
    /// acc.push(IoBuffer::copy_from_slice(b"lo world"));
    ///
    /// // Assembles across buffer boundaries into one contiguous view.
    /// let view = acc.assemble(5);
    /// assert_eq!(&*view, b"hello");
    /// assert_eq!(acc.remaining(), 6);
    /// ```
    pub fn assemble(&mut self, n: usize) -> IoBufferView {
        let take = n.min(self.available);
        if take == 0 {
            return IoBufferView::copy_from_slice(b"");
        }

        // Fast path: front buffer has enough — zero-copy slice.
        let front_len = self.buffers.front().unwrap().len();
        if front_len >= take {
            return self.consume(take);
        }

        // Slow path: spans multiple buffers — allocate and copy.
        let mut buf = alloc_io_buffer(take + 4);
        {
            let mut writer = buf.buf_writer();
            let mut remaining = take;
            while remaining > 0 {
                let front = self.buffers.front().unwrap();
                let chunk: &[u8] = front;
                let copy_len = chunk.len().min(remaining);
                writer.put_slice(&chunk[..copy_len]);
                remaining -= copy_len;
                if copy_len == chunk.len() {
                    self.buffers.pop_front();
                } else {
                    let tail = self.buffers.front().unwrap().slice(copy_len..);
                    *self.buffers.front_mut().unwrap() = tail;
                }
            }
        }
        self.available -= take;
        buf.freeze()
    }

    /// Skips `n` bytes, dropping them.
    ///
    /// Fully consumed buffers are dropped (returned to their memory pool or
    /// provided buffer group). Partially consumed buffers are sliced in place.
    ///
    /// # Panics
    ///
    /// Panics if `n > remaining()`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"header\r\n\r\nbody"));
    ///
    /// // Skip past the header (including terminator).
    /// acc.advance(10);
    /// assert_eq!(acc.peek(4).unwrap(), b"body");
    /// ```
    pub fn advance(&mut self, n: usize) {
        assert!(
            n <= self.available,
            "advance: requested {n} bytes but only {} available",
            self.available
        );
        let mut remaining = n;
        while remaining > 0 {
            let front = self.buffers.front().expect("advance underflow");
            let chunk_len = front.len();
            if remaining >= chunk_len {
                self.buffers.pop_front();
                self.available -= chunk_len;
                remaining -= chunk_len;
            } else {
                let front = self.buffers.front().unwrap();
                let tail = front.slice(remaining..);
                *self.buffers.front_mut().unwrap() = tail;
                self.available -= remaining;
                remaining = 0;
            }
        }
    }

    /// Pops the entire front buffer as an [`IoBufferView`].
    ///
    /// Returns `None` if the accumulator is empty. Useful for body streaming
    /// where each received buffer is forwarded directly to the consumer without
    /// slicing.
    ///
    /// # Example
    ///
    /// ```rust
    /// use rivio::memory::io::IoBuffer;
    /// use rivio_codec::BufAccumulator;
    ///
    /// let mut acc = BufAccumulator::new();
    /// acc.push(IoBuffer::copy_from_slice(b"chunk1"));
    /// acc.push(IoBuffer::copy_from_slice(b"chunk2"));
    ///
    /// let first = acc.drain_front().unwrap();
    /// assert_eq!(&*first, b"chunk1");
    /// assert_eq!(acc.remaining(), 6);
    ///
    /// let second = acc.drain_front().unwrap();
    /// assert_eq!(&*second, b"chunk2");
    /// assert!(acc.drain_front().is_none());
    /// ```
    pub fn drain_front(&mut self) -> Option<IoBufferView> {
        let view = self.buffers.pop_front()?;
        self.available -= view.len();
        Some(view)
    }

    fn find_single_byte(&self, byte: u8) -> Option<usize> {
        let mut offset = 0;
        for view in &self.buffers {
            let chunk: &[u8] = view;
            if let Some(pos) = memchr::memchr(byte, chunk) {
                return Some(offset + pos);
            }
            offset += chunk.len();
        }
        None
    }

    fn find_multi_byte(&self, needle: &[u8]) -> Option<usize> {
        // Fast path: single buffer — no boundary logic or window allocation needed.
        if self.buffers.len() == 1 {
            let chunk: &[u8] = self.buffers.front().unwrap();
            return memchr::memmem::find(chunk, needle);
        }

        let needle_len = needle.len();
        let mut offset = 0;
        let mut window: Vec<u8> = Vec::with_capacity(2 * needle_len);

        for view in &self.buffers {
            let chunk: &[u8] = view;

            if !window.is_empty() {
                let extend_by = chunk.len().min(needle_len - 1);
                window.extend_from_slice(&chunk[..extend_by]);

                if let Some(pos) = memchr::memmem::find(&window, needle) {
                    let window_start = offset - (window.len() - extend_by);
                    return Some(window_start + pos);
                }
            }

            if let Some(pos) = memchr::memmem::find(chunk, needle) {
                return Some(offset + pos);
            }

            offset += chunk.len();

            let tail_start = chunk.len().saturating_sub(needle_len - 1);
            window.clear();
            window.extend_from_slice(&chunk[tail_start..]);
        }
        None
    }
}

impl Default for BufAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for BufAccumulator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufAccumulator")
            .field("buffers", &self.buffers.len())
            .field("available", &self.available)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_push_and_remaining() {
        let mut acc = BufAccumulator::new();
        assert_eq!(acc.remaining(), 0);
        assert!(acc.is_empty());

        acc.push(IoBuffer::copy_from_slice(b"hello"));
        assert_eq!(acc.remaining(), 5);
        assert!(!acc.is_empty());

        acc.push(IoBuffer::copy_from_slice(b" world"));
        assert_eq!(acc.remaining(), 11);
    }

    #[test_log::test]
    fn test_push_empty_ignored() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b""));
        assert_eq!(acc.remaining(), 0);
    }

    #[test_log::test]
    fn test_peek_single_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        let peeked = acc.peek(5).unwrap();
        assert_eq!(peeked, b"hello");
        assert_eq!(acc.remaining(), 11);
    }

    #[test_log::test]
    fn test_peek_shorter_than_requested() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hi"));
        let peeked = acc.peek(100).unwrap();
        assert_eq!(peeked, b"hi");
    }

    #[test_log::test]
    fn test_peek_empty_returns_none() {
        let acc = BufAccumulator::new();
        assert!(acc.peek(1).is_none());
    }

    #[test_log::test]
    fn test_peek_exact_single_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        let slices = acc.peek_exact(5);
        assert_eq!(slices.len(), 1);
        assert_eq!(slices[0], b"hello");
    }

    #[test_log::test]
    fn test_peek_exact_spanning_buffers() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hel"));
        acc.push(IoBuffer::copy_from_slice(b"lo w"));
        acc.push(IoBuffer::copy_from_slice(b"orld"));
        let slices = acc.peek_exact(8);
        assert_eq!(slices.len(), 3);
        assert_eq!(slices[0], b"hel");
        assert_eq!(slices[1], b"lo w");
        assert_eq!(slices[2], b"o");
    }

    #[test_log::test]
    fn test_peek_exact_into_reuses_vec() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"abc"));
        acc.push(IoBuffer::copy_from_slice(b"def"));

        let mut v = Vec::with_capacity(4);
        acc.peek_exact_into(4, &mut v);
        assert_eq!(v.len(), 2);
        assert_eq!(v[0], b"abc");
        assert_eq!(v[1], b"d");

        v.clear();
        acc.peek_exact_into(6, &mut v);
        assert_eq!(v.len(), 2);
        assert_eq!(v[0], b"abc");
        assert_eq!(v[1], b"def");
    }

    #[test_log::test]
    fn test_find_single_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello\r\n\r\nworld"));
        assert_eq!(acc.find(b"\r\n\r\n"), Some(5));
    }

    #[test_log::test]
    fn test_find_spanning_buffers() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello\r\n"));
        acc.push(IoBuffer::copy_from_slice(b"\r\nworld"));
        assert_eq!(acc.find(b"\r\n\r\n"), Some(5));
    }

    #[test_log::test]
    fn test_find_not_present() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        assert_eq!(acc.find(b"\r\n\r\n"), None);
    }

    #[test_log::test]
    fn test_advance_single_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        acc.advance(6);
        assert_eq!(acc.remaining(), 5);
        assert_eq!(acc.peek(5).unwrap(), b"world");
    }

    #[test_log::test]
    fn test_advance_across_buffers() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello"));
        acc.push(IoBuffer::copy_from_slice(b" world"));
        acc.advance(7);
        assert_eq!(acc.remaining(), 4);
        assert_eq!(acc.peek(4).unwrap(), b"orld");
    }

    #[test_log::test]
    fn test_consume_within_front_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        let view = acc.consume(5);
        assert_eq!(&*view, b"hello");
        assert_eq!(acc.remaining(), 6);
        assert_eq!(acc.peek(6).unwrap(), b" world");
    }

    #[test_log::test]
    fn test_consume_stops_at_boundary() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello"));
        acc.push(IoBuffer::copy_from_slice(b" world"));
        let view = acc.consume(100);
        assert_eq!(&*view, b"hello");
        assert_eq!(acc.remaining(), 6);
    }

    #[test_log::test]
    fn test_consume_exact_single_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        let views = acc.consume_exact(5);
        assert_eq!(views.len(), 1);
        assert_eq!(&*views[0], b"hello");
        assert_eq!(acc.remaining(), 6);
    }

    #[test_log::test]
    fn test_consume_exact_spanning() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hel"));
        acc.push(IoBuffer::copy_from_slice(b"lo world"));
        let views = acc.consume_exact(7);
        assert_eq!(views.len(), 2);
        assert_eq!(&*views[0], b"hel");
        assert_eq!(&*views[1], b"lo w");
        assert_eq!(acc.remaining(), 4);
    }

    #[test_log::test]
    fn test_consume_exact_into_reuses_vec() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"abc"));
        acc.push(IoBuffer::copy_from_slice(b"defgh"));

        let mut v = Vec::new();
        acc.consume_exact_into(5, &mut v);
        assert_eq!(v.len(), 2);
        assert_eq!(&*v[0], b"abc");
        assert_eq!(&*v[1], b"de");
        assert_eq!(acc.remaining(), 3);
    }

    #[test_log::test]
    fn test_drain_front_returns_view() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello"));
        acc.push(IoBuffer::copy_from_slice(b"world"));
        let view = acc.drain_front().unwrap();
        assert_eq!(&*view, b"hello");
        assert_eq!(acc.remaining(), 5);
    }

    #[test_log::test]
    fn test_prepend_adds_to_front() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"world"));
        acc.prepend(IoBuffer::copy_from_slice(b"hello "));
        assert_eq!(acc.remaining(), 11);
        assert_eq!(acc.peek(6).unwrap(), b"hello ");
    }

    #[test_log::test]
    fn test_assemble_within_front_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello world"));
        let view = acc.assemble(5);
        assert_eq!(&*view, b"hello");
        assert_eq!(acc.remaining(), 6);
    }

    #[test_log::test]
    fn test_assemble_exact_front_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hello"));
        acc.push(IoBuffer::copy_from_slice(b" world"));
        let view = acc.assemble(5);
        assert_eq!(&*view, b"hello");
        assert_eq!(acc.remaining(), 6);
    }

    #[test_log::test]
    fn test_assemble_spanning_buffers() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hel"));
        acc.push(IoBuffer::copy_from_slice(b"lo world"));
        let view = acc.assemble(5);
        assert_eq!(&*view, b"hello");
        assert_eq!(acc.remaining(), 6);
        assert_eq!(acc.peek(6).unwrap(), b" world");
    }

    #[test_log::test]
    fn test_assemble_eof_less_than_n() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"hi"));
        acc.push(IoBuffer::copy_from_slice(b"!"));
        let view = acc.assemble(100);
        assert_eq!(&*view, b"hi!");
        assert_eq!(acc.remaining(), 0);
    }

    #[test_log::test]
    fn test_assemble_empty_accumulator() {
        let mut acc = BufAccumulator::new();
        let view = acc.assemble(10);
        assert!(view.is_empty());
        assert_eq!(acc.remaining(), 0);
    }

    #[test_log::test]
    fn test_assemble_partial_second_buffer() {
        let mut acc = BufAccumulator::new();
        acc.push(IoBuffer::copy_from_slice(b"abc"));
        acc.push(IoBuffer::copy_from_slice(b"defgh"));
        let view = acc.assemble(5);
        assert_eq!(&*view, b"abcde");
        assert_eq!(acc.remaining(), 3);
        assert_eq!(acc.peek(3).unwrap(), b"fgh");
    }
}
