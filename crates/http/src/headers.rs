//! Zero-copy header types.
//!
//! [`Headers`] provides a read-only borrowing view of HTTP headers stored as
//! byte ranges within a contiguous buffer. Used by both
//! [`Request`](crate::request::Request) and [`Response`](crate::response::Response)
//! to avoid per-header allocations.
//!
//! [`OwnedHeaders`] is the owned counterpart: it holds an [`IoBuffer`] with
//! packed header data and tracks name/value byte ranges. Use it for trailers,
//! default headers, or any case where headers must be stored independently
//! of a request/response.

use std::fmt;
use std::ops::Range;
use std::ptr;

use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;

/// Borrowing view of HTTP headers stored as byte ranges.
///
/// Provides [`get`](Self::get) and [`get_all`](Self::get_all) with
/// case-insensitive name matching.
#[derive(Debug)]
pub struct Headers<'a> {
    buffer: &'a [u8],
    entries: &'a [(Range<usize>, Range<usize>)],
}

impl<'a> Headers<'a> {
    /// Creates a new borrowing view over the given buffer and header ranges.
    #[inline]
    pub(crate) fn new(buffer: &'a [u8], entries: &'a [(Range<usize>, Range<usize>)]) -> Self {
        Self { buffer, entries }
    }

    /// Returns the first value for a header matching `name` (case-insensitive).
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&'a [u8]> {
        self.entries
            .iter()
            .find(|(n, _)| self.buffer[n.clone()].eq_ignore_ascii_case(name.as_bytes()))
            .map(|(_, v)| &self.buffer[v.clone()])
    }

    /// Returns an iterator over all values for headers matching `name` (case-insensitive).
    pub fn get_all<'b>(&'b self, name: &'b str) -> impl Iterator<Item = &'a [u8]> + 'b {
        self.entries
            .iter()
            .filter(move |(n, _)| self.buffer[n.clone()].eq_ignore_ascii_case(name.as_bytes()))
            .map(|(_, v)| &self.buffer[v.clone()])
    }

    /// Returns an iterator over all (name, value) pairs as byte slices.
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &'a [u8])> + '_ {
        self.entries.iter().map(|(n, v)| {
            // SAFETY: header names are validated ASCII by httparse.
            let name = unsafe { std::str::from_utf8_unchecked(&self.buffer[n.clone()]) };
            let value = &self.buffer[v.clone()];
            (name, value)
        })
    }

    /// Returns true if a header is present.
    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        self.entries
            .iter()
            .any(|(n, _)| self.buffer[n.clone()].eq_ignore_ascii_case(name.as_bytes()))
    }

    /// Returns the number of headers.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if there are no headers.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Owned collection of HTTP headers stored as packed bytes with byte ranges.
///
/// This is the owned counterpart to [`Headers`]. It stores header name/value
/// data contiguously in an [`IoBuffer`] and tracks byte ranges for each entry.
/// No per-header allocation occurs — all data lives in a single buffer.
///
/// Use for trailers, default header injection, or anywhere headers must be
/// stored independently of a request/response.
///
/// # Examples
///
/// ```
/// use rivio_http::headers::OwnedHeaders;
///
/// #[rivio::main]
/// async fn main() {
///     let mut hdrs = OwnedHeaders::new();
///     hdrs.append("content-type", b"text/plain");
///     hdrs.append("x-request-id", b"abc123");
///
///     assert_eq!(hdrs.len(), 2);
///     assert_eq!(hdrs.get("content-type"), Some(b"text/plain".as_slice()));
/// }
/// ```
pub struct OwnedHeaders {
    buffer: IoBuffer,
    entries: Vec<(Range<usize>, Range<usize>)>,
}

impl OwnedHeaders {
    /// Creates an empty header collection.
    #[must_use]
    pub fn new() -> Self {
        Self {
            buffer: rivio::alloc_io_buffer(128),
            entries: Vec::new(),
        }
    }

    /// Creates an empty header collection with pre-allocated capacity for the
    /// given number of headers and total byte size.
    #[must_use]
    pub fn with_capacity(num_headers: usize, byte_capacity: usize) -> Self {
        Self {
            buffer: rivio::alloc_io_buffer(byte_capacity),
            entries: Vec::with_capacity(num_headers),
        }
    }

    /// Appends a header name/value pair.
    pub fn append(&mut self, name: &str, value: &[u8]) {
        let name_bytes = name.as_bytes();
        let total = name_bytes.len() + value.len();
        self.buffer.buf_writer().reserve(total);

        let name_start = self.buffer.remaining();
        // SAFETY: `reserve` guarantees `total` bytes of writable space.
        unsafe {
            let dst = self.buffer.chunk_mut().as_mut_ptr();
            ptr::copy_nonoverlapping(name_bytes.as_ptr(), dst, name_bytes.len());
            ptr::copy_nonoverlapping(value.as_ptr(), dst.add(name_bytes.len()), value.len());
            self.buffer.advance_mut(total);
        }
        let name_end = name_start + name_bytes.len();
        let value_start = name_end;
        let value_end = value_start + value.len();

        self.entries
            .push((name_start..name_end, value_start..value_end));
    }

    /// Returns a borrowing view of these headers.
    #[inline]
    pub fn headers(&self) -> Headers<'_> {
        Headers::new(self.buffer.as_ref(), &self.entries)
    }

    /// Returns the first value for a header matching `name` (case-insensitive).
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&[u8]> {
        let buf = self.buffer.as_ref();
        self.entries
            .iter()
            .find(|(n, _)| buf[n.clone()].eq_ignore_ascii_case(name.as_bytes()))
            .map(|(_, v)| &buf[v.clone()])
    }

    /// Returns an iterator over all (name, value) pairs.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &[u8])> + '_ {
        let buf = self.buffer.as_ref();
        self.entries.iter().map(move |(n, v)| {
            // SAFETY: header names are validated ASCII.
            let name = unsafe { std::str::from_utf8_unchecked(&buf[n.clone()]) };
            let value = &buf[v.clone()];
            (name, value)
        })
    }

    /// Returns true if a header is present (case-insensitive).
    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        let buf = self.buffer.as_ref();
        self.entries
            .iter()
            .any(|(n, _)| buf[n.clone()].eq_ignore_ascii_case(name.as_bytes()))
    }

    /// Returns the number of headers.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if there are no headers.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Constructs from raw parts (buffer + ranges).
    ///
    /// Used by the HPACK decoder when producing trailers directly.
    #[cfg(feature = "http2")]
    pub(crate) fn from_parts(buffer: IoBuffer, entries: Vec<(Range<usize>, Range<usize>)>) -> Self {
        Self { buffer, entries }
    }
}

impl Default for OwnedHeaders {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for OwnedHeaders {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedHeaders")
            .field("len", &self.entries.len())
            .finish_non_exhaustive()
    }
}

impl Clone for OwnedHeaders {
    fn clone(&self) -> Self {
        let src = self.buffer.as_ref();
        let mut new = Self::with_capacity(self.entries.len(), src.len());
        // Copy all bytes and reuse the same ranges (offsets are identical).
        new.buffer.buf_writer().put_slice(src);
        new.entries.clone_from(&self.entries);
        new
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_get_case_insensitive() {
        let buf = b"Host: example.com\r\nContent-Type: text/html\r\n";
        let entries = vec![(0..4, 6..17), (19..31, 33..42)];
        let headers = Headers::new(buf, &entries);

        assert_eq!(headers.get("host"), Some(b"example.com".as_slice()));
        assert_eq!(headers.get("HOST"), Some(b"example.com".as_slice()));
        assert_eq!(headers.get("content-type"), Some(b"text/html".as_slice()));
        assert_eq!(headers.get("x-missing"), None);
    }

    #[test_log::test]
    fn test_get_all() {
        let buf = b"Set-Cookie: a=1\r\nSet-Cookie: b=2\r\n";
        let entries = vec![(0..10, 12..15), (17..27, 29..32)];
        let headers = Headers::new(buf, &entries);

        let values: Vec<_> = headers.get_all("set-cookie").collect();
        assert_eq!(values, vec![b"a=1".as_slice(), b"b=2".as_slice()]);
    }

    #[test_log::test]
    fn test_iter() {
        let buf = b"A: 1\r\nB: 2\r\n";
        let entries = vec![(0..1, 3..4), (6..7, 9..10)];
        let headers = Headers::new(buf, &entries);

        let pairs: Vec<_> = headers.iter().collect();
        assert_eq!(pairs, vec![("A", b"1".as_slice()), ("B", b"2".as_slice())]);
    }

    #[test_log::test]
    fn test_contains_key() {
        let buf = b"Host: example.com\r\n";
        let entries = vec![(0..4, 6..17)];
        let headers = Headers::new(buf, &entries);

        assert!(headers.contains_key("host"));
        assert!(headers.contains_key("HOST"));
        assert!(!headers.contains_key("accept"));
    }

    #[test_log::test]
    fn test_len_and_is_empty() {
        let buf = b"A: 1\r\n";
        let entries = vec![(0..1, 3..4)];
        let headers = Headers::new(buf, &entries);

        assert_eq!(headers.len(), 1);
        assert!(!headers.is_empty());

        let empty_headers = Headers::new(buf, &[]);
        assert_eq!(empty_headers.len(), 0);
        assert!(empty_headers.is_empty());
    }

    #[test_log::test]
    fn test_owned_new_is_empty() {
        let hdrs = OwnedHeaders::new();
        assert!(hdrs.is_empty());
        assert_eq!(hdrs.len(), 0);
    }

    #[test_log::test]
    fn test_owned_append_and_get() {
        let mut hdrs = OwnedHeaders::new();
        hdrs.append("content-type", b"text/plain");
        hdrs.append("x-custom", b"value");

        assert_eq!(hdrs.len(), 2);
        assert_eq!(hdrs.get("content-type"), Some(b"text/plain".as_slice()));
        assert_eq!(hdrs.get("x-custom"), Some(b"value".as_slice()));
        assert_eq!(hdrs.get("missing"), None);
    }

    #[test_log::test]
    fn test_owned_case_insensitive() {
        let mut hdrs = OwnedHeaders::new();
        hdrs.append("Content-Type", b"application/json");

        assert_eq!(
            hdrs.get("content-type"),
            Some(b"application/json".as_slice())
        );
        assert_eq!(
            hdrs.get("CONTENT-TYPE"),
            Some(b"application/json".as_slice())
        );
    }

    #[test_log::test]
    fn test_owned_iter() {
        let mut hdrs = OwnedHeaders::new();
        hdrs.append("a", b"1");
        hdrs.append("b", b"2");

        let pairs: Vec<_> = hdrs.iter().collect();
        assert_eq!(pairs, vec![("a", b"1".as_slice()), ("b", b"2".as_slice())]);
    }

    #[test_log::test]
    fn test_owned_contains_key() {
        let mut hdrs = OwnedHeaders::new();
        hdrs.append("host", b"example.com");

        assert!(hdrs.contains_key("host"));
        assert!(hdrs.contains_key("HOST"));
        assert!(!hdrs.contains_key("accept"));
    }

    #[test_log::test]
    fn test_owned_clone() {
        let mut hdrs = OwnedHeaders::new();
        hdrs.append("x-key", b"x-value");

        let cloned = hdrs.clone();
        assert_eq!(cloned.get("x-key"), Some(b"x-value".as_slice()));
        assert_eq!(cloned.len(), 1);
    }

    #[cfg(feature = "http2")]
    #[test_log::test]
    fn test_owned_from_parts() {
        let mut buf = rivio::alloc_io_buffer(32);
        buf.buf_writer().put_slice(b"grpc-status");
        buf.buf_writer().put_slice(b"0");
        buf.buf_writer().put_slice(b"grpc-message");
        buf.buf_writer().put_slice(b"OK");
        let entries = vec![(0..11, 11..12), (12..24, 24..26)];

        let restored = OwnedHeaders::from_parts(buf, entries);

        assert_eq!(restored.get("grpc-status"), Some(b"0".as_slice()));
        assert_eq!(restored.get("grpc-message"), Some(b"OK".as_slice()));
    }

    #[test_log::test]
    fn test_owned_multiple_values_same_name() {
        let mut hdrs = OwnedHeaders::new();
        hdrs.append("set-cookie", b"a=1");
        hdrs.append("set-cookie", b"b=2");

        // get returns first
        assert_eq!(hdrs.get("set-cookie"), Some(b"a=1".as_slice()));
        // iter returns both
        let values: Vec<_> = hdrs
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case("set-cookie"))
            .map(|(_, v)| v)
            .collect();
        assert_eq!(values, vec![b"a=1".as_slice(), b"b=2".as_slice()]);
    }
}
