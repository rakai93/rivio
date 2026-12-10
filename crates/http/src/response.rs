//! Zero-copy HTTP response types.
//!
//! [`Response`] is a struct holding a buffer with the serialized status line and
//! headers, plus byte ranges for each header name/value pair. No per-response
//! heap allocation occurs for headers.
//!
//! The `Buf` type parameter controls buffer ownership:
//! - [`IoBufferView`] for incoming (parsed) responses — zero-copy, read-only
//! - [`IoBuffer`] for outgoing (built) responses — owned, mutable
//!
//! Use the type aliases [`IncomingResponse`] and [`OutgoingResponse`] for clarity.
//!
//! [`ResponseBuilder`] writes the status line and headers directly into an
//! `IoBuffer`, tracking ranges as data is appended. Call [`body`](ResponseBuilder::body)
//! to produce the final [`OutgoingResponse<B>`].

use std::fmt;
use std::ops::Range;
use std::ptr;

use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;
use rivio::memory::io_view::IoBufferView;

use crate::headers::Headers;
use crate::status::StatusCode;
use crate::version::Version;

/// A parsed incoming response with a zero-copy shared buffer.
pub type IncomingResponse<B> = Response<IoBufferView, B>;

/// An outgoing response with an owned mutable buffer.
pub type OutgoingResponse<B> = Response<IoBuffer, B>;

/// The head (non-body) portion of an HTTP response.
///
/// Used with [`Response::into_parts`] and [`Response::from_parts`] to split
/// or reassemble a response without copying.
pub struct ResponseHead<Buf> {
    pub(crate) buffer: Buf,
    pub(crate) status: StatusCode,
    pub(crate) version: Version,
    pub(crate) headers: Vec<(Range<usize>, Range<usize>)>,
}

impl<Buf: AsRef<[u8]>> ResponseHead<Buf> {
    /// Returns the status code.
    #[inline]
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// Returns the HTTP version.
    #[inline]
    pub fn version(&self) -> Version {
        self.version
    }

    /// Returns a borrowing view of the response headers.
    #[inline]
    pub fn headers(&self) -> Headers<'_> {
        Headers::new(self.buffer.as_ref(), &self.headers)
    }
}

impl<Buf: AsRef<[u8]>> fmt::Debug for ResponseHead<Buf> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseHead")
            .field("status", &self.status)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// A zero-copy HTTP response with inline header storage.
///
/// The `Buf` type parameter controls buffer ownership:
/// - [`IoBufferView`] — incoming (parsed) responses with shared, read-only buffer
/// - [`IoBuffer`] — outgoing (built) responses with owned, mutable buffer
///
/// The `B` type parameter represents the response body state:
/// - `()` — headers only (as returned by the parser)
/// - An outgoing body type — ready to send
///
/// Unlike [`Request`](crate::request::Request) which is boxed for router dispatch,
/// `Response` is a plain inline struct. Responses are constructed once and sent —
/// no repeated moves through middleware chains.
pub struct Response<Buf, B> {
    buffer: Buf,
    status: StatusCode,
    version: Version,
    headers: Vec<(Range<usize>, Range<usize>)>,
    body: B,
}

impl<Buf: AsRef<[u8]>, B> Response<Buf, B> {
    /// Creates a response directly from its components.
    ///
    /// Used by the parser and HPACK decoder to construct responses without
    /// going through the builder.
    #[cfg(feature = "client")]
    pub(crate) fn from_raw(
        buffer: Buf,
        status: StatusCode,
        version: Version,
        headers: Vec<(Range<usize>, Range<usize>)>,
        body: B,
    ) -> Self {
        Self {
            buffer,
            status,
            version,
            headers,
            body,
        }
    }

    /// Returns the status code.
    #[inline]
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// Returns the HTTP version.
    #[inline]
    pub fn version(&self) -> Version {
        self.version
    }

    /// Returns a borrowing view of the response headers.
    #[inline]
    pub fn headers(&self) -> Headers<'_> {
        Headers::new(self.buffer.as_ref(), &self.headers)
    }

    /// Returns a reference to the response body.
    #[inline]
    pub fn body(&self) -> &B {
        &self.body
    }

    /// Consumes the response, returning the body.
    #[must_use]
    pub fn into_body(self) -> B {
        self.body
    }

    /// Splits the response into its head and body.
    #[must_use]
    pub fn into_parts(self) -> (ResponseHead<Buf>, B) {
        let head = ResponseHead {
            buffer: self.buffer,
            status: self.status,
            version: self.version,
            headers: self.headers,
        };
        (head, self.body)
    }

    /// Constructs a response from a head and body.
    #[must_use]
    pub fn from_parts(head: ResponseHead<Buf>, body: B) -> Self {
        Self {
            buffer: head.buffer,
            status: head.status,
            version: head.version,
            headers: head.headers,
            body,
        }
    }

    /// Maps the body type, preserving the head.
    #[must_use]
    pub fn map_body<B2>(self, f: impl FnOnce(B) -> B2) -> Response<Buf, B2> {
        Response {
            buffer: self.buffer,
            status: self.status,
            version: self.version,
            headers: self.headers,
            body: f(self.body),
        }
    }
}

impl<B> Response<IoBuffer, B> {
    /// Creates a `200 OK` response with the given body.
    ///
    /// Convenience shorthand for `ResponseBuilder::new(StatusCode::OK).body(body)`.
    #[must_use]
    pub fn ok(body: B) -> Self {
        ResponseBuilder::new(StatusCode::OK).body(body)
    }

    /// Extracts the `IoBuffer` and body from the response.
    ///
    /// Used by the HTTP/1.1 send path to get the pre-serialized header block
    /// and the body for separate transmission.
    #[cfg(any(all(feature = "server", feature = "http1"), test))]
    pub(crate) fn take_buffer(self) -> (IoBuffer, B) {
        (self.buffer, self.body)
    }

    /// Appends a header `"name: value\r\n"` to the serialized buffer.
    ///
    /// Used by the protocol layer to inject headers (e.g. `content-length`,
    /// `transfer-encoding`) after the builder has been consumed.
    pub fn append_header(&mut self, name: &str, value: &[u8]) {
        let name_bytes = name.as_bytes();
        let total = name_bytes.len() + 2 + value.len() + 2;
        self.buffer.buf_writer().reserve(total);

        let name_start = self.buffer.remaining();
        // SAFETY: `reserve` guarantees `total` bytes of writable space.
        unsafe {
            let dst = self.buffer.chunk_mut().as_mut_ptr();
            ptr::copy_nonoverlapping(name_bytes.as_ptr(), dst, name_bytes.len());
            ptr::copy_nonoverlapping(b": ".as_ptr(), dst.add(name_bytes.len()), 2);
            ptr::copy_nonoverlapping(value.as_ptr(), dst.add(name_bytes.len() + 2), value.len());
            let crlf_off = name_bytes.len() + 2 + value.len();
            ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(crlf_off), 2);
            self.buffer.advance_mut(total);
        }
        let name_end = name_start + name_bytes.len();
        let value_start = name_end + 2;
        let value_end = value_start + value.len();

        self.headers
            .push((name_start..name_end, value_start..value_end));
    }

    /// Writes the `\r\n` header terminator into the buffer.
    ///
    /// Must be called after all headers (including injected ones) are appended
    /// and before sending the buffer on the wire.
    #[cfg(any(all(feature = "server", feature = "http1"), test))]
    pub(crate) fn finalize_headers(&mut self) {
        self.buffer.buf_writer().put_slice(b"\r\n");
    }
}

impl<Buf: AsRef<[u8]>, B> fmt::Debug for Response<Buf, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.status)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

/// Zero-copy HTTP response builder.
///
/// Writes the status line and headers directly into an [`IoBuffer`]. The buffer
/// is the final HTTP/1.1 wire format after [`body`](Self::body) is called.
pub struct ResponseBuilder {
    buf: IoBuffer,
    status: StatusCode,
    version: Version,
    headers: Vec<(Range<usize>, Range<usize>)>,
}

impl ResponseBuilder {
    /// Creates a new builder, writing the status line into a fresh buffer.
    ///
    /// Writes `"HTTP/1.1 {code} {reason}\r\n"`.
    #[must_use]
    pub fn new(status: StatusCode) -> Self {
        let reason = status.canonical_reason().unwrap_or("");
        let code = status.as_str().as_bytes();
        let line_len = 9 + 3 + 1 + reason.len() + 2; // "HTTP/1.1 " + code + " " + reason + "\r\n"
        let initial_cap = line_len + 256; // room for ~4-5 typical headers
        let mut buf = rivio::alloc_io_buffer(initial_cap);

        // SAFETY: buffer was just allocated with `initial_cap >= line_len`.
        // All copies stay within the reserved capacity.
        unsafe {
            let dst = buf.chunk_mut().as_mut_ptr();
            ptr::copy_nonoverlapping(b"HTTP/1.1 ".as_ptr(), dst, 9);
            ptr::copy_nonoverlapping(code.as_ptr(), dst.add(9), 3);
            ptr::copy_nonoverlapping(b" ".as_ptr(), dst.add(12), 1);
            ptr::copy_nonoverlapping(reason.as_bytes().as_ptr(), dst.add(13), reason.len());
            let crlf_off = 13 + reason.len();
            ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(crlf_off), 2);
            buf.advance_mut(line_len);
        }

        Self {
            buf,
            status,
            version: Version::Http11,
            headers: Vec::new(),
        }
    }

    /// Appends a header line `"name: value\r\n"` to the buffer.
    pub fn header(&mut self, name: &str, value: &[u8]) {
        let name_bytes = name.as_bytes();
        let total = name_bytes.len() + 2 + value.len() + 2;
        self.buf.buf_writer().reserve(total);

        let name_start = self.buf.remaining();
        // SAFETY: `reserve` guarantees `total` bytes of writable space.
        unsafe {
            let dst = self.buf.chunk_mut().as_mut_ptr();
            ptr::copy_nonoverlapping(name_bytes.as_ptr(), dst, name_bytes.len());
            ptr::copy_nonoverlapping(b": ".as_ptr(), dst.add(name_bytes.len()), 2);
            ptr::copy_nonoverlapping(value.as_ptr(), dst.add(name_bytes.len() + 2), value.len());
            let crlf_off = name_bytes.len() + 2 + value.len();
            ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(crlf_off), 2);
            self.buf.advance_mut(total);
        }
        let name_end = name_start + name_bytes.len();
        let value_start = name_end + 2;
        let value_end = value_start + value.len();

        self.headers
            .push((name_start..name_end, value_start..value_end));
    }

    /// Produces an [`OutgoingResponse<B>`] from the builder.
    ///
    /// The resulting response owns the `IoBuffer` with the status line and
    /// headers serialized. The caller must call `response.finalize_headers()`
    /// after any additional header injection and before sending.
    #[must_use]
    pub fn body<B>(self, body: B) -> OutgoingResponse<B> {
        Response {
            buffer: self.buf,
            status: self.status,
            version: self.version,
            headers: self.headers,
            body,
        }
    }

    /// Returns the status code.
    pub fn status(&self) -> StatusCode {
        self.status
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_builder_basic() {
        let mut builder = ResponseBuilder::new(StatusCode::OK);
        builder.header("content-length", b"5");
        let response = builder.body(());

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.version(), Version::Http11);
        assert_eq!(
            response.headers().get("content-length"),
            Some(b"5".as_slice())
        );
    }

    #[test_log::test]
    fn test_builder_wire_format() {
        let mut builder = ResponseBuilder::new(StatusCode::NOT_FOUND);
        builder.header("x-custom", b"value");
        let response = builder.body(());

        let (buf, ()) = response.take_buffer();
        let wire = std::str::from_utf8(buf.as_ref()).unwrap();
        assert!(wire.starts_with("HTTP/1.1 404 Not Found\r\n"));
        assert!(wire.contains("x-custom: value\r\n"));
    }

    #[test_log::test]
    fn test_builder_multiple_headers() {
        let mut builder = ResponseBuilder::new(StatusCode::OK);
        builder.header("content-type", b"text/html");
        builder.header("x-request-id", b"abc123");
        let response = builder.body(());

        assert_eq!(response.headers().len(), 2);
        assert_eq!(
            response.headers().get("content-type"),
            Some(b"text/html".as_slice())
        );
        assert_eq!(
            response.headers().get("x-request-id"),
            Some(b"abc123".as_slice())
        );
    }

    #[test_log::test]
    fn test_into_parts_from_parts_roundtrip() {
        let mut builder = ResponseBuilder::new(StatusCode::CREATED);
        builder.header("location", b"/items/1");
        let response = builder.body(42u32);

        let (head, body) = response.into_parts();
        assert_eq!(head.status(), StatusCode::CREATED);
        assert_eq!(head.headers().get("location"), Some(b"/items/1".as_slice()));
        assert_eq!(body, 42);

        let response2 = OutgoingResponse::from_parts(head, body);
        assert_eq!(response2.status(), StatusCode::CREATED);
        assert_eq!(response2.body(), &42);
    }

    #[test_log::test]
    fn test_map_body() {
        let response = ResponseBuilder::new(StatusCode::OK).body(42u32);
        let mapped = response.map_body(|n| n.to_string());
        assert_eq!(mapped.body(), "42");
        assert_eq!(mapped.status(), StatusCode::OK);
    }

    #[test_log::test]
    fn test_into_body() {
        let response = ResponseBuilder::new(StatusCode::OK).body(99u32);
        assert_eq!(response.into_body(), 99);
    }

    #[test_log::test]
    fn test_append_header() {
        let mut response = ResponseBuilder::new(StatusCode::OK).body(());
        response.append_header("x-added", b"later");

        assert_eq!(response.headers().get("x-added"), Some(b"later".as_slice()));
    }

    #[test_log::test]
    fn test_finalize_headers() {
        let mut builder = ResponseBuilder::new(StatusCode::OK);
        builder.header("content-length", b"0");
        let mut response = builder.body(());

        response.finalize_headers();
        let (buf, ()) = response.take_buffer();
        let wire = std::str::from_utf8(buf.as_ref()).unwrap();
        assert!(
            wire.ends_with("\r\n\r\n"),
            "finalized response must end with double CRLF"
        );
    }

    #[test_log::test]
    fn test_take_buffer() {
        let mut builder = ResponseBuilder::new(StatusCode::OK);
        builder.header("content-length", b"5");
        let response = builder.body("hello");

        let (buf, body) = response.take_buffer();
        assert_eq!(body, "hello");
        let wire = std::str::from_utf8(buf.as_ref()).unwrap();
        assert!(wire.starts_with("HTTP/1.1 200 OK\r\n"));
    }

    #[test_log::test]
    fn test_debug() {
        let response = ResponseBuilder::new(StatusCode::OK).body(());
        let dbg = format!("{response:?}");
        assert!(dbg.contains("200"));
    }
}
