//! Zero-copy HTTP request types.
//!
//! [`Request`] is a thin handle (~8 bytes) that points to heap-allocated request
//! data ([`RequestInner`]). The inner data holds a buffer and byte ranges
//! for URI and headers — no per-request copies.
//!
//! The `Buf` type parameter controls buffer ownership:
//! - [`IoBufferView`] for incoming (parsed) requests — zero-copy, read-only
//! - [`IoBuffer`] for outgoing (built) requests — owned, mutable
//!
//! Use the type aliases [`IncomingRequest`] and [`OutgoingRequest`] for clarity.

use std::fmt;
use std::ops::Range;
use std::ptr;
use std::ptr::NonNull;

use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;
use rivio::memory::io_view::IoBufferView;

use crate::headers::Headers;
use crate::method::Method;
use crate::version::Version;

/// A parsed incoming request with a zero-copy shared buffer.
pub type IncomingRequest<B> = Request<IoBufferView, B>;

/// An outgoing request with an owned mutable buffer.
pub type OutgoingRequest<B> = Request<IoBuffer, B>;

/// Borrowing view of the request URL (path + optional query string).
///
/// Returned by [`Request::uri`]. Provides [`path()`](Self::path) for efficient
/// router matching and [`Deref<Target=str>`](std::ops::Deref) for the full value.
#[derive(Debug, Clone, Copy)]
pub struct Url<'a>(&'a str);

impl<'a> Url<'a> {
    /// Returns the path portion of the URL (up to the first `?`).
    ///
    /// If no query string is present, returns the full URL.
    #[inline]
    pub fn path(&self) -> &'a str {
        match memchr::memchr(b'?', self.0.as_bytes()) {
            Some(pos) => &self.0[..pos],
            None => self.0,
        }
    }
}

impl std::ops::Deref for Url<'_> {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.0
    }
}

impl fmt::Display for Url<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl AsRef<str> for Url<'_> {
    #[inline]
    fn as_ref(&self) -> &str {
        self.0
    }
}

/// The internal data of a request. Lives on the heap.
pub(crate) struct RequestInner<Buf, B> {
    pub(crate) buffer: Buf,
    pub(crate) method: Method,
    pub(crate) uri: Range<usize>,
    pub(crate) version: Version,
    pub(crate) headers: Vec<(Range<usize>, Range<usize>)>,
    /// For HTTP/2: byte range of the `:authority` pseudo-header in `buffer`.
    /// For HTTP/1.1: `None` (use `Host` header instead).
    pub(crate) authority: Option<Range<usize>>,
    pub(crate) body: B,
}

/// The head (non-body) portion of an HTTP request.
///
/// Used with [`Request::into_parts`] and [`Request::from_parts`] to split
/// or reassemble a request without copying.
pub struct RequestHead<Buf> {
    pub(crate) buffer: Buf,
    pub(crate) method: Method,
    pub(crate) uri: Range<usize>,
    pub(crate) version: Version,
    pub(crate) headers: Vec<(Range<usize>, Range<usize>)>,
    /// For HTTP/2: byte range of the `:authority` pseudo-header in `buffer`.
    pub(crate) authority: Option<Range<usize>>,
}

impl<Buf: AsRef<[u8]>> fmt::Debug for RequestHead<Buf> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestHead")
            .field("method", &self.method)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl<Buf: AsRef<[u8]>> RequestHead<Buf> {
    /// Returns a borrowing view of the request headers.
    #[inline]
    pub fn headers(&self) -> Headers<'_> {
        Headers::new(self.buffer.as_ref(), &self.headers)
    }
}

/// A parsed HTTP request with zero-copy header storage.
///
/// This is a thin handle (~8 bytes) pointing to heap-allocated request data.
/// Moving a `Request` through the router and into handlers costs only a pointer
/// copy — the bulk data (buffer, header ranges) stays in place.
///
/// The `Buf` type parameter controls buffer ownership:
/// - [`IoBufferView`] — incoming (parsed) requests with shared, read-only buffer
/// - [`IoBuffer`] — outgoing (built) requests with owned, mutable buffer
///
/// The `B` type parameter represents the request body state:
/// - `()` — headers only (as returned by the parser)
/// - [`IncomingBody<S>`](crate::body::incoming::IncomingBody) — streaming body
pub struct Request<Buf, B> {
    inner: NonNull<RequestInner<Buf, B>>,
}

impl<Buf: AsRef<[u8]>, B> Request<Buf, B> {
    /// Allocates a request on the heap.
    pub(crate) fn from_inner(inner: RequestInner<Buf, B>) -> Self {
        // SAFETY: Box::into_raw returns a valid, aligned, non-null pointer.
        let ptr = unsafe { NonNull::new_unchecked(Box::into_raw(Box::new(inner))) };
        Self { inner: ptr }
    }

    /// Creates a request. Used in tests and parsers.
    pub(crate) fn new(
        buffer: Buf,
        method: Method,
        uri: Range<usize>,
        version: Version,
        headers: Vec<(Range<usize>, Range<usize>)>,
        body: B,
    ) -> Self {
        let inner = RequestInner {
            buffer,
            method,
            uri,
            version,
            headers,
            authority: None,
            body,
        };
        Self::from_inner(inner)
    }

    /// Moves the inner data out and deallocates.
    fn consume(self) -> RequestInner<Buf, B> {
        let ptr = self.inner;
        std::mem::forget(self);
        // SAFETY: ptr came from Box::into_raw; exclusively owned.
        *unsafe { Box::from_raw(ptr.as_ptr()) }
    }

    /// Returns a reference to the inner data.
    #[inline]
    fn inner(&self) -> &RequestInner<Buf, B> {
        // SAFETY: inner is always a valid, initialized pointer (written during construction).
        unsafe { self.inner.as_ref() }
    }

    /// Returns a mutable reference to the inner data.
    #[inline]
    fn inner_mut(&mut self) -> &mut RequestInner<Buf, B> {
        // SAFETY: inner is always a valid, initialized pointer (written during construction).
        // Exclusive access is guaranteed via `&mut self`
        unsafe { self.inner.as_mut() }
    }

    /// Returns the HTTP method.
    #[inline]
    pub fn method(&self) -> &Method {
        &self.inner().method
    }

    /// Returns a borrowing view of the request URL.
    #[inline]
    pub fn uri(&self) -> Url<'_> {
        let inner = self.inner();
        // SAFETY: URI bytes validated as ASCII (subset of UTF-8) by httparse.
        let s = unsafe { std::str::from_utf8_unchecked(&inner.buffer.as_ref()[inner.uri.clone()]) };
        Url(s)
    }

    /// Returns the HTTP version.
    #[inline]
    pub fn version(&self) -> Version {
        self.inner().version
    }

    /// Returns a borrowing view of the request headers.
    #[inline]
    pub fn headers(&self) -> Headers<'_> {
        let inner = self.inner();
        Headers::new(inner.buffer.as_ref(), &inner.headers)
    }

    /// Returns a reference to the request body.
    #[inline]
    pub fn body(&self) -> &B {
        &self.inner().body
    }

    /// Consumes the request, returning the body.
    pub fn into_body(self) -> B {
        self.consume().body
    }

    /// Splits the request into its head and body.
    pub fn into_parts(self) -> (RequestHead<Buf>, B) {
        let RequestInner {
            buffer,
            method,
            uri,
            version,
            headers,
            authority,
            body,
        } = self.consume();
        let head = RequestHead {
            buffer,
            method,
            uri,
            version,
            headers,
            authority,
        };
        (head, body)
    }

    /// Constructs a request from a head and body.
    pub fn from_parts(head: RequestHead<Buf>, body: B) -> Self {
        let inner = RequestInner {
            buffer: head.buffer,
            method: head.method,
            uri: head.uri,
            version: head.version,
            headers: head.headers,
            authority: head.authority,
            body,
        };
        Self::from_inner(inner)
    }

    /// Maps the body type, preserving the head.
    pub fn map_body<B2>(self, f: impl FnOnce(B) -> B2) -> Request<Buf, B2> {
        let RequestInner {
            buffer,
            method,
            uri,
            version,
            headers,
            authority,
            body,
        } = self.consume();
        Request::from_inner(RequestInner {
            buffer,
            method,
            uri,
            version,
            headers,
            authority,
            body: f(body),
        })
    }
}

impl<B> Request<IoBuffer, B> {
    /// Appends a header `"name: value\r\n"` to the serialized buffer.
    ///
    /// Grows the buffer if needed. This is used by the protocol layer to inject
    /// headers (e.g. `content-length`, `transfer-encoding`) after the initial
    /// request builder has been consumed.
    pub fn append_header(&mut self, name: &str, value: &[u8]) {
        let inner = self.inner_mut();
        let name_bytes = name.as_bytes();
        let total = name_bytes.len() + 2 + value.len() + 2;
        inner.buffer.buf_writer().reserve(total);

        let name_start = inner.buffer.remaining();
        // SAFETY: `reserve` guarantees `total` bytes of writable space.
        unsafe {
            let dst = inner.buffer.chunk_mut().as_mut_ptr();
            ptr::copy_nonoverlapping(name_bytes.as_ptr(), dst, name_bytes.len());
            ptr::copy_nonoverlapping(b": ".as_ptr(), dst.add(name_bytes.len()), 2);
            ptr::copy_nonoverlapping(value.as_ptr(), dst.add(name_bytes.len() + 2), value.len());
            let crlf_off = name_bytes.len() + 2 + value.len();
            ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(crlf_off), 2);
            inner.buffer.advance_mut(total);
        }
        let name_end = name_start + name_bytes.len();
        let value_start = name_end + 2;
        let value_end = value_start + value.len();

        inner
            .headers
            .push((name_start..name_end, value_start..value_end));
    }

    /// Writes the `\r\n` header terminator into the buffer.
    ///
    /// Must be called after all headers (including injected ones) are appended
    /// and before sending the buffer on the wire.
    #[cfg(all(feature = "client", feature = "http1"))]
    pub(crate) fn finalize_headers(&mut self) {
        self.inner_mut().buffer.buf_writer().put_slice(b"\r\n");
    }

    /// Extracts the `IoBuffer` and body from the request.
    ///
    /// Used by the protocol send path to get the pre-serialized header block
    /// (HTTP/1.1: send directly) and the body (send separately).
    #[cfg(any(all(feature = "client", feature = "http1"), test))]
    pub(crate) fn take_buffer(self) -> (IoBuffer, B) {
        let inner = self.consume();
        (inner.buffer, inner.body)
    }
}

#[cfg(feature = "http2")]
impl<B> Request<IoBufferView, B> {
    /// Constructs a request directly from a decoded HPACK header block.
    ///
    /// Used by the HTTP/2 server path to avoid intermediate `HeaderMap` allocation.
    /// The HPACK decoder's `IoBuffer` is frozen into a shared `IoBufferView`.
    pub(crate) fn from_decoded_head(
        head: crate::codec::http2::hpack::DecodedRequestHead,
        body: B,
    ) -> Self {
        let inner = RequestInner {
            buffer: head.buffer.freeze(),
            method: head.method,
            uri: head.uri,
            version: crate::version::Version::H2,
            headers: head.headers,
            authority: head.authority,
            body,
        };
        Self::from_inner(inner)
    }
}

impl<Buf, B> Drop for Request<Buf, B> {
    fn drop(&mut self) {
        // SAFETY: ptr came from Box::into_raw; exclusively owned.
        drop(unsafe { Box::from_raw(self.inner.as_ptr()) });
    }
}

impl<Buf: AsRef<[u8]>, B> fmt::Debug for Request<Buf, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner();
        f.debug_struct("Request")
            .field("method", &inner.method)
            .field("version", &inner.version)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use rivio::memory::io::IoBuffer;

    use super::*;

    #[test_log::test]
    fn test_url_path_without_query() {
        let buf = IoBuffer::copy_from_slice(b"GET /api/users HTTP/1.1\r\n\r\n");
        let req = OutgoingRequest::new(buf, Method::Get, 4..14, Version::Http11, Vec::new(), ());
        assert_eq!(
            req.uri().path(),
            "/api/users",
            "path must match full URI without query"
        );
        assert_eq!(
            &*req.uri(),
            "/api/users",
            "deref must return full URI string"
        );
    }

    #[test_log::test]
    fn test_url_path_with_query() {
        let buf = IoBuffer::copy_from_slice(b"GET /api/users?page=1&limit=10 HTTP/1.1\r\n\r\n");
        let req = OutgoingRequest::new(buf, Method::Get, 4..30, Version::Http11, Vec::new(), ());
        assert_eq!(
            req.uri().path(),
            "/api/users",
            "path must strip query string"
        );
        assert_eq!(
            &*req.uri(),
            "/api/users?page=1&limit=10",
            "deref must include query"
        );
    }

    #[test_log::test]
    fn test_url_path_root() {
        let buf = IoBuffer::copy_from_slice(b"GET / HTTP/1.1\r\n\r\n");
        let req = OutgoingRequest::new(buf, Method::Get, 4..5, Version::Http11, Vec::new(), ());
        assert_eq!(req.uri().path(), "/", "root path must be /");
    }

    #[test_log::test]
    fn test_headers_get_case_insensitive() {
        let raw = b"GET / HTTP/1.1\r\nHost: example.com\r\nContent-Type: text/html\r\n\r\n";
        let buf = IoBuffer::copy_from_slice(raw);
        let headers = vec![(16..20, 22..33), (35..47, 49..58)];
        let req = OutgoingRequest::new(buf, Method::Get, 4..5, Version::Http11, headers, ());

        assert_eq!(req.headers().get("host"), Some(b"example.com".as_slice()));
        assert_eq!(req.headers().get("HOST"), Some(b"example.com".as_slice()));
        assert_eq!(
            req.headers().get("content-type"),
            Some(b"text/html".as_slice())
        );
        assert_eq!(req.headers().get("x-missing"), None);
    }

    #[test_log::test]
    fn test_headers_iter() {
        let raw = b"GET / HTTP/1.1\r\nA: 1\r\nB: 2\r\n\r\n";
        let buf = IoBuffer::copy_from_slice(raw);
        let headers = vec![(16..17, 19..20), (22..23, 25..26)];
        let req = OutgoingRequest::new(buf, Method::Get, 4..5, Version::Http11, headers, ());

        let pairs: Vec<_> = req.headers().iter().collect();
        assert_eq!(
            pairs,
            vec![("A", b"1".as_slice()), ("B", b"2".as_slice())],
            "iter must yield all headers in order"
        );
    }

    #[test_log::test]
    fn test_into_parts_from_parts_roundtrip() {
        let buf = IoBuffer::copy_from_slice(b"GET /path HTTP/1.1\r\n\r\n");
        let req = OutgoingRequest::new(buf, Method::Get, 4..9, Version::Http11, Vec::new(), ());

        let (head, body) = req.into_parts();
        assert_eq!(head.method, Method::Get, "method must survive into_parts");
        assert_eq!(
            head.version,
            Version::Http11,
            "version must survive into_parts"
        );

        let req2 = OutgoingRequest::from_parts(head, body);
        assert_eq!(req2.method(), &Method::Get, "method must survive roundtrip");
        assert_eq!(req2.uri().path(), "/path", "URI must survive roundtrip");
    }

    #[test_log::test]
    fn test_map_body() {
        let buf = IoBuffer::copy_from_slice(b"POST / HTTP/1.1\r\n\r\n");
        let req = OutgoingRequest::new(buf, Method::Post, 5..6, Version::Http11, Vec::new(), 42u32);
        let req2 = req.map_body(|n| n.to_string());
        assert_eq!(
            req2.body(),
            "42",
            "mapped body must contain transformed value"
        );
        assert_eq!(
            req2.method(),
            &Method::Post,
            "method must be preserved after map_body"
        );
    }

    #[test_log::test]
    fn test_into_body() {
        let buf = IoBuffer::copy_from_slice(b"GET / HTTP/1.1\r\n\r\n");
        let req = OutgoingRequest::new(buf, Method::Get, 4..5, Version::Http11, Vec::new(), 99u32);
        assert_eq!(req.into_body(), 99, "into_body must return the body value");
    }
}
