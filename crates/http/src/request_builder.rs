//! Zero-copy request builder that writes directly into an [`IoBuffer`].
//!
//! [`RequestBuilder`] is created by [`Connection::request`], [`MultiplexedConnection::request`],
//! or [`Client::request`]. It writes the HTTP request line and headers incrementally into
//! a pre-allocated buffer. No intermediate allocations occur for method, path, or header data.

use std::ops::Range;
use std::ptr;
#[cfg(feature = "client")]
use std::str::from_utf8_unchecked;

use bytes::{Buf, BufMut};
use rivio::memory::io::IoBuffer;

use crate::method::Method;
use crate::version::Version;

/// Splits a URI string into (scheme+authority, `path_and_query`).
///
/// If the URI has no scheme (`/path?q=1`), returns `("", uri)`.
/// If the URI is absolute (`http://host/path`), returns `("http://host", "/path")`.
/// If there is no path after authority, returns `(full_uri, "/")`.
pub fn split_uri(uri: &str) -> (&str, &str) {
    if let Some(scheme_end) = uri.find("://") {
        let rest = &uri[scheme_end + 3..];
        match rest.find('/') {
            Some(i) => (&uri[..scheme_end + 3 + i], &rest[i..]),
            None => (uri, "/"),
        }
    } else {
        ("", uri)
    }
}

/// Extracts the host (and optional non-default port) from an absolute URI
/// for use in the `Host` header.
///
/// Returns `None` if the URI is relative (no scheme). The port is omitted
/// when it matches the default for the scheme (80 for http, 443 for https).
pub fn extract_host(uri: &str) -> Option<&str> {
    let scheme_end = uri.find("://")?;
    let scheme = &uri[..scheme_end];
    let rest = &uri[scheme_end + 3..];
    let authority = match rest.find('/') {
        Some(i) => &rest[..i],
        None => rest,
    };

    // Strip userinfo if present (user:pass@host:port)
    let host_port = match authority.rfind('@') {
        Some(i) => &authority[i + 1..],
        None => authority,
    };

    // Omit default ports
    if let Some((host, port_str)) = host_port.rsplit_once(':') {
        // Handle IPv6: [::1]:8080 — the ':' we found must be after ']'
        if host.starts_with('[') && !host.ends_with(']') {
            // The ':' is inside the IPv6 address, not a port separator
            return Some(host_port);
        }
        let is_default = matches!((scheme, port_str), ("http", "80") | ("https", "443"));
        if is_default {
            Some(host)
        } else {
            Some(host_port)
        }
    } else {
        Some(host_port)
    }
}

/// Zero-copy HTTP request builder.
///
/// Writes the request line and headers directly into an [`IoBuffer`]. The buffer
/// is the final HTTP/1.1 wire format after [`body`](Self::body) appends
/// the header terminator.
///
/// # Cloning
///
/// Cloning a `RequestBuilder` duplicates the serialized header buffer and all
/// byte-range metadata. This is useful for retry scenarios where the same
/// request must be re-sent with a fresh body.
#[derive(Clone)]
pub struct RequestBuilder {
    buf: IoBuffer,
    method: Method,
    uri: Range<usize>,
    version: Version,
    headers: Vec<(Range<usize>, Range<usize>)>,
}

impl RequestBuilder {
    /// Creates a new builder, writing the request line into `buf`.
    ///
    /// Writes `"METHOD path VERSION\r\n"`. Handles buffer growth if needed.
    /// `path` should be the `path_and_query` portion (origin-form).
    pub fn new(mut buf: IoBuffer, method: Method, path: &str, version: Version) -> Self {
        let method_str = method.as_str().as_bytes();
        let version_str = version_to_bytes(version);
        let path_bytes = path.as_bytes();
        let total = method_str.len() + 1 + path_bytes.len() + 1 + version_str.len() + 2;
        buf.buf_writer().reserve(total);

        let uri_start;
        // SAFETY: `reserve` guarantees `total` bytes of writable space.
        unsafe {
            let dst = buf.chunk_mut().as_mut_ptr();
            let mut off = 0;
            ptr::copy_nonoverlapping(method_str.as_ptr(), dst.add(off), method_str.len());
            off += method_str.len();
            *dst.add(off) = b' ';
            off += 1;
            uri_start = buf.remaining() + off;
            ptr::copy_nonoverlapping(path_bytes.as_ptr(), dst.add(off), path_bytes.len());
            off += path_bytes.len();
            *dst.add(off) = b' ';
            off += 1;
            ptr::copy_nonoverlapping(version_str.as_ptr(), dst.add(off), version_str.len());
            off += version_str.len();
            ptr::copy_nonoverlapping(b"\r\n".as_ptr(), dst.add(off), 2);
            buf.advance_mut(total);
        }
        let uri_end = uri_start + path_bytes.len();

        Self {
            buf,
            method,
            uri: uri_start..uri_end,
            version,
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

    /// Produces an `OutgoingRequest<B>` from the builder.
    ///
    /// The resulting `Request` owns the `IoBuffer` (with the request line and
    /// headers serialized). The caller must call `request.finalize_headers()`
    /// after any additional header injection and before sending.
    pub fn body<B>(self, body: B) -> crate::request::OutgoingRequest<B> {
        crate::request::Request::new(
            self.buf,
            self.method,
            self.uri,
            self.version,
            self.headers,
            body,
        )
    }

    /// Returns the HTTP method.
    pub fn method(&self) -> &Method {
        &self.method
    }

    /// Returns the `path_and_query` string from the buffer.
    pub fn path_and_query(&self) -> &str {
        // SAFETY: path was written from a &str (valid UTF-8).
        unsafe { std::str::from_utf8_unchecked(&self.buf.as_ref()[self.uri.clone()]) }
    }

    /// Checks whether a header with the given name (case-insensitive) exists.
    #[cfg(test)]
    pub(crate) fn has_header(&self, name: &str) -> bool {
        let buf = self.buf.as_ref();
        self.headers
            .iter()
            .any(|(n, _)| buf[n.clone()].eq_ignore_ascii_case(name.as_bytes()))
    }

    /// Returns an iterator over (name, value) pairs of all headers in the builder.
    #[cfg(feature = "client")]
    pub(crate) fn headers(&self) -> impl Iterator<Item = (&str, &[u8])> {
        let buf = self.buf.as_ref();
        self.headers.iter().map(move |(name_range, value_range)| {
            // SAFETY: header names were written from &str sources (valid UTF-8).
            let name = unsafe { from_utf8_unchecked(&buf[name_range.clone()]) };
            let value = &buf[value_range.clone()];
            (name, value)
        })
    }
}

fn version_to_bytes(version: Version) -> &'static [u8] {
    version.as_str().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_basic_request_line() {
        let buf = rivio::alloc_io_buffer(128);
        let builder = RequestBuilder::new(buf, Method::Get, "/hello?q=1", Version::Http11);
        assert_eq!(builder.method(), &Method::Get);
        assert_eq!(builder.path_and_query(), "/hello?q=1");
    }

    #[test_log::test]
    fn test_headers_and_finalize() {
        let buf = rivio::alloc_io_buffer(128);
        let mut builder = RequestBuilder::new(buf, Method::Post, "/api", Version::Http11);
        builder.header("host", b"example.com");
        builder.header("content-type", b"application/json");

        assert!(builder.has_header("host"));
        assert!(builder.has_header("HOST"));
        assert!(!builder.has_header("accept"));

        let wire = builder.body(()).take_buffer().0;
        let s = std::str::from_utf8(wire.as_ref()).unwrap();
        assert!(s.starts_with("POST /api HTTP/1.1\r\n"));
        assert!(s.contains("host: example.com\r\n"));
        assert!(s.contains("content-type: application/json\r\n"));
        assert!(
            s.ends_with("\r\n"),
            "buffer should end with last header CRLF, not terminator"
        );
    }

    #[test_log::test]
    fn test_buffer_growth() {
        let buf = rivio::alloc_io_buffer(8); // tiny
        let mut builder = RequestBuilder::new(
            buf,
            Method::Get,
            "/a-long-path-that-exceeds-capacity",
            Version::Http11,
        );
        builder.header(
            "x-big",
            b"a-value-that-also-exceeds-initial-capacity-by-a-lot",
        );
        let wire = builder.body(()).take_buffer().0;
        let s = std::str::from_utf8(wire.as_ref()).unwrap();
        assert!(s.starts_with("GET /a-long-path-that-exceeds-capacity HTTP/1.1\r\n"));
        assert!(
            s.ends_with("\r\n"),
            "buffer should end with last header CRLF, not terminator"
        );
    }

    #[test_log::test]
    fn test_split_uri_absolute() {
        let (authority, path) = split_uri("http://example.com:8080/api/users?page=1");
        assert_eq!(authority, "http://example.com:8080");
        assert_eq!(path, "/api/users?page=1");
    }

    #[test_log::test]
    fn test_split_uri_relative() {
        let (authority, path) = split_uri("/api/users?page=1");
        assert_eq!(authority, "");
        assert_eq!(path, "/api/users?page=1");
    }

    #[test_log::test]
    fn test_split_uri_no_path() {
        let (authority, path) = split_uri("https://example.com");
        assert_eq!(authority, "https://example.com");
        assert_eq!(path, "/");
    }

    #[test_log::test]
    fn test_version_http2() {
        let buf = rivio::alloc_io_buffer(64);
        let builder = RequestBuilder::new(buf, Method::Get, "/", Version::H2);
        let wire = builder.body(()).take_buffer().0;
        let s = std::str::from_utf8(wire.as_ref()).unwrap();
        assert!(s.starts_with("GET / HTTP/2\r\n"));
    }
}
