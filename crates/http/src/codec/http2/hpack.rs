//! HPACK header compression for HTTP/2 (RFC 7541).
//!
//! Provides an [`HpackDecoder`] for decoding header blocks directly into
//! zero-copy buffer representations, and free functions for encoding headers
//! via [`loona_hpack::Encoder`] into an [`IoBuffer`].
//!
//! The encoder struct (`HpackEncoder`) has been removed — callers use
//! `loona_hpack::Encoder` directly with the encode helpers in
//! [`super::write_queue`].

use std::ops::Range;

use bytes::{Buf, BufMut};
use loona_hpack::Decoder;
use rivio::memory::io::IoBuffer;

use crate::method::Method;
use crate::status::StatusCode;

/// Returns `true` if `name` is a connection-specific header forbidden in HTTP/2
/// (RFC 9113 §8.2.2). The `te` header is allowed only with value `"trailers"`.
pub(crate) fn is_connection_specific(name: &[u8], value: &[u8]) -> bool {
    matches!(
        name,
        b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding" | b"upgrade"
    ) || (name == b"te" && !value.eq_ignore_ascii_case(b"trailers"))
}

/// Result of decoding an HPACK request header block directly into a buffer.
///
/// All header data lives in `buffer` as packed bytes; `uri`, `authority`, and
/// `headers` are byte ranges into that buffer. This enables zero-copy
/// construction of [`Request`](crate::request::Request) without intermediate
/// `HeaderMap` allocation.
pub(crate) struct DecodedRequestHead {
    pub buffer: IoBuffer,
    pub method: Method,
    pub uri: Range<usize>,
    pub authority: Option<Range<usize>>,
    pub headers: Vec<(Range<usize>, Range<usize>)>,
}

/// Result of decoding an HPACK response header block directly into a buffer.
///
/// All header data lives in `buffer` as packed bytes; `headers` are byte
/// ranges into that buffer. Enables zero-copy construction of
/// [`Response`](crate::response::Response).
pub(crate) struct DecodedResponseHead {
    pub buffer: IoBuffer,
    pub status: StatusCode,
    pub headers: Vec<(Range<usize>, Range<usize>)>,
}

/// HPACK decoder.
///
/// Decodes header blocks from HEADERS frame payloads, producing
/// direct buffer representations ([`DecodedRequestHead`], [`DecodedResponseHead`]).
pub struct HpackDecoder {
    inner: Decoder<'static>,
    /// Adaptive capacity hint: tracks the header count from the previous
    /// decode to pre-size the next allocation and avoid `Vec::push` growth.
    last_header_count: usize,
}

impl std::fmt::Debug for HpackDecoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HpackDecoder").finish_non_exhaustive()
    }
}

impl HpackDecoder {
    /// Creates a new decoder with the default dynamic table size.
    pub fn new() -> Self {
        Self {
            inner: Decoder::new(),
            last_header_count: 0,
        }
    }

    /// Decodes a request header block directly into a buffer with byte ranges.
    ///
    /// Pseudo-headers (`:method`, `:path`, `:authority`) are extracted and
    /// stored as typed fields or ranges. Regular headers are packed contiguously
    /// into the buffer with their byte ranges tracked.
    ///
    /// # Errors
    ///
    /// Returns [`HpackError`] if the block is malformed or missing required
    /// pseudo-headers.
    pub(crate) fn decode_request_direct(
        &mut self,
        block: &[u8],
    ) -> Result<DecodedRequestHead, HpackError> {
        let mut method: Option<Method> = None;
        let mut path_range: Option<Range<usize>> = None;
        let mut authority_range: Option<Range<usize>> = None;
        let mut headers: Vec<(Range<usize>, Range<usize>)> =
            Vec::with_capacity(self.last_header_count.max(8));
        let mut has_connection_header = false;

        // IoBuffer with writer() grows as needed — no upfront size estimation required.
        let mut buf = rivio::alloc_io_buffer(block.len().saturating_mul(3).max(64) + 4);

        self.inner
            .decode_with_cb(block, |name, value| {
                if name.starts_with(b":") {
                    match &*name {
                        b":method" => {
                            method = Method::from_bytes(&value).ok();
                        }
                        b":path" => {
                            let start = buf.remaining();
                            buf.buf_writer().put_slice(&value);
                            path_range = Some(start..buf.remaining());
                        }
                        b":authority" => {
                            let start = buf.remaining();
                            buf.buf_writer().put_slice(&value);
                            authority_range = Some(start..buf.remaining());
                        }
                        // :scheme is implicit (derived from connection TLS state)
                        // and unknown pseudo-headers are silently dropped per
                        // RFC 9113 8.3.
                        _ => {}
                    }
                } else if is_connection_specific(&name, &value) {
                    has_connection_header = true;
                } else {
                    let name_start = buf.remaining();
                    buf.buf_writer().put_slice(&name);
                    let name_end = buf.remaining();

                    let value_start = buf.remaining();
                    buf.buf_writer().put_slice(&value);
                    let value_end = buf.remaining();

                    headers.push((name_start..name_end, value_start..value_end));
                }
            })
            .map_err(|_| HpackError::Decode)?;

        if has_connection_header {
            return Err(HpackError::ConnectionSpecificHeader);
        }

        let method = method.ok_or(HpackError::MissingMethod)?;
        let uri = path_range.ok_or(HpackError::MissingPath)?;

        self.last_header_count = headers.len();
        Ok(DecodedRequestHead {
            buffer: buf,
            method,
            uri,
            authority: authority_range,
            headers,
        })
    }

    /// Decodes a response header block directly into a buffer with byte ranges.
    ///
    /// The `:status` pseudo-header is extracted as a [`StatusCode`]. Regular
    /// headers are packed contiguously into the buffer.
    ///
    /// # Errors
    ///
    /// Returns [`HpackError`] if the block is malformed or missing the required
    /// `:status` pseudo-header.
    pub(crate) fn decode_response_direct(
        &mut self,
        block: &[u8],
    ) -> Result<DecodedResponseHead, HpackError> {
        let mut status: Option<StatusCode> = None;
        let mut headers: Vec<(Range<usize>, Range<usize>)> =
            Vec::with_capacity(self.last_header_count.max(8));
        let mut has_connection_header = false;

        let mut buf = rivio::alloc_io_buffer(block.len().saturating_mul(3).max(64) + 4);

        self.inner
            .decode_with_cb(block, |name, value| {
                if name.starts_with(b":") {
                    if &*name == b":status"
                        && let Ok(s) = std::str::from_utf8(&value)
                        && let Ok(code) = s.parse::<u16>()
                    {
                        status = StatusCode::from_u16(code).ok();
                    }
                } else if is_connection_specific(&name, &value) {
                    has_connection_header = true;
                } else {
                    let name_start = buf.remaining();
                    buf.buf_writer().put_slice(&name);
                    let name_end = buf.remaining();

                    let value_start = buf.remaining();
                    buf.buf_writer().put_slice(&value);
                    let value_end = buf.remaining();

                    headers.push((name_start..name_end, value_start..value_end));
                }
            })
            .map_err(|_| HpackError::Decode)?;

        if has_connection_header {
            return Err(HpackError::ConnectionSpecificHeader);
        }

        let status = status.ok_or(HpackError::MissingStatus)?;
        self.last_header_count = headers.len();
        Ok(DecodedResponseHead {
            buffer: buf,
            status,
            headers,
        })
    }
}

impl Default for HpackDecoder {
    fn default() -> Self {
        Self::new()
    }
}

/// Errors during HPACK encoding/decoding.
#[derive(Debug, thiserror::Error)]
pub enum HpackError {
    /// The header block could not be decoded.
    #[error("HPACK decode error")]
    Decode,
    /// Response is missing the required `:status` pseudo-header.
    #[error("missing :status pseudo-header")]
    MissingStatus,
    /// Request is missing the required `:method` pseudo-header.
    #[error("missing :method pseudo-header")]
    MissingMethod,
    /// Request is missing the required `:path` pseudo-header.
    #[error("missing :path pseudo-header")]
    MissingPath,
    /// Message contains a connection-specific header (forbidden by RFC 9113 §8.2.2).
    #[error("connection-specific header in HTTP/2 message")]
    ConnectionSpecificHeader,
}

#[cfg(test)]
mod tests {
    use loona_hpack::Encoder;

    use super::*;
    use crate::headers::Headers;

    /// Helper: raw-encode headers into a `Vec` using `loona_hpack` directly.
    fn encode_raw(encoder: &mut Encoder<'static>, headers: &[(&[u8], &[u8])]) -> Vec<u8> {
        let mut out = Vec::new();
        encoder
            .encode_into(headers.iter().copied(), &mut out)
            .unwrap();
        out
    }

    #[test_log::test]
    fn test_decode_request_direct_basic() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":scheme", b"https"),
                (b":authority", b"example.com"),
                (b":path", b"/index.html"),
                (b"accept", b"text/html"),
            ],
        );

        let head = decoder.decode_request_direct(&block).unwrap();
        assert_eq!(head.method, Method::Get);

        let buf = head.buffer.as_ref();
        let path = std::str::from_utf8(&buf[head.uri.clone()]).unwrap();
        assert_eq!(path, "/index.html");

        let authority = head.authority.as_ref().unwrap();
        let auth_str = std::str::from_utf8(&buf[authority.clone()]).unwrap();
        assert_eq!(auth_str, "example.com");

        let headers = Headers::new(buf, &head.headers);
        assert_eq!(headers.get("accept"), Some(b"text/html".as_slice()));
    }

    #[test_log::test]
    fn test_decode_response_direct_basic() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":status", b"200"),
                (b"content-type", b"text/plain"),
                (b"content-length", b"5"),
            ],
        );

        let head = decoder.decode_response_direct(&block).unwrap();
        assert_eq!(head.status, StatusCode::OK);

        let headers = Headers::new(head.buffer.as_ref(), &head.headers);
        assert_eq!(headers.get("content-type"), Some(b"text/plain".as_slice()));
        assert_eq!(headers.get("content-length"), Some(b"5".as_slice()));
    }

    #[test_log::test]
    fn test_decode_request_direct_missing_method() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(&mut encoder, &[(b":path", b"/")]);
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::MissingMethod)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_missing_path() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(&mut encoder, &[(b":method", b"GET")]);
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::MissingPath)
        ));
    }

    #[test_log::test]
    fn test_decode_response_direct_missing_status() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(&mut encoder, &[(b"content-type", b"text/plain")]);
        assert!(matches!(
            decoder.decode_response_direct(&block),
            Err(HpackError::MissingStatus)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_rejects_connection_header() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":path", b"/"),
                (b"connection", b"close"),
            ],
        );
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_rejects_keep_alive() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":path", b"/"),
                (b"keep-alive", b"timeout=5"),
            ],
        );
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_rejects_transfer_encoding() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":path", b"/"),
                (b"transfer-encoding", b"chunked"),
            ],
        );
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_rejects_upgrade() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":path", b"/"),
                (b"upgrade", b"websocket"),
            ],
        );
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_rejects_te_non_trailers() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[(b":method", b"GET"), (b":path", b"/"), (b"te", b"gzip")],
        );
        assert!(matches!(
            decoder.decode_request_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_decode_request_direct_allows_te_trailers() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[(b":method", b"GET"), (b":path", b"/"), (b"te", b"trailers")],
        );
        let head = decoder.decode_request_direct(&block).unwrap();
        assert_eq!(head.method, Method::Get);

        let headers = Headers::new(head.buffer.as_ref(), &head.headers);
        assert_eq!(headers.get("te"), Some(b"trailers".as_slice()));
    }

    #[test_log::test]
    fn test_decode_response_direct_rejects_transfer_encoding() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[(b":status", b"200"), (b"transfer-encoding", b"chunked")],
        );
        assert!(matches!(
            decoder.decode_response_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_decode_response_direct_rejects_connection() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[(b":status", b"200"), (b"connection", b"keep-alive")],
        );
        assert!(matches!(
            decoder.decode_response_direct(&block),
            Err(HpackError::ConnectionSpecificHeader)
        ));
    }

    #[test_log::test]
    fn test_dynamic_table_state_persists() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block1 = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":scheme", b"https"),
                (b":authority", b"example.com"),
                (b":path", b"/page1"),
            ],
        );
        let first_len = block1.len();
        decoder.decode_request_direct(&block1).unwrap();

        // Second encode of similar headers should be smaller (table refs).
        let block2 = encode_raw(
            &mut encoder,
            &[
                (b":method", b"GET"),
                (b":scheme", b"https"),
                (b":authority", b"example.com"),
                (b":path", b"/page2"),
            ],
        );
        let second_len = block2.len();

        assert!(
            second_len <= first_len,
            "second encoding ({second_len}) should be <= first ({first_len})"
        );

        let head = decoder.decode_request_direct(&block2).unwrap();
        let path = std::str::from_utf8(&head.buffer.as_ref()[head.uri.clone()]).unwrap();
        assert_eq!(path, "/page2");
    }

    #[test_log::test]
    fn test_decode_request_direct_no_authority() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":method", b"POST"),
                (b":path", b"/api"),
                (b"host", b"example.com"),
            ],
        );
        let head = decoder.decode_request_direct(&block).unwrap();
        assert_eq!(head.method, Method::Post);
        assert!(head.authority.is_none());

        let headers = Headers::new(head.buffer.as_ref(), &head.headers);
        assert_eq!(headers.get("host"), Some(b"example.com".as_slice()));
    }

    #[test_log::test]
    fn test_decode_response_direct_multiple_headers() {
        let mut encoder = Encoder::new();
        let mut decoder = HpackDecoder::new();

        let block = encode_raw(
            &mut encoder,
            &[
                (b":status", b"201"),
                (b"content-type", b"application/json"),
                (b"x-request-id", b"abc123"),
                (b"cache-control", b"no-cache"),
            ],
        );
        let head = decoder.decode_response_direct(&block).unwrap();
        assert_eq!(head.status, StatusCode::CREATED);
        assert_eq!(head.headers.len(), 3);

        let headers = Headers::new(head.buffer.as_ref(), &head.headers);
        assert_eq!(
            headers.get("content-type"),
            Some(b"application/json".as_slice())
        );
        assert_eq!(headers.get("x-request-id"), Some(b"abc123".as_slice()));
        assert_eq!(headers.get("cache-control"), Some(b"no-cache".as_slice()));
    }
}
