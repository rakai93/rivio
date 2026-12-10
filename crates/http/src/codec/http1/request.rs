//! HTTP/1.1 request codec: parsing.

#[cfg(feature = "server")]
use std::mem::MaybeUninit;

#[cfg(feature = "server")]
use rivio::memory::io_view::IoBufferView;

#[cfg(feature = "server")]
use crate::method::Method;
#[cfg(feature = "server")]
use crate::request::IncomingRequest;
#[cfg(feature = "server")]
use crate::version::Version;

#[cfg(feature = "server")]
use super::ParseError;

/// Parses HTTP/1.1 request headers from an [`IoBufferView`].
///
/// `max_headers` limits the number of headers accepted. Requests with more
/// headers than this limit cause a [`ParseError::TooManyHeaders`] error.
///
/// Returns `Ok(None)` if the headers are incomplete (need more data).
///
/// On success, returns the parsed request (without body) and the total
/// number of bytes consumed by the headers (including the trailing `\r\n\r\n`).
/// The request stores byte ranges into the buffer — no allocations occur for
/// URI or header data.
///
/// # Errors
///
/// Returns a [`ParseError`] if the request is malformed or exceeds limits.
#[cfg(feature = "server")]
pub fn parse_request(
    buf: IoBufferView,
    max_headers: usize,
) -> Result<Option<(IncomingRequest<()>, usize)>, ParseError> {
    const MAX_SUPPORTED: usize = 256;
    let num_headers = max_headers.min(MAX_SUPPORTED);

    let mut raw_headers: [MaybeUninit<httparse::Header<'_>>; MAX_SUPPORTED] =
        [const { MaybeUninit::uninit() }; MAX_SUPPORTED];
    let mut request = httparse::Request::new(&mut []);

    let data = buf.as_ref();
    let base = data.as_ptr() as usize;

    let header_len = match request.parse_with_uninit_headers(data, &mut raw_headers[..num_headers])
    {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(httparse::Error::TooManyHeaders) => return Err(ParseError::TooManyHeaders),
        Err(_) => return Err(ParseError::MalformedHeaders),
    };

    let method = Method::from_bytes(request.method.unwrap_or("GET").as_bytes())
        .map_err(|_| ParseError::MalformedHeaders)?;

    let version = match request.version {
        Some(0) => Version::Http10,
        _ => Version::Http11,
    };

    let path = request.path.ok_or(ParseError::MalformedHeaders)?;
    let uri_start = path.as_ptr() as usize - base;
    let uri = uri_start..uri_start + path.len();

    let mut headers = Vec::with_capacity(request.headers.len());
    for h in request.headers.iter() {
        let name_start = h.name.as_ptr() as usize - base;
        let value_start = h.value.as_ptr() as usize - base;
        headers.push((
            name_start..name_start + h.name.len(),
            value_start..value_start + h.value.len(),
        ));
    }

    let req = IncomingRequest::new(buf, method, uri, version, headers, ());
    Ok(Some((req, header_len)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "server")]
    use rivio::memory::io::IoBuffer;

    #[cfg(feature = "server")]
    #[test_log::test]
    fn test_parse_complete_get_request() {
        let raw = b"GET /path?q=1 HTTP/1.1\r\nhost: example.com\r\n\r\n";
        let buf = IoBuffer::copy_from_slice(raw).freeze();
        let (req, header_len) = parse_request(buf, 128).unwrap().unwrap();

        assert_eq!(req.method(), &Method::Get, "method must be GET");
        assert_eq!(req.uri().path(), "/path", "path must strip query");
        assert_eq!(&*req.uri(), "/path?q=1", "full URI must preserve query");
        assert_eq!(req.version(), Version::Http11, "version must be HTTP/1.1");
        assert_eq!(
            req.headers().get("host"),
            Some(b"example.com".as_slice()),
            "host header must be parsed"
        );
        assert_eq!(
            header_len,
            raw.len(),
            "header_len must equal total input length"
        );
    }

    #[cfg(feature = "server")]
    #[test_log::test]
    fn test_parse_post_request() {
        let raw = b"POST /submit HTTP/1.1\r\ncontent-length: 5\r\n\r\nhello";
        let buf = IoBuffer::copy_from_slice(raw).freeze();
        let (req, header_len) = parse_request(buf, 128).unwrap().unwrap();

        assert_eq!(req.method(), &Method::Post, "method must be POST");
        assert_eq!(req.uri().path(), "/submit", "URI must be /submit");
        assert_eq!(
            req.headers().get("content-length"),
            Some(b"5".as_slice()),
            "content-length must be parsed"
        );
        assert_eq!(header_len, 44, "header_len must not include body bytes");
    }

    #[cfg(feature = "server")]
    #[test_log::test]
    fn test_parse_incomplete_returns_none() {
        let raw = b"GET /path HTTP/1.1\r\nhost: exa";
        let buf = IoBuffer::copy_from_slice(raw).freeze();
        assert!(
            parse_request(buf, 128).unwrap().is_none(),
            "incomplete headers must return None"
        );
    }

    #[cfg(feature = "server")]
    #[test_log::test]
    fn test_parse_too_many_headers() {
        let raw = b"GET / HTTP/1.1\r\na: 1\r\nb: 2\r\nc: 3\r\n\r\n";
        let buf = IoBuffer::copy_from_slice(raw).freeze();
        assert!(
            matches!(parse_request(buf, 2), Err(ParseError::TooManyHeaders)),
            "exceeding max_headers must return TooManyHeaders"
        );
    }

    #[cfg(feature = "server")]
    #[test_log::test]
    fn test_parse_http10_request() {
        let raw = b"GET / HTTP/1.0\r\n\r\n";
        let buf = IoBuffer::copy_from_slice(raw).freeze();
        let (req, _) = parse_request(buf, 128).unwrap().unwrap();
        assert_eq!(
            req.version(),
            Version::Http10,
            "HTTP/1.0 version must be parsed"
        );
    }
}
