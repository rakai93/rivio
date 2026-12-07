//! HTTP/1.1 response codec: parsing.

#[cfg(feature = "client")]
use std::mem::MaybeUninit;

#[cfg(feature = "client")]
use rivio::memory::io_view::IoBufferView;

#[cfg(feature = "client")]
use crate::response::IncomingResponse;
#[cfg(feature = "client")]
use crate::status::StatusCode;
#[cfg(feature = "client")]
use crate::version::Version;

#[cfg(feature = "client")]
use super::ParseError;

/// Parses HTTP/1.1 response headers from an [`IoBufferView`].
///
/// `max_headers` limits the number of headers accepted. Responses with more
/// headers than this limit cause a [`ParseError::TooManyHeaders`] error.
///
/// Returns `Ok(None)` if the headers are incomplete (need more data).
///
/// On success, returns the parsed response (without body) and the total
/// number of bytes consumed by the headers (including `\r\n\r\n`).
/// The response stores byte ranges into the buffer — no per-header
/// allocations occur.
///
/// # Errors
///
/// Returns a [`ParseError`] if the response is malformed or exceeds limits.
#[cfg(feature = "client")]
pub fn parse_response(
    buf: IoBufferView,
    max_headers: usize,
) -> Result<Option<(IncomingResponse<()>, usize)>, ParseError> {
    const MAX_SUPPORTED: usize = 256;
    let num_headers = max_headers.min(MAX_SUPPORTED);

    let mut raw_headers: [MaybeUninit<httparse::Header<'_>>; MAX_SUPPORTED] =
        [const { MaybeUninit::uninit() }; MAX_SUPPORTED];
    let mut response = httparse::Response::new(&mut []);

    let data = buf.as_ref();
    let base = data.as_ptr() as usize;

    let header_len = match httparse::ParserConfig::default().parse_response_with_uninit_headers(
        &mut response,
        data,
        &mut raw_headers[..num_headers],
    ) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(httparse::Error::TooManyHeaders) => return Err(ParseError::TooManyHeaders),
        Err(_) => return Err(ParseError::MalformedHeaders),
    };

    let status = StatusCode::from_u16(response.code.unwrap_or(200))
        .map_err(|_| ParseError::InvalidStatus)?;

    let version = match response.version {
        Some(0) => Version::Http10,
        _ => Version::Http11,
    };

    let mut headers = Vec::with_capacity(response.headers.len());
    for h in response.headers.iter() {
        let name_start = h.name.as_ptr() as usize - base;
        let value_start = h.value.as_ptr() as usize - base;
        headers.push((
            name_start..name_start + h.name.len(),
            value_start..value_start + h.value.len(),
        ));
    }

    let resp = IncomingResponse::from_raw(buf, status, version, headers, ());
    Ok(Some((resp, header_len)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "client")]
    use rivio::memory::io::IoBuffer;

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_parse_complete_response() {
        let buf = IoBuffer::copy_from_slice(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nhello")
            .freeze();
        let (response, header_len) = parse_response(buf, 128).unwrap().unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.version(), Version::Http11);
        assert_eq!(
            response.headers().get("content-length"),
            Some(b"5".as_slice())
        );
        assert_eq!(header_len, 38);
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_parse_incomplete_response_returns_none() {
        let buf = IoBuffer::copy_from_slice(b"HTTP/1.1 200 OK\r\ncontent-len").freeze();
        assert!(
            parse_response(buf, 128).unwrap().is_none(),
            "incomplete headers must return None"
        );
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_parse_malformed_response_returns_error() {
        let buf = IoBuffer::copy_from_slice(b"NOT_HTTP\r\n\r\n").freeze();
        assert!(
            parse_response(buf, 128).is_err(),
            "malformed response must return error"
        );
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_parse_http10_response() {
        let buf = IoBuffer::copy_from_slice(b"HTTP/1.0 404 Not Found\r\n\r\n").freeze();
        let (response, _) = parse_response(buf, 128).unwrap().unwrap();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(response.version(), Version::Http10);
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_parse_duplicate_headers() {
        let buf = IoBuffer::copy_from_slice(
            b"HTTP/1.1 200 OK\r\nset-cookie: a=1\r\nset-cookie: b=2\r\n\r\n",
        )
        .freeze();
        let (response, _) = parse_response(buf, 128).unwrap().unwrap();

        let cookies: Vec<_> = response.headers().get_all("set-cookie").collect();
        assert_eq!(cookies.len(), 2, "duplicate headers must be preserved");
    }

    #[cfg(feature = "client")]
    #[test_log::test]
    fn test_parse_too_many_headers() {
        let buf =
            IoBuffer::copy_from_slice(b"HTTP/1.1 200 OK\r\na: 1\r\nb: 2\r\nc: 3\r\n\r\n").freeze();
        assert!(
            matches!(parse_response(buf, 2), Err(ParseError::TooManyHeaders)),
            "exceeding max_headers must return TooManyHeaders"
        );
    }
}
