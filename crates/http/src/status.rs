//! HTTP status code.
//!
//! [`StatusCode`] is a thin newtype over `u16` representing an HTTP response
//! status code. It provides constants for common status codes, predicate
//! methods for status class checks, and canonical reason phrase lookup.

use std::fmt;

/// Error returned when an invalid status code is provided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidStatusCode;

impl fmt::Display for InvalidStatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid HTTP status code")
    }
}

impl std::error::Error for InvalidStatusCode {}

/// An HTTP status code (`100`–`999`).
///
/// A lightweight `Copy` type that replaces `http::StatusCode` with no
/// external dependency. Stores the numeric code and a pre-computed 3-digit
/// ASCII string for efficient serialization.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct StatusCode(u16, [u8; 3]);

impl StatusCode {
    /// 100 Continue
    pub const CONTINUE: Self = Self::new_const(100);
    /// 101 Switching Protocols
    pub const SWITCHING_PROTOCOLS: Self = Self::new_const(101);
    /// 102 Processing
    pub const PROCESSING: Self = Self::new_const(102);
    /// 200 OK
    pub const OK: Self = Self::new_const(200);
    /// 201 Created
    pub const CREATED: Self = Self::new_const(201);
    /// 202 Accepted
    pub const ACCEPTED: Self = Self::new_const(202);
    /// 204 No Content
    pub const NO_CONTENT: Self = Self::new_const(204);
    /// 206 Partial Content
    pub const PARTIAL_CONTENT: Self = Self::new_const(206);
    /// 301 Moved Permanently
    pub const MOVED_PERMANENTLY: Self = Self::new_const(301);
    /// 302 Found
    pub const FOUND: Self = Self::new_const(302);
    /// 303 See Other
    pub const SEE_OTHER: Self = Self::new_const(303);
    /// 304 Not Modified
    pub const NOT_MODIFIED: Self = Self::new_const(304);
    /// 307 Temporary Redirect
    pub const TEMPORARY_REDIRECT: Self = Self::new_const(307);
    /// 308 Permanent Redirect
    pub const PERMANENT_REDIRECT: Self = Self::new_const(308);
    /// 400 Bad Request
    pub const BAD_REQUEST: Self = Self::new_const(400);
    /// 401 Unauthorized
    pub const UNAUTHORIZED: Self = Self::new_const(401);
    /// 403 Forbidden
    pub const FORBIDDEN: Self = Self::new_const(403);
    /// 404 Not Found
    pub const NOT_FOUND: Self = Self::new_const(404);
    /// 405 Method Not Allowed
    pub const METHOD_NOT_ALLOWED: Self = Self::new_const(405);
    /// 408 Request Timeout
    pub const REQUEST_TIMEOUT: Self = Self::new_const(408);
    /// 413 Payload Too Large
    pub const PAYLOAD_TOO_LARGE: Self = Self::new_const(413);
    /// 417 Expectation Failed
    pub const EXPECTATION_FAILED: Self = Self::new_const(417);
    /// 418 I'm a Teapot
    pub const IM_A_TEAPOT: Self = Self::new_const(418);
    /// 426 Upgrade Required
    pub const UPGRADE_REQUIRED: Self = Self::new_const(426);
    /// 429 Too Many Requests
    pub const TOO_MANY_REQUESTS: Self = Self::new_const(429);
    /// 500 Internal Server Error
    pub const INTERNAL_SERVER_ERROR: Self = Self::new_const(500);
    /// 501 Not Implemented
    pub const NOT_IMPLEMENTED: Self = Self::new_const(501);
    /// 502 Bad Gateway
    pub const BAD_GATEWAY: Self = Self::new_const(502);
    /// 503 Service Unavailable
    pub const SERVICE_UNAVAILABLE: Self = Self::new_const(503);
    /// 504 Gateway Timeout
    pub const GATEWAY_TIMEOUT: Self = Self::new_const(504);

    /// Const helper to build a `StatusCode` with its ASCII digits at compile time.
    #[allow(clippy::cast_possible_truncation)] // code is 100–999; code/100 fits in u8
    const fn new_const(code: u16) -> Self {
        let d0 = (code / 100) as u8 + b'0';
        let d1 = ((code / 10) % 10) as u8 + b'0';
        let d2 = (code % 10) as u8 + b'0';
        Self(code, [d0, d1, d2])
    }

    /// Creates a `StatusCode` from a `u16`.
    ///
    /// Valid range is 100–999 (inclusive). Values outside this range return
    /// an error.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidStatusCode`] if `code` is not in `100..=999`.
    pub fn from_u16(code: u16) -> Result<Self, InvalidStatusCode> {
        if (100..=999).contains(&code) {
            Ok(Self::new_const(code))
        } else {
            Err(InvalidStatusCode)
        }
    }

    /// Returns the status code as a `u16`.
    #[inline]
    #[must_use]
    pub fn as_u16(self) -> u16 {
        self.0
    }

    /// Returns the 3-digit ASCII representation.
    #[inline]
    #[must_use]
    pub fn as_str(&self) -> &str {
        // SAFETY: digits are always ASCII (b'0'..=b'9').
        unsafe { std::str::from_utf8_unchecked(&self.1) }
    }

    /// Returns the canonical reason phrase for well-known status codes.
    #[must_use]
    pub fn canonical_reason(self) -> Option<&'static str> {
        Some(match self.0 {
            100 => "Continue",
            101 => "Switching Protocols",
            102 => "Processing",
            200 => "OK",
            201 => "Created",
            202 => "Accepted",
            203 => "Non-Authoritative Information",
            204 => "No Content",
            205 => "Reset Content",
            206 => "Partial Content",
            300 => "Multiple Choices",
            301 => "Moved Permanently",
            302 => "Found",
            303 => "See Other",
            304 => "Not Modified",
            307 => "Temporary Redirect",
            308 => "Permanent Redirect",
            400 => "Bad Request",
            401 => "Unauthorized",
            403 => "Forbidden",
            404 => "Not Found",
            405 => "Method Not Allowed",
            406 => "Not Acceptable",
            408 => "Request Timeout",
            409 => "Conflict",
            410 => "Gone",
            411 => "Length Required",
            413 => "Payload Too Large",
            415 => "Unsupported Media Type",
            417 => "Expectation Failed",
            418 => "I'm a Teapot",
            422 => "Unprocessable Entity",
            426 => "Upgrade Required",
            429 => "Too Many Requests",
            431 => "Request Header Fields Too Large",
            500 => "Internal Server Error",
            501 => "Not Implemented",
            502 => "Bad Gateway",
            503 => "Service Unavailable",
            504 => "Gateway Timeout",
            505 => "HTTP Version Not Supported",
            _ => return None,
        })
    }

    /// Returns `true` if the status code is in the 1xx (Informational) range.
    #[inline]
    #[must_use]
    pub fn is_informational(self) -> bool {
        (100..200).contains(&self.0)
    }

    /// Returns `true` if the status code is in the 2xx (Success) range.
    #[inline]
    #[must_use]
    pub fn is_success(self) -> bool {
        (200..300).contains(&self.0)
    }

    /// Returns `true` if the status code is in the 3xx (Redirection) range.
    #[inline]
    #[must_use]
    pub fn is_redirection(self) -> bool {
        (300..400).contains(&self.0)
    }

    /// Returns `true` if the status code is in the 4xx (Client Error) range.
    #[inline]
    #[must_use]
    pub fn is_client_error(self) -> bool {
        (400..500).contains(&self.0)
    }

    /// Returns `true` if the status code is in the 5xx (Server Error) range.
    #[inline]
    #[must_use]
    pub fn is_server_error(self) -> bool {
        (500..600).contains(&self.0)
    }
}

impl fmt::Debug for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StatusCode({})", self.0)
    }
}

impl fmt::Display for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl PartialEq<u16> for StatusCode {
    #[inline]
    fn eq(&self, other: &u16) -> bool {
        self.0 == *other
    }
}

impl PartialEq<StatusCode> for u16 {
    #[inline]
    fn eq(&self, other: &StatusCode) -> bool {
        *self == other.0
    }
}

impl From<StatusCode> for u16 {
    #[inline]
    fn from(code: StatusCode) -> Self {
        code.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_from_u16_valid() {
        assert_eq!(StatusCode::from_u16(200).unwrap(), StatusCode::OK);
        assert_eq!(StatusCode::from_u16(100).unwrap(), StatusCode::CONTINUE);
        assert_eq!(StatusCode::from_u16(999).unwrap().as_u16(), 999);
    }

    #[test_log::test]
    fn test_from_u16_invalid() {
        assert!(StatusCode::from_u16(0).is_err());
        assert!(StatusCode::from_u16(99).is_err());
        assert!(StatusCode::from_u16(1000).is_err());
    }

    #[test_log::test]
    fn test_as_str() {
        assert_eq!(StatusCode::OK.as_str(), "200");
        assert_eq!(StatusCode::NOT_FOUND.as_str(), "404");
        assert_eq!(StatusCode::CONTINUE.as_str(), "100");
        assert_eq!(StatusCode::from_u16(999).unwrap().as_str(), "999");
    }

    #[test_log::test]
    fn test_canonical_reason() {
        assert_eq!(StatusCode::OK.canonical_reason(), Some("OK"));
        assert_eq!(StatusCode::NOT_FOUND.canonical_reason(), Some("Not Found"));
        assert_eq!(
            StatusCode::INTERNAL_SERVER_ERROR.canonical_reason(),
            Some("Internal Server Error")
        );
        assert_eq!(StatusCode::from_u16(600).unwrap().canonical_reason(), None);
    }

    #[test_log::test]
    fn test_predicates() {
        assert!(StatusCode::CONTINUE.is_informational());
        assert!(!StatusCode::CONTINUE.is_success());

        assert!(StatusCode::OK.is_success());
        assert!(!StatusCode::OK.is_redirection());

        assert!(StatusCode::MOVED_PERMANENTLY.is_redirection());
        assert!(StatusCode::NOT_FOUND.is_client_error());
        assert!(StatusCode::INTERNAL_SERVER_ERROR.is_server_error());
    }

    #[test_log::test]
    fn test_display() {
        assert_eq!(format!("{}", StatusCode::OK), "200");
        assert_eq!(format!("{}", StatusCode::NOT_FOUND), "404");
    }

    #[test_log::test]
    fn test_partial_eq_u16() {
        assert_eq!(StatusCode::OK, 200);
        assert_eq!(200, StatusCode::OK);
        assert_ne!(StatusCode::OK, 404);
    }

    #[test_log::test]
    fn test_copy_clone() {
        let a = StatusCode::OK;
        let b = a;
        assert_eq!(a, b);
    }
}
