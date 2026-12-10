//! HTTP request method.
//!
//! [`Method`] is a lightweight `Copy` enum representing the standard HTTP
//! request methods defined in RFC 9110.

use std::fmt;

/// Error returned when an unrecognized method is provided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidMethod;

impl fmt::Display for InvalidMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid HTTP method")
    }
}

impl std::error::Error for InvalidMethod {}

/// An HTTP request method.
///
/// This enum covers the nine standard methods defined by RFC 9110.
/// Non-standard or extension methods are not supported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Method {
    /// GET
    Get,
    /// HEAD
    Head,
    /// POST
    Post,
    /// PUT
    Put,
    /// DELETE
    Delete,
    /// CONNECT
    Connect,
    /// OPTIONS
    Options,
    /// TRACE
    Trace,
    /// PATCH
    Patch,
}

impl Method {
    /// Returns the method as an uppercase ASCII string.
    #[inline]
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Delete => "DELETE",
            Self::Connect => "CONNECT",
            Self::Options => "OPTIONS",
            Self::Trace => "TRACE",
            Self::Patch => "PATCH",
        }
    }

    /// Parses a method from a byte slice.
    ///
    /// Method tokens are case-sensitive per RFC 9110 §9.1.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidMethod`] if the bytes do not match a known method.
    pub fn from_bytes(b: &[u8]) -> Result<Self, InvalidMethod> {
        match b {
            b"GET" => Ok(Self::Get),
            b"HEAD" => Ok(Self::Head),
            b"POST" => Ok(Self::Post),
            b"PUT" => Ok(Self::Put),
            b"DELETE" => Ok(Self::Delete),
            b"CONNECT" => Ok(Self::Connect),
            b"OPTIONS" => Ok(Self::Options),
            b"TRACE" => Ok(Self::Trace),
            b"PATCH" => Ok(Self::Patch),
            _ => Err(InvalidMethod),
        }
    }
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_as_str() {
        assert_eq!(Method::Get.as_str(), "GET");
        assert_eq!(Method::Post.as_str(), "POST");
        assert_eq!(Method::Delete.as_str(), "DELETE");
        assert_eq!(Method::Patch.as_str(), "PATCH");
    }

    #[test_log::test]
    fn test_from_bytes_valid() {
        assert_eq!(Method::from_bytes(b"GET"), Ok(Method::Get));
        assert_eq!(Method::from_bytes(b"HEAD"), Ok(Method::Head));
        assert_eq!(Method::from_bytes(b"POST"), Ok(Method::Post));
        assert_eq!(Method::from_bytes(b"PUT"), Ok(Method::Put));
        assert_eq!(Method::from_bytes(b"DELETE"), Ok(Method::Delete));
        assert_eq!(Method::from_bytes(b"CONNECT"), Ok(Method::Connect));
        assert_eq!(Method::from_bytes(b"OPTIONS"), Ok(Method::Options));
        assert_eq!(Method::from_bytes(b"TRACE"), Ok(Method::Trace));
        assert_eq!(Method::from_bytes(b"PATCH"), Ok(Method::Patch));
    }

    #[test_log::test]
    fn test_from_bytes_invalid() {
        assert!(Method::from_bytes(b"UNKNOWN").is_err());
        assert!(Method::from_bytes(b"get").is_err()); // case-sensitive
        assert!(Method::from_bytes(b"").is_err());
    }

    #[test_log::test]
    fn test_display() {
        assert_eq!(format!("{}", Method::Get), "GET");
        assert_eq!(format!("{}", Method::Options), "OPTIONS");
    }

    #[test_log::test]
    fn test_copy_eq() {
        let a = Method::Post;
        let b = a;
        assert_eq!(a, b);
        assert_ne!(Method::Get, Method::Head);
    }
}
