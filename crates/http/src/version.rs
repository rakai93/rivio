//! HTTP protocol version.
//!
//! [`Version`] is a lightweight `Copy` enum for the HTTP versions
//! supported by this crate: HTTP/1.0, HTTP/1.1, and HTTP/2.

use std::fmt;

/// HTTP protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Version {
    /// HTTP/1.0
    Http10,
    /// HTTP/1.1
    Http11,
    /// HTTP/2
    H2,
}

impl Version {
    /// Returns the version as a byte string suitable for the HTTP/1.x request/status line.
    #[inline]
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http10 => "HTTP/1.0",
            Self::Http11 => "HTTP/1.1",
            Self::H2 => "HTTP/2",
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_as_str() {
        assert_eq!(Version::Http10.as_str(), "HTTP/1.0");
        assert_eq!(Version::Http11.as_str(), "HTTP/1.1");
        assert_eq!(Version::H2.as_str(), "HTTP/2");
    }

    #[test_log::test]
    fn test_display() {
        assert_eq!(format!("{}", Version::Http11), "HTTP/1.1");
    }

    #[test_log::test]
    fn test_copy_eq() {
        let a = Version::H2;
        let b = a;
        assert_eq!(a, b);
        assert_ne!(Version::Http10, Version::Http11);
    }
}
