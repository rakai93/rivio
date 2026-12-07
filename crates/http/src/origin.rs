//! Connection target (scheme + host + port) for HTTP client operations.
//!
//! [`Origin`] represents the "origin" of an HTTP connection: the scheme,
//! host, and port extracted from an absolute URI. It does NOT store the
//! request path — that lives separately in the [`Request`](crate::request::Request) buffer.

use std::fmt;
use std::ops::Range;
use std::str::FromStr;

/// A parsed connection target (scheme + host + port).
///
/// Stores the raw `scheme://host[:port]` string and indexes into it for
/// zero-copy access to the host. The port is resolved at parse time
/// (defaulting to 443 for HTTPS, 80 for HTTP).
///
/// # Examples
///
/// ```
/// use rivio_http::origin::Origin;
///
/// let origin: Origin = "https://example.com:8443".parse().unwrap();
/// assert_eq!(origin.host(), "example.com");
/// assert_eq!(origin.port(), 8443);
/// assert!(origin.is_tls());
///
/// let default_port: Origin = "http://localhost/ignored".parse().unwrap();
/// assert_eq!(default_port.host(), "localhost");
/// assert_eq!(default_port.port(), 80);
/// assert!(!default_port.is_tls());
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
#[must_use]
pub struct Origin {
    /// Raw `scheme://host[:port]` (path stripped during parsing).
    raw: String,
    host: Range<u16>,
    port: u16,
}

impl Origin {
    /// Parses an origin from a URI string.
    ///
    /// Accepts absolute URIs (`http://host[:port][/path]`). The path portion
    /// (if present) is ignored — only scheme, host, and port are retained.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the string does not contain a valid `scheme://host` prefix.
    pub fn parse(uri: impl Into<String>) -> Result<Self, InvalidOrigin> {
        let raw = uri.into();
        Self::parse_inner(raw)
    }

    fn parse_inner(mut raw: String) -> Result<Self, InvalidOrigin> {
        let scheme_end = raw.find("://").ok_or(InvalidOrigin)?;
        let scheme = &raw[..scheme_end];
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return Err(InvalidOrigin);
        }

        let is_tls = scheme.len() == 5; // "https"

        // Normalize scheme to lowercase for consistent is_tls() check.
        raw[..scheme_end].make_ascii_lowercase();
        let authority_start = scheme_end + 3; // skip "://"

        // Find end of authority (path starts at '/' after authority, or end of string).
        let authority = &raw[authority_start..];
        let authority_end = authority.find('/').unwrap_or(authority.len());
        let authority = &raw[authority_start..authority_start + authority_end];

        // Parse host and optional port from authority.
        let (host_str, port) = if authority.starts_with('[') {
            // IPv6: [::1]:port or [::1]
            let bracket_end = authority.find(']').ok_or(InvalidOrigin)?;
            let host_range = 1..bracket_end; // inside brackets
            let port = if authority.len() > bracket_end + 1
                && authority.as_bytes()[bracket_end + 1] == b':'
            {
                authority[bracket_end + 2..]
                    .parse::<u16>()
                    .map_err(|_| InvalidOrigin)?
            } else {
                default_port(is_tls)
            };
            (&authority[host_range], port)
        } else {
            // Regular host or host:port
            match authority.rsplit_once(':') {
                Some((host, port_str)) => {
                    let port = port_str.parse::<u16>().map_err(|_| InvalidOrigin)?;
                    (host, port)
                }
                None => (authority, default_port(is_tls)),
            }
        };

        if host_str.is_empty() {
            return Err(InvalidOrigin);
        }

        // Compute host byte range within raw string.
        let host_start = u16::try_from(host_str.as_ptr() as usize - raw.as_ptr() as usize)
            .map_err(|_| InvalidOrigin)?;
        let host_end = host_start + u16::try_from(host_str.len()).map_err(|_| InvalidOrigin)?;

        // Truncate raw to just the authority portion (drop path).
        raw.truncate(authority_start + authority_end);

        Ok(Self {
            raw,
            host: host_start..host_end,
            port,
        })
    }

    /// Returns the host name (or IP address).
    #[inline]
    pub fn host(&self) -> &str {
        &self.raw[self.host.start as usize..self.host.end as usize]
    }

    /// Returns the resolved port number (defaults applied: 443 for HTTPS, 80 for HTTP).
    #[inline]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Returns `true` if this origin uses TLS (HTTPS).
    #[inline]
    pub fn is_tls(&self) -> bool {
        self.raw.starts_with("https://")
    }

    /// Returns the scheme as a string (`"http"` or `"https"`).
    #[inline]
    pub fn scheme(&self) -> &str {
        if self.is_tls() { "https" } else { "http" }
    }
}

fn default_port(is_tls: bool) -> u16 {
    if is_tls { 443 } else { 80 }
}

/// Error returned when parsing an [`Origin`] from an invalid URI string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidOrigin;

impl fmt::Display for InvalidOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid origin URI")
    }
}

impl std::error::Error for InvalidOrigin {}

impl FromStr for Origin {
    type Err = InvalidOrigin;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s.to_owned())
    }
}

impl fmt::Debug for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Origin")
            .field("raw", &self.raw)
            .field("host", &self.host())
            .field("port", &self.port)
            .finish()
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test_log::test]
    fn test_https_default_port() {
        let origin: Origin = "https://example.com".parse().unwrap();
        assert_eq!(origin.host(), "example.com", "host should be extracted");
        assert_eq!(origin.port(), 443, "HTTPS default port should be 443");
        assert!(origin.is_tls(), "https scheme should report TLS");
        assert_eq!(origin.scheme(), "https", "scheme should be https");
    }

    #[test_log::test]
    fn test_http_default_port() {
        let origin: Origin = "http://localhost".parse().unwrap();
        assert_eq!(origin.host(), "localhost", "host should be extracted");
        assert_eq!(origin.port(), 80, "HTTP default port should be 80");
        assert!(!origin.is_tls(), "http scheme should not report TLS");
        assert_eq!(origin.scheme(), "http", "scheme should be http");
    }

    #[test_log::test]
    fn test_explicit_port() {
        let origin: Origin = "https://api.example.com:8443".parse().unwrap();
        assert_eq!(
            origin.host(),
            "api.example.com",
            "host should be extracted without port"
        );
        assert_eq!(origin.port(), 8443, "explicit port should be preserved");
        assert!(origin.is_tls(), "https scheme should report TLS");
    }

    #[test_log::test]
    fn test_path_stripped() {
        let origin: Origin = "http://example.com:9090/api/v1?q=1".parse().unwrap();
        assert_eq!(
            origin.host(),
            "example.com",
            "host should be extracted without path"
        );
        assert_eq!(origin.port(), 9090, "port should be parsed from authority");
        assert!(!origin.is_tls(), "http scheme should not report TLS");
    }

    #[test_log::test]
    fn test_ipv6() {
        let origin: Origin = "http://[::1]:8080/path".parse().unwrap();
        assert_eq!(
            origin.host(),
            "::1",
            "IPv6 host should be extracted without brackets"
        );
        assert_eq!(
            origin.port(),
            8080,
            "port should be parsed after IPv6 brackets"
        );
    }

    #[test_log::test]
    fn test_ipv6_default_port() {
        let origin: Origin = "https://[2001:db8::1]".parse().unwrap();
        assert_eq!(
            origin.host(),
            "2001:db8::1",
            "IPv6 host should be extracted"
        );
        assert_eq!(
            origin.port(),
            443,
            "HTTPS default port should apply to IPv6"
        );
        assert!(origin.is_tls(), "https scheme should report TLS");
    }

    #[test_log::test]
    fn test_missing_scheme_fails() {
        assert!(
            "example.com".parse::<Origin>().is_err(),
            "URI without scheme should fail"
        );
    }

    #[test_log::test]
    fn test_unknown_scheme_fails() {
        assert!(
            "ftp://example.com".parse::<Origin>().is_err(),
            "non-HTTP scheme should fail"
        );
    }

    #[test_log::test]
    fn test_empty_host_fails() {
        assert!(
            "http://".parse::<Origin>().is_err(),
            "empty host should fail"
        );
        assert!(
            "http://:8080".parse::<Origin>().is_err(),
            "empty host with port should fail"
        );
    }

    #[test_log::test]
    fn test_clone() {
        let origin: Origin = "https://example.com:443".parse().unwrap();
        let cloned = origin.clone();
        assert_eq!(origin, cloned, "cloned origin should equal original");
    }

    #[test_log::test]
    fn test_display() {
        let origin: Origin = "https://example.com:8443/path".parse().unwrap();
        assert_eq!(
            origin.to_string(),
            "https://example.com:8443",
            "display should omit path"
        );
    }

    #[test_log::test]
    fn test_hash_equality() {
        let a: Origin = "https://example.com".parse().unwrap();
        let b: Origin = "https://example.com".parse().unwrap();
        let mut set = HashSet::new();
        set.insert(a);
        assert!(
            set.contains(&b),
            "equal origins should hash to the same bucket"
        );
    }

    #[test_log::test]
    fn test_parse_into_string() {
        let origin = Origin::parse("https://owned.example.com".to_owned()).unwrap();
        assert_eq!(
            origin.host(),
            "owned.example.com",
            "parse() should accept owned strings"
        );
    }

    #[test_log::test]
    fn test_case_insensitive_scheme() {
        let origin: Origin = "HTTPS://Example.COM".parse().unwrap();
        assert!(
            origin.is_tls(),
            "uppercase HTTPS should be recognized as TLS"
        );
        assert_eq!(
            origin.host(),
            "Example.COM",
            "host case should be preserved"
        );
    }
}
