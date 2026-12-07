//! Redirect policy and URI resolution for the HTTP client.
//!
//! [`RedirectPolicy`] configures automatic redirect following for requests
//! sent via [`Client::request`](super::Client::request). The policy controls
//! the maximum number of hops, HTTPS→HTTP downgrade protection, and
//! cross-origin `Authorization` header stripping.
//!
//! # Examples
//!
//! ```rust,no_run
//! use rivio_http::prelude::*;
//! use rivio_http::client::RedirectPolicy;
//!
//! #[rivio::main]
//! async fn main() {
//!     let client = Client::builder()
//!         .redirect(RedirectPolicy::default())
//!         .build();
//!
//!     // Automatically follows up to 10 redirects
//!     let response = client.get("http://example.com/old-path")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//! }
//! ```

use crate::request_builder::split_uri;

/// Policy that controls automatic redirect following.
///
/// The default policy follows up to 10 redirects, blocks HTTPS→HTTP
/// downgrades, and strips the `Authorization` header on cross-origin
/// redirects.
///
/// A policy with `max_redirects` set to 0 disables redirect following
/// entirely — responses are returned as-is regardless of status code.
///
/// # Examples
///
/// ```
/// use rivio_http::client::RedirectPolicy;
///
/// // Default: 10 hops, no HTTPS→HTTP, strip auth on cross-origin
/// let policy = RedirectPolicy::default();
/// assert_eq!(policy.max_hops(), 10);
///
/// // Custom: allow more hops and HTTPS→HTTP downgrades
/// let policy = RedirectPolicy::new()
///     .max_redirects(20)
///     .follow_https_to_http(true);
/// assert_eq!(policy.max_hops(), 20);
/// ```
#[derive(Debug, Clone)]
pub struct RedirectPolicy {
    max_redirects: usize,
    follow_https_to_http: bool,
    remove_authorization_on_cross_origin: bool,
}

impl Default for RedirectPolicy {
    fn default() -> Self {
        Self {
            max_redirects: 10,
            follow_https_to_http: false,
            remove_authorization_on_cross_origin: true,
        }
    }
}

impl RedirectPolicy {
    /// Creates a new policy with default settings.
    ///
    /// Equivalent to [`RedirectPolicy::default()`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum number of redirects to follow.
    ///
    /// When a redirect chain exceeds this limit,
    /// [`ClientError::TooManyRedirects`](super::ClientError::TooManyRedirects)
    /// is returned. Setting this to 0 disables redirect following.
    ///
    /// Default: 10.
    #[must_use]
    pub fn max_redirects(mut self, n: usize) -> Self {
        self.max_redirects = n;
        self
    }

    /// Controls whether HTTPS→HTTP downgrades are followed.
    ///
    /// When `false` (the default), a redirect from an HTTPS origin to an
    /// HTTP origin stops the redirect chain and returns the 3xx response
    /// as-is. Set to `true` to allow downgrade redirects.
    #[must_use]
    pub fn follow_https_to_http(mut self, allow: bool) -> Self {
        self.follow_https_to_http = allow;
        self
    }

    /// Controls whether the `Authorization` header is stripped on
    /// cross-origin redirects.
    ///
    /// When `true` (the default), redirects to a different origin cause
    /// the `Authorization` header to be removed from the redirected request.
    /// This prevents credential leakage to untrusted hosts.
    #[must_use]
    pub fn remove_authorization_on_cross_origin(mut self, strip: bool) -> Self {
        self.remove_authorization_on_cross_origin = strip;
        self
    }

    /// Returns the configured maximum redirect count.
    #[inline]
    pub fn max_hops(&self) -> usize {
        self.max_redirects
    }

    /// Returns whether HTTPS→HTTP downgrades are allowed.
    #[inline]
    pub fn allows_https_to_http(&self) -> bool {
        self.follow_https_to_http
    }

    /// Returns whether the `Authorization` header is stripped on cross-origin
    /// redirects.
    #[inline]
    pub fn removes_authorization_on_cross_origin(&self) -> bool {
        self.remove_authorization_on_cross_origin
    }
}

/// Resolves a `Location` header value against the current request URI.
///
/// Handles:
/// - Absolute URIs (`http://host/path`) — returned as-is
/// - Protocol-relative (`//host/path`) — inherits the base scheme
/// - Root-relative (`/path`) — same origin, replaces path
/// - Relative (`path`) — resolved against the base path
///
/// Returns `None` if `location` is empty or the base URI cannot be parsed.
pub(crate) fn resolve_location(base_uri: &str, location: &str) -> Option<String> {
    let location = location.trim();
    if location.is_empty() {
        return None;
    }

    // Absolute URI
    if location.starts_with("http://") || location.starts_with("https://") {
        return Some(location.to_owned());
    }

    let (authority, base_path) = split_uri(base_uri);
    if authority.is_empty() {
        // Base URI is not absolute — cannot resolve
        return None;
    }

    // Protocol-relative: //host/path
    if location.starts_with("//") {
        let scheme = &authority[..authority.find("://").unwrap_or(0)];
        return Some(format!("{scheme}:{location}"));
    }

    // Root-relative: /path
    if location.starts_with('/') {
        return Some(format!("{authority}{location}"));
    }

    // Relative path: resolve against base directory
    let base_dir = match base_path.rfind('/') {
        Some(i) => &base_path[..=i],
        None => "/",
    };
    Some(format!("{authority}{base_dir}{location}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_default_policy() {
        let policy = RedirectPolicy::default();

        assert_eq!(policy.max_hops(), 10, "default max hops should be 10");
        assert!(
            !policy.allows_https_to_http(),
            "default should block HTTPS→HTTP downgrades"
        );
        assert!(
            policy.removes_authorization_on_cross_origin(),
            "default should strip auth on cross-origin"
        );
    }

    #[test_log::test]
    fn test_policy_builder() {
        let policy = RedirectPolicy::new()
            .max_redirects(5)
            .follow_https_to_http(true)
            .remove_authorization_on_cross_origin(false);

        assert_eq!(
            policy.max_hops(),
            5,
            "max hops should reflect configured value"
        );
        assert!(
            policy.allows_https_to_http(),
            "should allow HTTPS→HTTP when configured"
        );
        assert!(
            !policy.removes_authorization_on_cross_origin(),
            "should keep auth when stripping is disabled"
        );
    }

    #[test_log::test]
    fn test_policy_zero_disables() {
        let policy = RedirectPolicy::new().max_redirects(0);
        assert_eq!(policy.max_hops(), 0, "zero should disable redirects");
    }

    #[test_log::test]
    fn test_resolve_absolute_url() {
        let resolved = resolve_location("http://example.com/old", "https://other.com/new");
        assert_eq!(resolved.as_deref(), Some("https://other.com/new"));
    }

    #[test_log::test]
    fn test_resolve_root_relative() {
        let resolved = resolve_location("http://example.com/old/path", "/new");
        assert_eq!(resolved.as_deref(), Some("http://example.com/new"));
    }

    #[test_log::test]
    fn test_resolve_root_relative_with_query() {
        let resolved = resolve_location("http://example.com/old", "/new?foo=bar");
        assert_eq!(resolved.as_deref(), Some("http://example.com/new?foo=bar"));
    }

    #[test_log::test]
    fn test_resolve_protocol_relative() {
        let resolved = resolve_location("https://example.com/path", "//other.com/new");
        assert_eq!(resolved.as_deref(), Some("https://other.com/new"));
    }

    #[test_log::test]
    fn test_resolve_protocol_relative_http() {
        let resolved = resolve_location("http://example.com/path", "//other.com/new");
        assert_eq!(resolved.as_deref(), Some("http://other.com/new"));
    }

    #[test_log::test]
    fn test_resolve_relative_path() {
        let resolved = resolve_location("http://example.com/dir/old", "new");
        assert_eq!(resolved.as_deref(), Some("http://example.com/dir/new"));
    }

    #[test_log::test]
    fn test_resolve_relative_path_root() {
        let resolved = resolve_location("http://example.com/", "new");
        assert_eq!(resolved.as_deref(), Some("http://example.com/new"));
    }

    #[test_log::test]
    fn test_resolve_empty_location_returns_none() {
        let resolved = resolve_location("http://example.com/path", "");
        assert_eq!(resolved, None);
    }

    #[test_log::test]
    fn test_resolve_whitespace_only_returns_none() {
        let resolved = resolve_location("http://example.com/path", "   ");
        assert_eq!(resolved, None);
    }

    #[test_log::test]
    fn test_resolve_relative_base_returns_none() {
        let resolved = resolve_location("/relative/path", "/new");
        assert_eq!(resolved, None);
    }

    #[test_log::test]
    fn test_resolve_trims_whitespace() {
        let resolved = resolve_location("http://example.com/old", "  /new  ");
        assert_eq!(resolved.as_deref(), Some("http://example.com/new"));
    }

    #[test_log::test]
    fn test_resolve_absolute_with_port() {
        let resolved = resolve_location("http://example.com:8080/old", "/new");
        assert_eq!(resolved.as_deref(), Some("http://example.com:8080/new"));
    }
}
