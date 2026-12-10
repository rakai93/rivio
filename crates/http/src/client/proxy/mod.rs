//! HTTP proxy configuration and CONNECT tunneling.
//!
//! This module provides [`ProxyConfig`] for routing HTTPS traffic through
//! HTTP proxies using the CONNECT method, enabling rivio-http to work in
//! corporate network environments and behind proxies.
//!
//! # Usage
//!
//! ```rust,no_run
//! use rivio_http::prelude::*;
//! use rivio_http::client::proxy::ProxyConfig;
//!
//! #[rivio::main]
//! async fn main() {
//!     // Explicit proxy configuration
//!     let mut builder = Client::builder();
//!     builder.proxy(ProxyConfig::https("http://proxy.corp.example:8080").unwrap());
//!     let client = builder.build();
//!
//!     let response = client.get("https://example.com/")
//!         .send(Empty)
//!         .await
//!         .unwrap();
//! }
//! ```
//!
//! # Environment variable detection
//!
//! ```rust,no_run
//! use rivio_http::prelude::*;
//! use rivio_http::client::proxy::ProxyConfig;
//!
//! #[rivio::main]
//! async fn main() {
//!     // Reads HTTP_PROXY, HTTPS_PROXY, ALL_PROXY, NO_PROXY
//!     let mut builder = Client::builder();
//!     if let Some(config) = ProxyConfig::from_env() {
//!         builder.proxy(config);
//!     }
//!     let client = builder.build();
//! }
//! ```

pub(crate) mod connect;

use std::env;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use error_stack::Report;

use crate::client::error::ClientError;

/// Proxy authentication credentials.
#[derive(Clone)]
pub struct BasicAuth {
    username: String,
    password: String,
}

impl BasicAuth {
    /// Creates new basic auth credentials.
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }

    /// Encodes credentials as a base64 `user:pass` string suitable for the
    /// `Proxy-Authorization` header.
    pub(crate) fn encode(&self) -> String {
        let raw = format!("{}:{}", self.username, self.password);
        BASE64.encode(raw.as_bytes())
    }
}

impl fmt::Debug for BasicAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BasicAuth")
            .field("username", &self.username)
            .field("password", &"[redacted]")
            .finish()
    }
}

/// Parsed proxy URL components.
#[derive(Debug, Clone)]
struct ProxyUrl {
    host: String,
    port: u16,
}

/// Which traffic this proxy handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProxyScope {
    /// Proxy HTTP traffic only.
    Http,
    /// Proxy HTTPS traffic only (via CONNECT tunnel).
    Https,
    /// Proxy all traffic.
    All,
}

/// Configuration for routing traffic through an HTTP proxy.
///
/// Supports HTTPS CONNECT tunneling, environment variable detection,
/// and bypass rules via [`NoProxy`].
///
/// # Examples
///
/// ```
/// use rivio_http::client::proxy::ProxyConfig;
///
/// let config = ProxyConfig::https("http://proxy:8080").unwrap();
/// assert!(config.should_proxy("example.com", true));
/// assert!(!config.should_proxy("example.com", false));
/// ```
#[derive(Debug, Clone)]
pub struct ProxyConfig {
    url: ProxyUrl,
    scope: ProxyScope,
    auth: Option<BasicAuth>,
    no_proxy: NoProxy,
}

impl ProxyConfig {
    /// Creates a proxy config for HTTPS traffic (CONNECT tunneling).
    ///
    /// The `proxy_url` should be in the form `http://host:port` (the proxy
    /// itself typically speaks plain HTTP, even for CONNECT tunnels).
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidProxyUrl`] if `proxy_url` cannot be parsed.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio_http::client::proxy::ProxyConfig;
    ///
    /// let config = ProxyConfig::https("http://proxy.local:3128").unwrap();
    /// ```
    pub fn https(proxy_url: &str) -> Result<Self, Report<ClientError>> {
        let url =
            parse_proxy_url(proxy_url).ok_or_else(|| Report::new(ClientError::InvalidProxyUrl))?;
        Ok(Self {
            url,
            scope: ProxyScope::Https,
            auth: None,
            no_proxy: NoProxy::empty(),
        })
    }

    /// Creates a proxy config for HTTP traffic (forward proxying).
    ///
    /// Note: forward proxying requires absolute-form request URIs and is
    /// not yet implemented. This config is accepted for future use.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidProxyUrl`] if `proxy_url` cannot be parsed.
    pub fn http(proxy_url: &str) -> Result<Self, Report<ClientError>> {
        let url =
            parse_proxy_url(proxy_url).ok_or_else(|| Report::new(ClientError::InvalidProxyUrl))?;
        Ok(Self {
            url,
            scope: ProxyScope::Http,
            auth: None,
            no_proxy: NoProxy::empty(),
        })
    }

    /// Creates a proxy config for all traffic.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidProxyUrl`] if `proxy_url` cannot be parsed.
    pub fn all(proxy_url: &str) -> Result<Self, Report<ClientError>> {
        let url =
            parse_proxy_url(proxy_url).ok_or_else(|| Report::new(ClientError::InvalidProxyUrl))?;
        Ok(Self {
            url,
            scope: ProxyScope::All,
            auth: None,
            no_proxy: NoProxy::empty(),
        })
    }

    /// Reads proxy configuration from environment variables.
    ///
    /// Checks the following variables (case-insensitive, uppercase preferred):
    /// - `HTTPS_PROXY` / `https_proxy` — proxy for HTTPS traffic
    /// - `HTTP_PROXY` / `http_proxy` — proxy for HTTP traffic
    /// - `ALL_PROXY` / `all_proxy` — fallback for all traffic
    /// - `NO_PROXY` / `no_proxy` — comma-separated bypass list
    ///
    /// Returns `None` if no proxy environment variables are set.
    ///
    /// # Examples
    ///
    /// ```
    /// use rivio_http::client::proxy::ProxyConfig;
    ///
    /// // Returns None when no env vars are set
    /// // (actual behavior depends on environment)
    /// let _config = ProxyConfig::from_env();
    /// ```
    pub fn from_env() -> Option<Self> {
        let no_proxy = NoProxy::from_env();

        // Try HTTPS_PROXY first (covers the most common case)
        if let Some(url_str) = env_var("HTTPS_PROXY")
            && let Some(url) = parse_proxy_url(&url_str)
        {
            return Some(Self {
                url,
                scope: ProxyScope::Https,
                auth: parse_auth_from_url(&url_str),
                no_proxy,
            });
        }

        // Then ALL_PROXY as fallback
        if let Some(url_str) = env_var("ALL_PROXY")
            && let Some(url) = parse_proxy_url(&url_str)
        {
            return Some(Self {
                url,
                scope: ProxyScope::All,
                auth: parse_auth_from_url(&url_str),
                no_proxy,
            });
        }

        // HTTP_PROXY last (least common in practice for CONNECT use case)
        if let Some(url_str) = env_var("HTTP_PROXY")
            && let Some(url) = parse_proxy_url(&url_str)
        {
            return Some(Self {
                url,
                scope: ProxyScope::Http,
                auth: parse_auth_from_url(&url_str),
                no_proxy,
            });
        }

        None
    }

    /// Sets basic authentication credentials for the proxy.
    ///
    /// Adds a `Proxy-Authorization: Basic <encoded>` header to CONNECT
    /// requests.
    #[must_use]
    pub fn basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some(BasicAuth::new(username, password));
        self
    }

    /// Sets the bypass (`NO_PROXY`) rules.
    ///
    /// Targets matching these rules will connect directly without proxying.
    #[must_use]
    pub fn no_proxy(mut self, no_proxy: NoProxy) -> Self {
        self.no_proxy = no_proxy;
        self
    }

    /// Returns `true` if this proxy should handle traffic to the given target.
    ///
    /// Checks both the proxy scope (HTTP/HTTPS/all) and the `NO_PROXY` bypass list.
    pub fn should_proxy(&self, host: &str, is_tls: bool) -> bool {
        let scope_matches = match self.scope {
            ProxyScope::Http => !is_tls,
            ProxyScope::Https => is_tls,
            ProxyScope::All => true,
        };

        scope_matches && !self.no_proxy.matches(host)
    }

    /// Returns the proxy host.
    pub(crate) fn host(&self) -> &str {
        &self.url.host
    }

    /// Returns the proxy port.
    pub(crate) fn port(&self) -> u16 {
        self.url.port
    }

    /// Returns the authentication credentials, if configured.
    pub(crate) fn auth(&self) -> Option<&BasicAuth> {
        self.auth.as_ref()
    }
}

/// Bypass rules for proxied connections.
///
/// Hosts matching these rules connect directly without going through the proxy.
/// Supports domain suffixes, exact hostnames, and CIDR ranges.
///
/// # Pattern syntax (curl-compatible)
///
/// - `*` — match all hosts (disable proxy entirely)
/// - `.example.com` — match any subdomain of example.com
/// - `example.com` — match example.com and all its subdomains
/// - `192.168.0.0/16` — match IPv4 CIDR range
/// - `::1` — match exact IPv6 address
///
/// # Examples
///
/// ```
/// use rivio_http::client::proxy::NoProxy;
///
/// let bypass = NoProxy::new("localhost,.internal.corp,192.168.0.0/16");
/// assert!(bypass.matches("localhost"));
/// assert!(bypass.matches("app.internal.corp"));
/// assert!(bypass.matches("192.168.1.100"));
/// assert!(!bypass.matches("example.com"));
/// ```
#[derive(Debug, Clone)]
pub struct NoProxy {
    rules: Vec<BypassRule>,
}

#[derive(Debug, Clone)]
enum BypassRule {
    /// Match all hosts (`*`).
    All,
    /// Match exact hostname or domain suffix.
    Domain(String),
    /// Match IPv4 CIDR range.
    Ipv4Cidr { network: Ipv4Addr, prefix_len: u8 },
    /// Match IPv6 CIDR range.
    Ipv6Cidr { network: Ipv6Addr, prefix_len: u8 },
}

impl NoProxy {
    /// Creates bypass rules from a comma-separated pattern string.
    ///
    /// Whitespace around patterns is trimmed. Empty patterns are ignored.
    pub fn new(patterns: &str) -> Self {
        let rules = patterns
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(parse_bypass_rule)
            .collect();
        Self { rules }
    }

    /// Creates an empty bypass list (nothing is bypassed).
    pub fn empty() -> Self {
        Self { rules: Vec::new() }
    }

    /// Reads bypass rules from the `NO_PROXY` / `no_proxy` environment variable.
    pub fn from_env() -> Self {
        match env_var("NO_PROXY") {
            Some(val) => Self::new(&val),
            None => Self::empty(),
        }
    }

    /// Returns `true` if the given host should bypass the proxy.
    pub fn matches(&self, host: &str) -> bool {
        if self.rules.is_empty() {
            return false;
        }

        for rule in &self.rules {
            match rule {
                BypassRule::All => return true,
                BypassRule::Domain(pattern) => {
                    if domain_matches(host, pattern) {
                        return true;
                    }
                }
                BypassRule::Ipv4Cidr {
                    network,
                    prefix_len,
                } => {
                    if let Ok(ip) = host.parse::<Ipv4Addr>()
                        && ipv4_in_cidr(ip, *network, *prefix_len)
                    {
                        return true;
                    }
                }
                BypassRule::Ipv6Cidr {
                    network,
                    prefix_len,
                } => {
                    // Strip brackets if present (e.g. [::1])
                    let stripped = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
                    let addr_str = stripped.unwrap_or(host);
                    if let Ok(ip) = addr_str.parse::<Ipv6Addr>()
                        && ipv6_in_cidr(ip, *network, *prefix_len)
                    {
                        return true;
                    }
                }
            }
        }
        false
    }
}

/// Parse a proxy URL into host and port components.
///
/// Accepts `http://host:port`, `http://host`, `host:port`, or just `host`.
fn parse_proxy_url(url: &str) -> Option<ProxyUrl> {
    // Strip scheme if present
    let authority = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(url);

    // Strip path if present
    let authority = authority.split('/').next().unwrap_or(authority);

    // Strip userinfo if present (user:pass@host:port)
    let authority = match authority.rfind('@') {
        Some(idx) => &authority[idx + 1..],
        None => authority,
    };

    if authority.is_empty() {
        return None;
    }

    // Handle IPv6 addresses in brackets
    if authority.starts_with('[') {
        let bracket_end = authority.find(']')?;
        let host = authority[1..bracket_end].to_owned();
        let port =
            if authority.len() > bracket_end + 1 && authority.as_bytes()[bracket_end + 1] == b':' {
                authority[bracket_end + 2..].parse().ok()?
            } else {
                3128
            };
        return Some(ProxyUrl { host, port });
    }

    // Regular host:port
    match authority.rfind(':') {
        Some(colon_idx) => {
            let host = &authority[..colon_idx];
            let port_str = &authority[colon_idx + 1..];
            match port_str.parse::<u16>() {
                Ok(port) => Some(ProxyUrl {
                    host: host.to_owned(),
                    port,
                }),
                Err(_) => None,
            }
        }
        None => Some(ProxyUrl {
            host: authority.to_owned(),
            port: 3128,
        }),
    }
}

/// Parse basic auth credentials from a proxy URL (user:pass@host format).
fn parse_auth_from_url(url: &str) -> Option<BasicAuth> {
    // Strip scheme
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(url);

    // Look for @ separator
    let at_idx = rest.find('@')?;
    let userinfo = &rest[..at_idx];

    let colon_idx = userinfo.find(':')?;
    let username = &userinfo[..colon_idx];
    let password = &userinfo[colon_idx + 1..];

    if username.is_empty() {
        return None;
    }

    Some(BasicAuth::new(username, password))
}

/// Look up an environment variable by name, trying uppercase then lowercase.
fn env_var(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .or_else(|| env::var(name.to_ascii_lowercase()).ok())
        .filter(|v| !v.is_empty())
}

fn parse_bypass_rule(pattern: &str) -> BypassRule {
    if pattern == "*" {
        return BypassRule::All;
    }

    // Try CIDR notation
    if let Some(slash_idx) = pattern.find('/') {
        let addr_str = &pattern[..slash_idx];
        let prefix_str = &pattern[slash_idx + 1..];

        if let Ok(prefix_len) = prefix_str.parse::<u8>() {
            if let Ok(ipv4) = addr_str.parse::<Ipv4Addr>()
                && prefix_len <= 32
            {
                return BypassRule::Ipv4Cidr {
                    network: ipv4,
                    prefix_len,
                };
            }
            if let Ok(ipv6) = addr_str.parse::<Ipv6Addr>()
                && prefix_len <= 128
            {
                return BypassRule::Ipv6Cidr {
                    network: ipv6,
                    prefix_len,
                };
            }
        }
    }

    // Try exact IP addresses (without CIDR)
    if let Ok(ipv4) = pattern.parse::<Ipv4Addr>() {
        return BypassRule::Ipv4Cidr {
            network: ipv4,
            prefix_len: 32,
        };
    }
    if let Ok(ipv6) = pattern.parse::<Ipv6Addr>() {
        return BypassRule::Ipv6Cidr {
            network: ipv6,
            prefix_len: 128,
        };
    }

    // Domain pattern (lowercase for case-insensitive matching)
    BypassRule::Domain(pattern.to_ascii_lowercase())
}

fn domain_matches(host: &str, pattern: &str) -> bool {
    let host_lower = host.to_ascii_lowercase();

    // Leading dot: match subdomains only
    if let Some(suffix) = pattern.strip_prefix('.') {
        return host_lower.ends_with(suffix)
            && host_lower.len() > suffix.len()
            && host_lower.as_bytes()[host_lower.len() - suffix.len() - 1] == b'.';
    }

    // Exact match or suffix match (example.com matches sub.example.com)
    if host_lower == pattern {
        return true;
    }

    // Suffix match: host ends with ".pattern"
    host_lower.ends_with(pattern)
        && host_lower.len() > pattern.len()
        && host_lower.as_bytes()[host_lower.len() - pattern.len() - 1] == b'.'
}

fn ipv4_in_cidr(ip: Ipv4Addr, network: Ipv4Addr, prefix_len: u8) -> bool {
    if prefix_len == 0 {
        return true;
    }
    let mask = u32::MAX
        .checked_shl(32 - u32::from(prefix_len))
        .unwrap_or(0);
    (u32::from(ip) & mask) == (u32::from(network) & mask)
}

fn ipv6_in_cidr(ip: Ipv6Addr, network: Ipv6Addr, prefix_len: u8) -> bool {
    if prefix_len == 0 {
        return true;
    }
    let mask = u128::MAX
        .checked_shl(128 - u32::from(prefix_len))
        .unwrap_or(0);
    (u128::from(ip) & mask) == (u128::from(network) & mask)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test_log::test]
    fn test_parse_proxy_url_with_scheme_and_port() {
        let url = parse_proxy_url("http://proxy.example:8080").unwrap();
        assert_eq!(url.host, "proxy.example");
        assert_eq!(url.port, 8080);
    }

    #[test_log::test]
    fn test_parse_proxy_url_without_port() {
        let url = parse_proxy_url("http://proxy.example").unwrap();
        assert_eq!(url.host, "proxy.example");
        assert_eq!(url.port, 3128, "default port should be 3128");
    }

    #[test_log::test]
    fn test_parse_proxy_url_without_scheme() {
        let url = parse_proxy_url("proxy.example:9090").unwrap();
        assert_eq!(url.host, "proxy.example");
        assert_eq!(url.port, 9090);
    }

    #[test_log::test]
    fn test_parse_proxy_url_with_path() {
        let url = parse_proxy_url("http://proxy.example:8080/path").unwrap();
        assert_eq!(url.host, "proxy.example");
        assert_eq!(url.port, 8080);
    }

    #[test_log::test]
    fn test_parse_proxy_url_with_userinfo() {
        let url = parse_proxy_url("http://user:pass@proxy.example:8080").unwrap();
        assert_eq!(url.host, "proxy.example");
        assert_eq!(url.port, 8080);
    }

    #[test_log::test]
    fn test_parse_proxy_url_ipv6() {
        let url = parse_proxy_url("http://[::1]:8080").unwrap();
        assert_eq!(url.host, "::1");
        assert_eq!(url.port, 8080);
    }

    #[test_log::test]
    fn test_parse_proxy_url_empty() {
        assert!(parse_proxy_url("").is_none());
        assert!(parse_proxy_url("http://").is_none());
    }

    #[test_log::test]
    fn test_parse_auth_from_url() {
        let auth = parse_auth_from_url("http://admin:secret@proxy:8080").unwrap();
        assert_eq!(auth.username, "admin");
        assert_eq!(auth.password, "secret");
    }

    #[test_log::test]
    fn test_parse_auth_from_url_no_auth() {
        assert!(parse_auth_from_url("http://proxy:8080").is_none());
    }

    #[test_log::test]
    fn test_parse_auth_from_url_empty_username() {
        assert!(parse_auth_from_url("http://:pass@proxy:8080").is_none());
    }

    #[test_log::test]
    fn test_basic_auth_encode() {
        let auth = BasicAuth::new("Aladdin", "open sesame");
        assert_eq!(auth.encode(), "QWxhZGRpbjpvcGVuIHNlc2FtZQ==");
    }

    #[test_log::test]
    fn test_no_proxy_empty() {
        let np = NoProxy::empty();
        assert!(!np.matches("example.com"));
    }

    #[test_log::test]
    fn test_no_proxy_wildcard() {
        let np = NoProxy::new("*");
        assert!(np.matches("example.com"));
        assert!(np.matches("anything.at.all"));
    }

    #[test_log::test]
    fn test_no_proxy_exact_domain() {
        let np = NoProxy::new("localhost,example.com");
        assert!(np.matches("localhost"));
        assert!(np.matches("example.com"));
        assert!(np.matches("sub.example.com"), "suffix match");
        assert!(!np.matches("notexample.com"));
    }

    #[test_log::test]
    fn test_no_proxy_dot_prefix() {
        let np = NoProxy::new(".internal.corp");
        assert!(np.matches("app.internal.corp"));
        assert!(np.matches("deep.app.internal.corp"));
        assert!(
            !np.matches("internal.corp"),
            "leading dot should not match bare domain"
        );
    }

    #[test_log::test]
    fn test_no_proxy_case_insensitive() {
        let np = NoProxy::new("Example.COM");
        assert!(np.matches("example.com"));
        assert!(np.matches("EXAMPLE.COM"));
        assert!(np.matches("sub.Example.Com"));
    }

    #[test_log::test]
    fn test_no_proxy_ipv4_cidr() {
        let np = NoProxy::new("192.168.0.0/16");
        assert!(np.matches("192.168.1.1"));
        assert!(np.matches("192.168.255.255"));
        assert!(!np.matches("192.169.0.1"));
        assert!(!np.matches("10.0.0.1"));
    }

    #[test_log::test]
    fn test_no_proxy_ipv4_exact() {
        let np = NoProxy::new("127.0.0.1");
        assert!(np.matches("127.0.0.1"));
        assert!(!np.matches("127.0.0.2"));
    }

    #[test_log::test]
    fn test_no_proxy_ipv6_cidr() {
        let np = NoProxy::new("fd00::/8");
        assert!(np.matches("fd00::1"));
        assert!(np.matches("fdff::1"));
        assert!(!np.matches("fe80::1"));
    }

    #[test_log::test]
    fn test_no_proxy_ipv6_exact() {
        let np = NoProxy::new("::1");
        assert!(np.matches("::1"));
        assert!(np.matches("[::1]"), "bracketed IPv6");
        assert!(!np.matches("::2"));
    }

    #[test_log::test]
    fn test_no_proxy_whitespace_trimming() {
        let np = NoProxy::new(" localhost , example.com , 10.0.0.0/8 ");
        assert!(np.matches("localhost"));
        assert!(np.matches("example.com"));
        assert!(np.matches("10.1.2.3"));
    }

    #[test_log::test]
    fn test_proxy_config_https() {
        let config = ProxyConfig::https("http://proxy:8080").unwrap();
        assert!(config.should_proxy("example.com", true));
        assert!(!config.should_proxy("example.com", false));
    }

    #[test_log::test]
    fn test_proxy_config_http() {
        let config = ProxyConfig::http("http://proxy:8080").unwrap();
        assert!(!config.should_proxy("example.com", true));
        assert!(config.should_proxy("example.com", false));
    }

    #[test_log::test]
    fn test_proxy_config_all() {
        let config = ProxyConfig::all("http://proxy:8080").unwrap();
        assert!(config.should_proxy("example.com", true));
        assert!(config.should_proxy("example.com", false));
    }

    #[test_log::test]
    fn test_proxy_config_with_no_proxy() {
        let config = ProxyConfig::all("http://proxy:8080")
            .unwrap()
            .no_proxy(NoProxy::new("localhost,internal.corp"));
        assert!(!config.should_proxy("localhost", false));
        assert!(!config.should_proxy("app.internal.corp", true));
        assert!(config.should_proxy("example.com", true));
    }

    #[test_log::test]
    fn test_proxy_config_basic_auth() {
        let config = ProxyConfig::https("http://proxy:8080")
            .unwrap()
            .basic_auth("user", "pass");
        let auth = config.auth().unwrap();
        assert_eq!(auth.encode(), "dXNlcjpwYXNz");
    }

    #[test_log::test]
    fn test_proxy_config_from_env_no_vars() {
        // Save and clear relevant env vars
        let saved: Vec<_> = [
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        ]
        .iter()
        .map(|k| (*k, env::var(k).ok()))
        .collect();

        // SAFETY: This test is single-threaded and restores vars immediately after.
        unsafe {
            for (k, _) in &saved {
                env::remove_var(k);
            }
        }

        let result = ProxyConfig::from_env();
        assert!(result.is_none());

        // Restore
        // SAFETY: This test is single-threaded and restores vars immediately after.
        unsafe {
            for (k, v) in saved {
                match v {
                    Some(val) => env::set_var(k, val),
                    None => env::remove_var(k),
                }
            }
        }
    }

    #[test_log::test]
    fn test_proxy_config_invalid_url() {
        assert!(ProxyConfig::https("").is_err());
        assert!(ProxyConfig::https("http://").is_err());
    }

    #[test_log::test]
    fn test_ipv4_in_cidr_edge_cases() {
        // /0 matches everything
        assert!(ipv4_in_cidr(
            "1.2.3.4".parse().unwrap(),
            "0.0.0.0".parse().unwrap(),
            0
        ));
        // /32 matches exact
        assert!(ipv4_in_cidr(
            "10.0.0.1".parse().unwrap(),
            "10.0.0.1".parse().unwrap(),
            32
        ));
        assert!(!ipv4_in_cidr(
            "10.0.0.2".parse().unwrap(),
            "10.0.0.1".parse().unwrap(),
            32
        ));
    }

    #[test_log::test]
    fn test_ipv6_in_cidr_edge_cases() {
        // /0 matches everything
        assert!(ipv6_in_cidr(
            "fe80::1".parse().unwrap(),
            "::".parse().unwrap(),
            0
        ));
        // /128 matches exact
        assert!(ipv6_in_cidr(
            "::1".parse().unwrap(),
            "::1".parse().unwrap(),
            128
        ));
        assert!(!ipv6_in_cidr(
            "::2".parse().unwrap(),
            "::1".parse().unwrap(),
            128
        ));
    }
}
