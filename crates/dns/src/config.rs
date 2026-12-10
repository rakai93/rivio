use std::net::{IpAddr, SocketAddr};
use std::path::Path;

use error_stack::{Report, ResultExt};

use crate::ResolveError;

/// The default nameserver used when no nameservers are configured in resolv.conf.
pub const DEFAULT_NAMESERVER: SocketAddr =
    SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 53)), 53);

/// Parsed DNS resolver configuration from `/etc/resolv.conf`.
#[derive(Debug, Clone)]
pub struct ResolverConfig {
    /// Nameserver addresses to query (in order of preference).
    pub nameservers: Vec<SocketAddr>,
    /// Search domains appended to unqualified hostnames.
    pub search_domains: Vec<String>,
    /// Minimum number of dots in a name before it is tried as an absolute name.
    pub ndots: u8,
}

impl Default for ResolverConfig {
    fn default() -> Self {
        Self {
            nameservers: vec![DEFAULT_NAMESERVER],
            search_domains: Vec::new(),
            ndots: 1,
        }
    }
}

impl ResolverConfig {
    /// Reads and parses a resolv.conf file using rivio's async file I/O.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened or read.
    pub async fn from_file(path: &Path) -> Result<Self, Report<ResolveError>> {
        let content: Vec<u8> = rivio::fs::read(path)
            .await
            .change_context(ResolveError::Config)?;

        let content =
            std::str::from_utf8(&content).map_err(|_| Report::new(ResolveError::Config))?;

        Ok(Self::parse(content))
    }

    // TODO: Consider using a `BufReader` with `lines()` instead of reading all content into memory.
    /// Parses the contents of a resolv.conf file.
    pub fn parse(content: &str) -> Self {
        let mut config = Self {
            nameservers: Vec::new(),
            search_domains: Vec::new(),
            ndots: 1,
        };

        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                continue;
            }

            let mut parts = line.split_whitespace();
            match parts.next() {
                Some("nameserver") => {
                    if let Some(addr_str) = parts.next()
                        && let Ok(ip) = addr_str.parse::<IpAddr>()
                    {
                        config.nameservers.push(SocketAddr::new(ip, 53));
                    }
                }
                Some("search") => {
                    config.search_domains = parts.map(String::from).collect();
                }
                Some("domain") => {
                    if let Some(domain) = parts.next() {
                        config.search_domains = vec![domain.to_owned()];
                    }
                }
                Some("options") => {
                    for opt in parts {
                        if let Some(val) = opt.strip_prefix("ndots:")
                            && let Ok(n) = val.parse::<u8>()
                        {
                            config.ndots = n;
                        }
                    }
                }
                _ => {}
            }
        }

        if config.nameservers.is_empty() {
            config.nameservers.push(DEFAULT_NAMESERVER);
        }

        config
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    #[test]
    fn parses_nameservers() {
        let config = ResolverConfig::parse("nameserver 8.8.8.8\nnameserver 8.8.4.4\n");
        assert_eq!(config.nameservers.len(), 2);
        assert_eq!(
            config.nameservers[0],
            SocketAddr::new(IpAddr::from(Ipv4Addr::new(8, 8, 8, 8)), 53)
        );
        assert_eq!(
            config.nameservers[1],
            SocketAddr::new(IpAddr::from(Ipv4Addr::new(8, 8, 4, 4)), 53)
        );
    }

    #[test]
    fn parses_ipv6_nameserver() {
        let config = ResolverConfig::parse("nameserver 2001:4860:4860::8888\n");
        assert_eq!(config.nameservers.len(), 1);
        assert_eq!(
            config.nameservers[0].ip().to_string(),
            "2001:4860:4860::8888"
        );
    }

    #[test]
    fn parses_search_domains() {
        let config = ResolverConfig::parse("search example.com corp.example.com\n");
        assert_eq!(
            config.search_domains,
            vec!["example.com", "corp.example.com"]
        );
    }

    #[test]
    fn parses_domain_directive() {
        let config = ResolverConfig::parse("domain example.com\n");
        assert_eq!(config.search_domains, vec!["example.com"]);
    }

    #[test]
    fn parses_ndots_option() {
        let config = ResolverConfig::parse("options ndots:3\n");
        assert_eq!(config.ndots, 3);
    }

    #[test]
    fn skips_comments_and_empty_lines() {
        let content = "# comment\n\n; another comment\nnameserver 1.1.1.1\n";
        let config = ResolverConfig::parse(content);
        assert_eq!(config.nameservers.len(), 1);
        assert_eq!(config.nameservers[0].ip(), IpAddr::from([1, 1, 1, 1]));
    }

    #[test]
    fn defaults_to_localhost_when_no_nameservers() {
        let config = ResolverConfig::parse("search example.com\n");
        assert_eq!(config.nameservers.len(), 1);
        assert_eq!(config.nameservers[0], DEFAULT_NAMESERVER);
    }

    #[test]
    fn handles_mixed_content() {
        let content = "\
nameserver 8.8.8.8
search local.lan corp.example.com
options ndots:2
nameserver 1.1.1.1
";
        let config = ResolverConfig::parse(content);
        assert_eq!(config.nameservers.len(), 2);
        assert_eq!(config.search_domains, vec!["local.lan", "corp.example.com"]);
        assert_eq!(config.ndots, 2);
    }

    #[test]
    fn ignores_invalid_ip_addresses() {
        let config = ResolverConfig::parse("nameserver not-an-ip\nnameserver 8.8.8.8\n");
        assert_eq!(config.nameservers.len(), 1);
        assert_eq!(config.nameservers[0].ip(), IpAddr::from([8, 8, 8, 8]));
    }

    #[test]
    fn default_nameserver_constant_matches_default() {
        let config = ResolverConfig::default();
        assert_eq!(config.nameservers[0], DEFAULT_NAMESERVER);
    }
}
