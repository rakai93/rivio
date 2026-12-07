use std::collections::HashMap;
use std::net::IpAddr;
use std::path::Path;

use error_stack::{Report, ResultExt};

use crate::ResolveError;

/// Parsed representation of an `/etc/hosts` file.
///
/// Maps hostnames (case-insensitive) to their associated IP addresses.
/// A single hostname may map to multiple addresses (both IPv4 and IPv6)
/// if defined across multiple lines in the hosts file.
///
/// # Examples
///
/// ```
/// use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
/// use rivio_dns::HostsFile;
///
/// let hosts = HostsFile::parse("127.0.0.1 localhost\n::1 localhost ip6-localhost\n");
/// let addrs = hosts.lookup("localhost").unwrap();
/// assert!(addrs.contains(&IpAddr::from(Ipv4Addr::LOCALHOST)));
/// assert!(addrs.contains(&IpAddr::from(Ipv6Addr::LOCALHOST)));
/// ```
#[derive(Debug, Clone)]
pub struct HostsFile {
    entries: HashMap<String, Vec<IpAddr>>,
}

impl HostsFile {
    /// Reads and parses a hosts file using rivio's async file I/O.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened or read.
    pub async fn from_file(path: &Path) -> Result<Self, Report<ResolveError>> {
        let data: Vec<u8> = rivio::fs::read(path)
            .await
            .change_context(ResolveError::Config)?;

        let content = std::str::from_utf8(&data).map_err(|_| Report::new(ResolveError::Config))?;

        Ok(Self::parse(content))
    }

    /// Parses the contents of an `/etc/hosts` file.
    ///
    /// The expected format is one entry per line:
    /// ```text
    /// <IP address>  <canonical hostname>  [<alias> ...]
    /// ```
    ///
    /// Lines starting with `#` are comments. Inline comments (text after `#`
    /// on a data line) are also stripped. Empty lines are skipped. Hostnames
    /// are stored in lowercase for case-insensitive matching.
    pub fn parse(content: &str) -> Self {
        let mut entries: HashMap<String, Vec<IpAddr>> = HashMap::new();

        for line in content.lines() {
            // Strip inline comments
            let line = match line.find('#') {
                Some(idx) => &line[..idx],
                None => line,
            };
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            let mut parts = line.split_whitespace();
            let Some(ip_str) = parts.next() else {
                continue;
            };
            let Ok(ip) = ip_str.parse::<IpAddr>() else {
                continue;
            };

            for hostname in parts {
                entries.entry(hostname.to_lowercase()).or_default().push(ip);
            }
        }

        Self { entries }
    }

    /// Looks up a hostname and returns its associated addresses.
    ///
    /// The lookup is case-insensitive. Returns `None` if the hostname is not
    /// present in the hosts file.
    pub fn lookup(&self, host: &str) -> Option<&[IpAddr]> {
        self.entries.get(&host.to_lowercase()).map(Vec::as_slice)
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    #[test]
    fn parse_basic_ipv4() {
        let hosts = HostsFile::parse("127.0.0.1 localhost\n");
        let addrs = hosts.lookup("localhost").unwrap();
        assert_eq!(addrs, &[IpAddr::from(Ipv4Addr::LOCALHOST)]);
    }

    #[test]
    fn parse_ipv6() {
        let hosts = HostsFile::parse("::1 localhost ip6-localhost\n");
        let addrs = hosts.lookup("localhost").unwrap();
        assert_eq!(addrs, &[IpAddr::from(Ipv6Addr::LOCALHOST)]);
        let addrs = hosts.lookup("ip6-localhost").unwrap();
        assert_eq!(addrs, &[IpAddr::from(Ipv6Addr::LOCALHOST)]);
    }

    #[test]
    fn parse_multiple_aliases() {
        let hosts = HostsFile::parse("192.168.1.1 router gateway myrouter\n");
        for name in ["router", "gateway", "myrouter"] {
            let addrs = hosts.lookup(name).unwrap();
            assert_eq!(addrs, &[IpAddr::from(Ipv4Addr::new(192, 168, 1, 1))]);
        }
    }

    #[test]
    fn parse_comments_and_empty_lines() {
        let content = "\
# This is a comment
127.0.0.1 localhost

# Another comment
192.168.1.1 myhost
";
        let hosts = HostsFile::parse(content);
        assert_eq!(
            hosts.lookup("localhost").unwrap(),
            &[IpAddr::from(Ipv4Addr::LOCALHOST)]
        );
        assert_eq!(
            hosts.lookup("myhost").unwrap(),
            &[IpAddr::from(Ipv4Addr::new(192, 168, 1, 1))]
        );
    }

    #[test]
    fn parse_case_insensitive() {
        let hosts = HostsFile::parse("127.0.0.1 LocalHost MYHOST.Example.COM\n");
        assert!(hosts.lookup("localhost").is_some());
        assert!(hosts.lookup("LOCALHOST").is_some());
        assert!(hosts.lookup("myhost.example.com").is_some());
        assert!(hosts.lookup("MYHOST.EXAMPLE.COM").is_some());
    }

    #[test]
    fn parse_duplicate_hostname_accumulates() {
        let content = "\
127.0.0.1 localhost
::1 localhost
";
        let hosts = HostsFile::parse(content);
        let addrs = hosts.lookup("localhost").unwrap();
        assert_eq!(addrs.len(), 2);
        assert_eq!(addrs[0], IpAddr::from(Ipv4Addr::LOCALHOST));
        assert_eq!(addrs[1], IpAddr::from(Ipv6Addr::LOCALHOST));
    }

    #[test]
    fn lookup_not_found() {
        let hosts = HostsFile::parse("127.0.0.1 localhost\n");
        assert!(hosts.lookup("unknown.host").is_none());
    }

    #[test]
    fn parse_ignores_invalid_ips() {
        let content = "\
not-an-ip hostname
127.0.0.1 valid-host
999.999.999.999 also-invalid
";
        let hosts = HostsFile::parse(content);
        assert!(hosts.lookup("hostname").is_none());
        assert!(hosts.lookup("also-invalid").is_none());
        assert!(hosts.lookup("valid-host").is_some());
    }

    #[test]
    fn parse_inline_comments() {
        let hosts = HostsFile::parse("127.0.0.1 localhost # loopback address\n");
        let addrs = hosts.lookup("localhost").unwrap();
        assert_eq!(addrs, &[IpAddr::from(Ipv4Addr::LOCALHOST)]);
        // The comment text should not be treated as a hostname
        assert!(hosts.lookup("loopback").is_none());
    }

    #[test]
    fn parse_tabs_and_mixed_whitespace() {
        let hosts = HostsFile::parse("127.0.0.1\t\tlocalhost\t  myhost\n");
        assert!(hosts.lookup("localhost").is_some());
        assert!(hosts.lookup("myhost").is_some());
    }

    #[test]
    fn parse_empty_content() {
        let hosts = HostsFile::parse("");
        assert!(hosts.lookup("localhost").is_none());
    }
}
