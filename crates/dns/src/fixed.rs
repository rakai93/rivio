use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};

use error_stack::Report;
use futures_util::stream;

use crate::{DnsResolver, ResolveError};

/// Resolves hostnames from a fixed map of hostname to IP addresses.
///
/// This resolver is useful for tests and controlled environments where DNS
/// lookups should be deterministic and avoid network access.
///
/// # Examples
///
/// ```
/// use std::net::{IpAddr, Ipv4Addr};
///
/// use rivio::executor::Executor;
/// use futures_util::StreamExt;
/// use rivio_dns::{DnsResolver, FixedResolver};
///
/// let executor = Executor::new().unwrap();
/// executor.block_on(async {
///     let resolver = FixedResolver::new([
///         ("example.com".to_owned(), vec![IpAddr::from(Ipv4Addr::new(93, 184, 216, 34))]),
///     ]);
///
///     let mut addrs = resolver.resolve("example.com", 443);
///     let addr = addrs.next().await.unwrap().unwrap();
///     assert_eq!(addr, "93.184.216.34:443".parse().unwrap());
/// }).unwrap();
/// ```
/// ```
#[derive(Debug, Clone, Default)]
pub struct FixedResolver {
    map: HashMap<String, Vec<IpAddr>>,
}

impl FixedResolver {
    /// Creates a new resolver from a hostname-to-IPs map.
    pub fn new(map: impl Into<HashMap<String, Vec<IpAddr>>>) -> Self {
        Self { map: map.into() }
    }

    /// Creates a resolver that maps `localhost` to `127.0.0.1`.
    pub fn localhost_v4() -> Self {
        Self::new([("localhost".to_owned(), vec![IpAddr::from([127, 0, 0, 1])])])
    }
}

impl DnsResolver for FixedResolver {
    type Resolve<'a> = stream::Iter<std::vec::IntoIter<Result<SocketAddr, Report<ResolveError>>>>;

    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> Self::Resolve<'a> {
        let items = match self.map.get(host) {
            Some(ips) => {
                tracing::trace!(host, ?ips, "Resolved hostname from fixed map");
                ips.iter()
                    .map(|ip| Ok(SocketAddr::from((*ip, port))))
                    .collect()
            }
            None => {
                tracing::trace!(host, "Hostname not found in fixed map");
                vec![Err(Report::new(ResolveError::Failed(host.to_owned())))]
            }
        };
        stream::iter(items)
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use futures_util::StreamExt;
    use rivio::executor::Executor;

    use super::*;

    #[test]
    fn resolves_configured_host() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = FixedResolver::new([(
                    "example.com".to_owned(),
                    vec![
                        IpAddr::from(Ipv4Addr::new(1, 2, 3, 4)),
                        IpAddr::from(Ipv4Addr::new(5, 6, 7, 8)),
                    ],
                )]);

                let mut stream = resolver.resolve("example.com", 443);
                let mut addrs = Vec::new();
                while let Some(result) = stream.next().await {
                    addrs.push(result.unwrap());
                }

                assert_eq!(addrs.len(), 2);
                assert_eq!(addrs[0], SocketAddr::from(([1, 2, 3, 4], 443)));
                assert_eq!(addrs[1], SocketAddr::from(([5, 6, 7, 8], 443)));
            })
            .unwrap();
    }

    #[test]
    fn returns_error_for_unknown_host() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = FixedResolver::new([(
                    "known.com".to_owned(),
                    vec![IpAddr::from([1, 1, 1, 1])],
                )]);

                let mut stream = resolver.resolve("unknown.com", 80);
                let mut results = Vec::new();
                while let Some(result) = stream.next().await {
                    results.push(result);
                }

                assert_eq!(results.len(), 1);
                assert!(results[0].is_err());
            })
            .unwrap();
    }

    #[test]
    fn localhost_v4_resolves_to_loopback() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = FixedResolver::localhost_v4();

                let mut stream = resolver.resolve("localhost", 3000);
                let mut addrs = Vec::new();
                while let Some(result) = stream.next().await {
                    addrs.push(result.unwrap());
                }

                assert_eq!(addrs, vec![SocketAddr::from(([127, 0, 0, 1], 3000))]);
            })
            .unwrap();
    }

    #[test]
    fn default_resolver_has_empty_map() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = FixedResolver::default();

                let mut stream = resolver.resolve("anything.com", 80);
                let mut results = Vec::new();
                while let Some(result) = stream.next().await {
                    results.push(result);
                }

                assert_eq!(results.len(), 1);
                assert!(results[0].is_err());
            })
            .unwrap();
    }
}
