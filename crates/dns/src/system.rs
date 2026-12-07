use std::net::{SocketAddr, ToSocketAddrs};

use error_stack::Report;
use futures_util::stream;

use crate::{DnsResolver, ResolveError};

/// Resolves hostnames using the system's `getaddrinfo` implementation.
///
/// This resolver calls [`ToSocketAddrs`] in place, which blocks the current
/// thread until resolution completes. It is suitable for simple use cases and
/// as a fallback when an async resolver is not available.
///
/// # Examples
///
/// ```
/// use rivio::executor::Executor;
/// use futures_util::StreamExt;
/// use rivio_dns::{DnsResolver, SystemResolver};
///
/// let executor = Executor::new().unwrap();
/// executor.block_on(async {
///     let resolver = SystemResolver;
///     let mut addrs = resolver.resolve("localhost", 80);
///     while let Some(result) = addrs.next().await {
///         let addr = result.unwrap();
///         assert_eq!(addr.port(), 80);
///     }
/// }).unwrap();
/// ```
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemResolver;

impl DnsResolver for SystemResolver {
    type Resolve<'a> = stream::Iter<std::vec::IntoIter<Result<SocketAddr, Report<ResolveError>>>>;

    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> Self::Resolve<'a> {
        let items = match (host, port).to_socket_addrs() {
            Ok(addrs) => addrs.map(Ok).collect(),
            Err(_) => {
                vec![Err(Report::new(ResolveError::Failed(host.to_owned())))]
            }
        };
        stream::iter(items)
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use futures_util::StreamExt;
    use rivio::executor::Executor;

    use super::*;

    #[test]
    fn resolves_localhost() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = SystemResolver;
                let mut stream = resolver.resolve("localhost", 9090);

                let mut addrs = Vec::new();
                while let Some(result) = stream.next().await {
                    addrs.push(result.unwrap());
                }

                assert!(
                    !addrs.is_empty(),
                    "localhost should resolve to at least one address"
                );
                for addr in &addrs {
                    assert_eq!(addr.port(), 9090);
                    assert!(
                        addr.ip() == IpAddr::from([127, 0, 0, 1])
                            || addr.ip() == IpAddr::from([0, 0, 0, 0, 0, 0, 0, 1]),
                        "expected loopback address, got {}",
                        addr.ip()
                    );
                }
            })
            .unwrap();
    }

    #[test]
    fn returns_error_for_invalid_host() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = SystemResolver;
                let mut stream = resolver.resolve("this.host.does.not.exist.invalid", 80);

                let mut results = Vec::new();
                while let Some(result) = stream.next().await {
                    results.push(result);
                }

                assert_eq!(
                    results.len(),
                    1,
                    "invalid host should yield exactly one error"
                );
                assert!(results[0].is_err());
            })
            .unwrap();
    }
}
