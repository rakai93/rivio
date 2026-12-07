use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use bytes::Buf;
use error_stack::Report;
use futures_util::Stream;
use futures_util::future::LocalBoxFuture;
use rivio::net::UdpSocket;
use rivio::op_chain::ChainableOps;
use rivio::uring::Ipv4SocketAddr;
use rivio::uring::memory::cursor::Cursor;
use rivio::uring::utils::MutCell;

use crate::cache::DnsCache;
use crate::config::ResolverConfig;
use crate::hosts::HostsFile;
use crate::query::{self, ResolvedRecord};
use crate::{DnsResolver, ResolveError};

/// A native asynchronous DNS resolver using rivio's UDP sockets.
///
/// Resolves hostnames by first checking a local hosts file (default:
/// `/etc/hosts`) and then, on miss, sending DNS queries over UDP to
/// configured nameservers with configurable timeouts, retries, and
/// TTL-based caching.
///
/// The resolver reads its configuration (nameservers, search domains) lazily
/// from a resolv.conf file on the first call to [`resolve`](DnsResolver::resolve).
///
/// # Examples
///
/// ```no_run
/// use std::time::Duration;
///
/// use rivio::executor::Executor;
/// use futures_util::StreamExt;
/// use rivio_dns::{AsyncResolver, DnsResolver};
///
/// let executor = Executor::new().unwrap();
/// executor.block_on(async {
///     let resolver = AsyncResolver::builder()
///         .query_timeout(Duration::from_secs(2))
///         .build();
///
///     let mut addrs = resolver.resolve("example.com", 443);
///     while let Some(result) = addrs.next().await {
///         println!("resolved: {:?}", result);
///     }
/// }).unwrap();
/// ```
#[derive(Debug)]
pub struct AsyncResolver {
    config_path: PathBuf,
    hosts_path: PathBuf,
    hosts: MutCell<Option<CachedHostsFile>>,
    query_timeout: Duration,
    max_retries: u8,
}

#[derive(Debug, Clone)]
struct CachedHostsFile {
    hosts: HostsFile,
    mtime: SystemTime,
}

impl AsyncResolver {
    /// Creates a builder for configuring an `AsyncResolver`.
    pub fn builder() -> AsyncResolverBuilder {
        AsyncResolverBuilder::default()
    }

    /// Creates a new resolver with default configuration (reads `/etc/resolv.conf`).
    pub fn new() -> Self {
        Self::builder().build()
    }
}

impl Default for AsyncResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl DnsResolver for AsyncResolver {
    type Resolve<'a> = AsyncResolveStream<'a>;

    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> Self::Resolve<'a> {
        AsyncResolveStream::new(
            host,
            port,
            &self.config_path,
            &self.hosts_path,
            &self.hosts,
            self.query_timeout,
            self.max_retries,
        )
    }
}

/// Builder for configuring an [`AsyncResolver`].
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use rivio::executor::Executor;
/// use rivio_dns::AsyncResolver;
///
/// let executor = Executor::new().unwrap();
/// executor.block_on(async {
///     let resolver = AsyncResolver::builder()
///         .config_path("/etc/resolv.conf")
///         .hosts_path("/etc/hosts")
///         .query_timeout(Duration::from_secs(3))
///         .max_retries(3)
///         .build();
/// }).unwrap();
/// ```
#[derive(Debug)]
pub struct AsyncResolverBuilder {
    config_path: PathBuf,
    hosts_path: PathBuf,
    query_timeout: Duration,
    max_retries: u8,
}

impl Default for AsyncResolverBuilder {
    fn default() -> Self {
        Self {
            config_path: PathBuf::from("/etc/resolv.conf"),
            hosts_path: PathBuf::from("/etc/hosts"),
            query_timeout: Duration::from_secs(5),
            max_retries: 2,
        }
    }
}

impl AsyncResolverBuilder {
    /// Sets the path to the resolv.conf file.
    pub fn config_path(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.config_path = path.into();
        self
    }

    /// Sets the path to the hosts file (default: `/etc/hosts`).
    ///
    /// The hosts file is checked before performing any DNS queries. Entries
    /// found in the hosts file are returned immediately without network I/O.
    pub fn hosts_path(&mut self, path: impl Into<PathBuf>) -> &mut Self {
        self.hosts_path = path.into();
        self
    }

    /// Sets the timeout for individual DNS queries.
    pub fn query_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.query_timeout = timeout;
        self
    }

    /// Sets the maximum number of retries per nameserver.
    pub fn max_retries(&mut self, retries: u8) -> &mut Self {
        self.max_retries = retries;
        self
    }

    /// Builds the resolver.
    ///
    /// Configuration reading (resolv.conf and hosts file) happens lazily on
    /// the first call to [`resolve`](DnsResolver::resolve). The resolver uses
    /// the thread-local [`DnsCache`] to avoid redundant DNS lookups.
    pub fn build(&mut self) -> AsyncResolver {
        AsyncResolver {
            config_path: std::mem::take(&mut self.config_path),
            hosts_path: std::mem::take(&mut self.hosts_path),
            hosts: MutCell::new(None),
            query_timeout: self.query_timeout,
            max_retries: self.max_retries,
        }
    }
}

/// The stream returned by [`AsyncResolver::resolve`].
///
/// Yields socket addresses as DNS responses arrive. On the first poll, it
/// checks the hosts file, then the DNS cache, and finally performs a network
/// lookup if neither has a match.
pub struct AsyncResolveStream<'a> {
    state: StreamState<'a>,
}

enum StreamState<'a> {
    /// Initial state: will check hosts file, then cache, or start async resolution.
    Init {
        host: &'a str,
        port: u16,
        config_path: &'a Path,
        hosts_path: &'a Path,
        hosts_cache: &'a MutCell<Option<CachedHostsFile>>,
        query_timeout: Duration,
        max_retries: u8,
    },
    /// Yielding cached results.
    Cached {
        addrs: std::vec::IntoIter<SocketAddr>,
    },
    /// Performing async DNS lookup.
    Resolving(LocalBoxFuture<'a, ResolveResult>),
    /// Stream has completed.
    Done,
}

type ResolveResult = Result<Vec<SocketAddr>, Report<ResolveError>>;

impl<'a> AsyncResolveStream<'a> {
    fn new(
        host: &'a str,
        port: u16,
        config_path: &'a Path,
        hosts_path: &'a Path,
        hosts_cache: &'a MutCell<Option<CachedHostsFile>>,
        query_timeout: Duration,
        max_retries: u8,
    ) -> Self {
        Self {
            state: StreamState::Init {
                host,
                port,
                config_path,
                hosts_path,
                hosts_cache,
                query_timeout,
                max_retries,
            },
        }
    }
}

impl Stream for AsyncResolveStream<'_> {
    type Item = Result<SocketAddr, Report<ResolveError>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match &mut self.state {
                StreamState::Init { .. } => {
                    // Take ownership of init state
                    let old_state = std::mem::replace(&mut self.state, StreamState::Done);
                    let StreamState::Init {
                        host,
                        port,
                        config_path,
                        hosts_path,
                        hosts_cache,
                        query_timeout,
                        max_retries,
                    } = old_state
                    else {
                        unreachable!()
                    };

                    // Check hosts file first (synchronous lookup from cached parse)
                    if let Some(addrs) = lookup_in_hosts_cache(hosts_cache, host) {
                        let socket_addrs: Vec<SocketAddr> = addrs
                            .into_iter()
                            .map(|ip| SocketAddr::new(ip, port))
                            .collect();
                        self.state = StreamState::Cached {
                            addrs: socket_addrs.into_iter(),
                        };
                        continue;
                    }

                    // Check DNS cache
                    let cached_entry = DnsCache::with_current(|cache| cache.lookup(host));
                    if let Some(addrs) = cached_entry {
                        let socket_addrs: Vec<SocketAddr> = addrs
                            .into_addrs()
                            .into_iter()
                            .map(|ip| SocketAddr::new(ip, port))
                            .collect();
                        self.state = StreamState::Cached {
                            addrs: socket_addrs.into_iter(),
                        };
                        continue;
                    }

                    // Cache miss — clone into owned data for the boxed future
                    let fut = do_resolve(
                        host,
                        port,
                        config_path,
                        hosts_path,
                        hosts_cache,
                        query_timeout,
                        max_retries,
                    );
                    self.state = StreamState::Resolving(Box::pin(fut));
                    continue;
                }
                StreamState::Cached { addrs } => match addrs.next() {
                    Some(addr) => return Poll::Ready(Some(Ok(addr))),
                    None => {
                        self.state = StreamState::Done;
                        return Poll::Ready(None);
                    }
                },
                StreamState::Resolving(fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(addrs)) => {
                        self.state = StreamState::Cached {
                            addrs: addrs.into_iter(),
                        };
                        continue;
                    }
                    Poll::Ready(Err(e)) => {
                        self.state = StreamState::Done;
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Pending => return Poll::Pending,
                },
                StreamState::Done => return Poll::Ready(None),
            }
        }
    }
}

/// Checks the hosts file cache synchronously. Returns matching addresses if
/// the host is found in a previously-parsed hosts file.
fn lookup_in_hosts_cache(
    cache: &MutCell<Option<CachedHostsFile>>,
    host: &str,
) -> Option<Vec<IpAddr>> {
    let borrow = cache.borrow_mut();
    borrow
        .as_ref()
        .and_then(|cached| cached.hosts.lookup(host).map(|addrs| addrs.to_vec()))
}

/// Performs the actual DNS resolution over UDP, with hosts file fallback.
async fn do_resolve(
    host: &str,
    port: u16,
    config_path: &Path,
    hosts_path: &Path,
    hosts_cache: &MutCell<Option<CachedHostsFile>>,
    query_timeout: Duration,
    max_retries: u8,
) -> ResolveResult {
    // Try loading/refreshing the hosts file and looking up the host
    if let Some(addrs) = load_and_lookup_hosts(hosts_cache, hosts_path, host).await {
        return Ok(addrs
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect());
    }

    // Read config lazily
    let config = match ResolverConfig::from_file(config_path).await {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("Failed to read resolver config, using defaults: {e}");
            ResolverConfig::default()
        }
    };

    // Generate a transaction ID
    #[allow(clippy::cast_possible_truncation)]
    let tx_id = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u16)
        ^ (host.len() as u16);

    // Build queries for A and AAAA
    let a_query = query::build_a_query(host, tx_id)?;
    let aaaa_query = query::build_aaaa_query(host, tx_id.wrapping_add(1))?;

    // Bind a UDP socket for queries
    let socket = UdpSocket::bind(Ipv4SocketAddr::new(Ipv4Addr::UNSPECIFIED, 0))
        .await
        .map_err(|_| Report::new(ResolveError::Io))?;

    let mut all_records: Vec<ResolvedRecord> = Vec::new();

    // Try each nameserver
    for ns in &config.nameservers {
        for attempt in 0..=max_retries {
            // Send A query
            let ns_v4 = match ns.ip() {
                IpAddr::V4(v4) => Ipv4SocketAddr::new(v4, ns.port()),
                // TODO: Skip IPv6 nameservers for now (IPv4 socket)
                IpAddr::V6(_) => continue,
            };

            if let Err(e) = socket
                .send_to(Cursor::new(a_query.clone()), ns_v4)
                .timeout(query_timeout)
                .await
            {
                tracing::warn!(host, %ns, "Failed to send A query: {e}");
            } else {
                let recv_buf = Cursor::new(vec![0u8; 512]);
                if let Ok((buf, _)) = socket.recv_from(recv_buf).timeout(query_timeout).await
                    && let Ok(records) = query::parse_response(buf.chunk())
                {
                    all_records.extend(records);
                }
            }

            // Send AAAA query
            if let Err(e) = socket
                .send_to(Cursor::new(aaaa_query.clone()), ns_v4)
                .timeout(query_timeout)
                .await
            {
                tracing::warn!(host, %ns, "Failed to send AAAA query: {e}");
            } else {
                let recv_buf = Cursor::new(vec![0u8; 512]);
                if let Ok((buf, _)) = socket.recv_from(recv_buf).timeout(query_timeout).await
                    && let Ok(records) = query::parse_response(buf.chunk())
                {
                    all_records.extend(records);
                }
            }

            if !all_records.is_empty() {
                break;
            }

            if attempt < max_retries {
                tracing::debug!(host, attempt, "DNS query attempt failed, retrying");
            }
        }

        if !all_records.is_empty() {
            break;
        }
    }

    socket
        .close()
        .await
        .map_err(|_| Report::new(ResolveError::Io))?;

    if all_records.is_empty() {
        return Err(Report::new(ResolveError::Failed(host.to_owned())));
    }

    // Cache the results with the minimum TTL
    let addrs: Vec<IpAddr> = all_records.iter().map(|r| r.addr).collect();
    let min_ttl = all_records
        .iter()
        .map(|r| r.ttl)
        .min()
        .unwrap_or(Duration::from_secs(60));

    DnsCache::with_current(|cache| cache.insert(host.into(), addrs.clone(), min_ttl));

    Ok(addrs
        .into_iter()
        .map(|ip| SocketAddr::new(ip, port))
        .collect())
}

/// Loads (or refreshes) the hosts file and looks up the given hostname.
///
/// On first call, reads and parses the hosts file. On subsequent calls,
/// checks the file's mtime — if unchanged, uses the cached parse.
/// Returns `None` if the host is not found or the file cannot be read.
async fn load_and_lookup_hosts(
    cache: &MutCell<Option<CachedHostsFile>>,
    hosts_path: &Path,
    host: &str,
) -> Option<Vec<IpAddr>> {
    // Stat the file for mtime (synchronous — single cheap syscall)
    let mtime = std::fs::metadata(hosts_path)
        .and_then(|m| m.modified())
        .ok()?;

    // Check if cache is still valid
    {
        let borrow = cache.borrow_mut();
        if let Some(cached) = borrow.as_ref()
            && cached.mtime == mtime
        {
            return cached.hosts.lookup(host).map(|addrs| addrs.to_vec());
        }
    }

    // Cache miss or stale — read and parse the file
    let hosts = match HostsFile::from_file(hosts_path).await {
        Ok(h) => h,
        Err(e) => {
            tracing::debug!("Failed to read hosts file, skipping: {e}");
            return None;
        }
    };

    let result = hosts.lookup(host).map(|addrs| addrs.to_vec());
    *cache.borrow_mut() = Some(CachedHostsFile { hosts, mtime });
    result
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use rivio::executor::Executor;

    use super::*;

    #[test]
    fn builder_default_values() {
        let builder = AsyncResolverBuilder::default();
        assert_eq!(builder.config_path, Path::new("/etc/resolv.conf"));
        assert_eq!(builder.hosts_path, Path::new("/etc/hosts"));
        assert_eq!(builder.query_timeout, Duration::from_secs(5));
        assert_eq!(builder.max_retries, 2);
    }

    #[test]
    fn builder_custom_values() {
        let resolver = AsyncResolver::builder()
            .config_path("/custom/resolv.conf")
            .hosts_path("/custom/hosts")
            .query_timeout(Duration::from_secs(10))
            .max_retries(5)
            .build();

        assert_eq!(resolver.config_path, Path::new("/custom/resolv.conf"));
        assert_eq!(resolver.hosts_path, Path::new("/custom/hosts"));
        assert_eq!(resolver.query_timeout, Duration::from_secs(10));
        assert_eq!(resolver.max_retries, 5);
    }

    #[test]
    fn new_creates_default_resolver() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = AsyncResolver::new();
                assert_eq!(resolver.config_path, Path::new("/etc/resolv.conf"));
                assert_eq!(resolver.hosts_path, Path::new("/etc/hosts"));
            })
            .unwrap();
    }

    #[test]
    fn resolver_implements_debug() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = AsyncResolver::new();
                let debug = format!("{:?}", resolver);
                assert!(debug.contains("AsyncResolver"));
                assert!(debug.contains("/etc/resolv.conf"));
            })
            .unwrap();
    }
}
