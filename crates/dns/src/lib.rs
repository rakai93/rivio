//! Asynchronous DNS resolution for the rivio runtime.
//!
//! This crate provides the [`DnsResolver`] trait and multiple implementations:
//!
//! - [`AsyncResolver`] — native async resolver that checks `/etc/hosts` first,
//!   then uses UDP sockets with caching for DNS queries (default)
//! - [`SystemResolver`] — resolves hostnames via the system's `getaddrinfo` (blocking in place)
//! - [`FixedResolver`] — resolves hostnames from a static map (useful for tests)
//!
//! # Examples
//!
//! ```
//! use std::net::SocketAddr;
//!
//! use rivio::executor::Executor;
//! use futures_util::StreamExt;
//! use rivio_dns::{DnsResolver, SystemResolver};
//!
//! let executor = Executor::new().unwrap();
//! executor.block_on(async {
//!     let resolver = SystemResolver;
//!     let mut addrs = resolver.resolve("localhost", 80);
//!     while let Some(result) = addrs.next().await {
//!         let addr: SocketAddr = result.unwrap();
//!         assert!(addr.ip().is_loopback());
//!         assert!(addr.port() == 80);
//!     }
//! }).unwrap();
//! ```

mod async_resolver;
mod cache;
mod config;
mod fixed;
mod hosts;
mod query;
mod system;

use std::fmt::Debug;
use std::net::SocketAddr;

use error_stack::Report;
use futures_util::Stream;

pub use self::async_resolver::{AsyncResolver, AsyncResolverBuilder};
pub use self::cache::DnsCache;
pub use self::config::{DEFAULT_NAMESERVER, ResolverConfig};
pub use self::fixed::FixedResolver;
pub use self::hosts::HostsFile;
pub use self::system::SystemResolver;

/// Errors that can occur during hostname resolution.
#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    /// The resolver could not resolve the given hostname.
    #[error("failed to resolve hostname: {0}")]
    Failed(String),
    /// An I/O error occurred during resolution.
    #[error("I/O error during DNS resolution")]
    Io,
    /// Failed to read or parse the resolver configuration file.
    #[error("failed to read resolver configuration")]
    Config,
    /// The hostname is not a valid DNS name.
    #[error("invalid DNS name")]
    InvalidName,
    /// Failed to build a DNS query packet.
    #[error("failed to build DNS query")]
    QueryBuild,
    /// Failed to parse a DNS response packet.
    #[error("failed to parse DNS response")]
    ResponseParse,
}

/// Trait implemented by hostname resolvers.
///
/// Resolvers return a [`Stream`] of socket addresses. This allows synchronous
/// resolvers (like [`SystemResolver`]) to return all addresses immediately,
/// while async resolvers can yield addresses as DNS responses arrive.
///
/// # Examples
///
/// ```
/// use std::fmt::Debug;
/// use std::net::SocketAddr;
///
/// use error_stack::Report;
/// use futures_util::Stream;
/// use rivio_dns::{DnsResolver, ResolveError};
///
/// fn print_resolver_type<R: DnsResolver>(resolver: &R) {
///     println!("Resolver: {:?}", resolver);
/// }
/// ```
pub trait DnsResolver: Debug + 'static {
    /// The stream type returned by [`resolve`](DnsResolver::resolve).
    type Resolve<'a>: Stream<Item = Result<SocketAddr, Report<ResolveError>>> + Unpin + 'a
    where
        Self: 'a;

    /// Resolves `host` and `port` into a stream of socket addresses.
    ///
    /// The returned stream yields one [`SocketAddr`] per resolved address.
    /// For synchronous resolvers, all items are immediately available.
    /// For async resolvers, items arrive as DNS responses come in.
    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> Self::Resolve<'a>;
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use rivio::executor::Executor;

    use super::*;

    #[test]
    fn system_resolver_implements_dns_resolver() {
        fn assert_resolver<R: DnsResolver>(_r: &R) {}
        assert_resolver(&SystemResolver);
    }

    #[test]
    fn fixed_resolver_implements_dns_resolver() {
        fn assert_resolver<R: DnsResolver>(_r: &R) {}
        assert_resolver(&FixedResolver::default());
    }

    #[test]
    fn system_resolver_resolves_localhost() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                let resolver = SystemResolver;
                let mut stream = resolver.resolve("localhost", 8080);

                let mut addrs = Vec::new();
                while let Some(result) = stream.next().await {
                    addrs.push(result.unwrap());
                }

                assert!(
                    !addrs.is_empty(),
                    "localhost should resolve to at least one address"
                );
                for addr in &addrs {
                    assert_eq!(addr.port(), 8080);
                }
            })
            .unwrap();
    }
}
