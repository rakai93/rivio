# DNS Resolution

Asynchronous hostname resolution with automatic caching.

## What Is rivio-dns?

`rivio-dns` provides hostname resolution for the rivio runtime. It resolves
hostnames to socket addresses using native async UDP queries, the system
resolver, or a static mapping — all behind a common `DnsResolver` trait.

A thread-local DNS cache transparently accelerates repeated lookups. The cache
requires no manual setup: it activates on the first successful resolution and
evicts entries based on DNS TTL values.

## Resolver Types

| Resolver | Description |
|----------|-------------|
| `AsyncResolver` | Native async resolution over UDP with caching (production default) |
| `SystemResolver` | Delegates to the OS `getaddrinfo` (blocks the calling thread) |
| `FixedResolver` | Returns addresses from a static map (useful for tests) |

## AsyncResolver

The recommended resolver for production use. It sends DNS queries over UDP to
nameservers configured in `/etc/resolv.conf` (or a custom path), supports
configurable timeouts and retries, and automatically caches results.

### Builder Configuration

```rust,no_run
use std::time::Duration;
use rivio::prelude::*;
use rivio_dns::{AsyncResolver, DnsResolver};
use futures_util::StreamExt;

#[rivio::main]
async fn main() {
    let resolver = AsyncResolver::builder()
        .config_path("/etc/resolv.conf")
        .query_timeout(Duration::from_secs(3))
        .max_retries(2)
        .build();

    let mut addrs = resolver.resolve("example.com", 443);
    while let Some(result) = addrs.next().await {
        println!("resolved: {:?}", result.unwrap());
    }
}
```

| Option | Default | Description |
|--------|---------|-------------|
| `config_path` | `/etc/resolv.conf` | Path to the resolver configuration file |
| `query_timeout` | 5 seconds | Timeout for individual DNS queries |
| `max_retries` | 2 | Maximum retries per nameserver before moving to the next |

### How Resolution Works

1. Check the thread-local DNS cache for a valid (non-expired) entry.
2. On cache miss, read nameserver configuration from the config file.
3. Send A and AAAA queries over UDP to each nameserver in order.
4. On success, cache the results using the minimum TTL across all records.
5. Yield resolved socket addresses as a stream.

## DNS Cache

The DNS cache is thread-local and always available via `DnsCache::current()`.
It starts in an empty state with zero allocations and activates automatically
on the first insert.

### Automatic Lifecycle

```rust
use rivio::prelude::*;
use rivio_dns::DnsCache;

#[rivio::main]
async fn main() {
    // The cache already exists — no setup needed.
    // Access it through with_current:
    DnsCache::with_current(|cache| {
        // Optionally configure capacity (default: 256 entries):
        cache.set_capacity(512);
    });

    // After DNS resolution occurs, the cache is active.
    // Clear it explicitly if needed:
    DnsCache::with_current(|cache| cache.clear());
}
```

### Eviction

A background eviction task is spawned when the cache activates. It sleeps
until the next entry expires, then removes stale entries. When all entries
have expired, the eviction task exits and the cache resets to its empty state
(releasing all allocations). The eviction task does not prevent the executor
from shutting down — it is automatically cancelled when `block_on` returns.

### Cache API

| Method | Description |
|--------|-------------|
| `DnsCache::with_current(f)` | Provides unique access to the thread-local cache |
| `lookup(host)` | Returns cached addresses if the entry has not expired |
| `insert(host, addrs, ttl)` | Inserts or updates an entry; activates the cache if empty |
| `set_capacity(n)` | Sets the maximum number of entries (default: 256) |
| `clear()` | Drops all entries, cancels eviction, and resets to empty state |

## SystemResolver

Resolves hostnames using the operating system's `getaddrinfo`. This blocks the
calling thread, so it is best suited for simple tools or environments where
async UDP is unavailable.

```rust,no_run
use rivio::prelude::*;
use rivio_dns::{DnsResolver, SystemResolver};
use futures_util::StreamExt;

#[rivio::main]
async fn main() {
    let resolver = SystemResolver;
    let mut addrs = resolver.resolve("localhost", 8080);
    while let Some(result) = addrs.next().await {
        println!("{}", result.unwrap());
    }
}
```

## FixedResolver

Maps hostnames to addresses at compile time. Useful in tests to avoid network
dependencies:

```rust
use std::net::{IpAddr, Ipv4Addr};
use rivio::executor::Executor;
use rivio_dns::{DnsResolver, FixedResolver};
use futures_util::StreamExt;

let resolver = FixedResolver::from_iter([
    ("api.example.com", IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))),
]);

let executor = Executor::new().unwrap();
executor.block_on(async {
    let mut addrs = resolver.resolve("api.example.com", 443);
    let addr = addrs.next().await.unwrap().unwrap();
    assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)));
}).unwrap();
```

## Related Topics

- [HTTP](http.md) — the HTTP connector uses DNS resolution for hostname lookup
- [Networking](networking.md) — TCP connections that DNS resolves addresses for
- [Executor & Tasks](executor.md) — background tasks that power cache eviction
- [Timers & Signals](timers-signals.md) — timers used by the eviction loop

## External References

- [RFC 1035 — Domain Names (Implementation and Specification)](https://www.rfc-editor.org/rfc/rfc1035)
- [RFC 8484 — DNS Queries over HTTPS (DoH)](https://www.rfc-editor.org/rfc/rfc8484)
- [resolv.conf(5) man page](https://man7.org/linux/man-pages/man5/resolv.conf.5.html)
