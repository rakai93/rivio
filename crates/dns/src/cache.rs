use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::net::IpAddr;
use std::time::{Duration, Instant};

use rivio::channel::oneshot;
use rivio::executor::TaskHandle;
use rivio::time;
use rivio::uring::utils::MutCell;

const DEFAULT_CAPACITY: usize = 256;

thread_local! {
    static CURRENT: MutCell<DnsCache> = const { MutCell::new(DnsCache::new()) };
}

/// A thread-local DNS cache with TTL-based expiration and background eviction.
///
/// Each entry stores all resolved addresses and the earliest expiry time
/// (the minimum TTL across all responses for that hostname).
///
/// The cache always exists per-thread and starts in an empty state without
/// allocations. On the first [`insert`](Self::insert), the cache activates —
/// allocating its internal storage and spawning a background eviction task on
/// the current executor.
///
/// When all entries expire naturally, or when [`clear`](Self::clear) is called,
/// the cache resets to its empty state and all allocations are released.
///
/// Access the cache through [`with_current`](Self::with_current) which provides
/// unique access to the thread-local instance.
pub struct DnsCache {
    active: Option<ActiveCache>,
    capacity: usize,
}

struct ActiveCache {
    entries: HashMap<String, CacheEntry>,
    /// Min-heap keyed by expiry time for efficient "next to expire" queries.
    expiry_queue: BinaryHeap<Reverse<ExpiryEntry>>,
    wake_sender: Option<oneshot::Sender<()>>,
    /// Held so that dropping `ActiveCache` cancels the eviction task.
    _eviction_task: Option<TaskHandle<'static, ()>>,
}

/// A cache entry returned by [`DnsCache::lookup`].
///
/// An entry contains the resolved addresses as well as the expiration timestamp.
#[derive(Debug, Clone)]
pub struct CacheEntry {
    addrs: Vec<IpAddr>,
    expires_at: Instant,
}

#[derive(Clone, PartialEq, Eq)]
struct ExpiryEntry {
    expires_at: Instant,
    host: String,
}

impl PartialOrd for ExpiryEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ExpiryEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.expires_at.cmp(&other.expires_at)
    }
}

impl DnsCache {
    /// Creates an empty cache with no allocations.
    const fn new() -> Self {
        Self {
            active: None,
            capacity: DEFAULT_CAPACITY,
        }
    }

    /// Provides unique access to the thread-local DNS cache.
    ///
    /// The closure receives a mutable reference to the cache. Only one access
    /// can be active at a time (enforced at runtime by the thread-local
    /// [`MutCell`]).
    ///
    /// # Panics
    ///
    /// Panics if called re-entrantly (e.g. from within another `with_current`
    /// closure on the same thread).
    pub fn with_current<R>(f: impl FnOnce(&mut DnsCache) -> R) -> R {
        CURRENT.with(|cell| f(&mut cell.borrow_mut()))
    }

    /// Sets the maximum number of cached entries.
    ///
    /// The default capacity is 256. If the new capacity is smaller than the
    /// current number of entries, the oldest entries (by expiry time) are
    /// evicted immediately.
    pub fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;

        if let Some(ref mut active) = self.active {
            while active.entries.len() > capacity {
                evict_oldest(active);
            }
        }
    }

    /// Looks up a hostname in the cache, returning only addresses whose
    /// TTL has not yet expired.
    pub fn lookup(&self, host: &str) -> Option<CacheEntry> {
        let active = self.active.as_ref()?;
        let entry = active.entries.get(host)?;
        if Instant::now() >= entry.expires_at {
            None
        } else {
            Some(entry.clone())
        }
    }

    /// Inserts or updates a cache entry. The `ttl` should be the minimum TTL
    /// across all resolved records.
    ///
    /// On the first call, this activates the cache: internal storage is
    /// allocated and a background eviction task is spawned on the current
    /// executor.
    ///
    /// # Panics
    ///
    /// Panics if called outside of an executor (required for the eviction task).
    pub fn insert(&mut self, host: String, addrs: Vec<IpAddr>, ttl: Duration) {
        let expires_at = Instant::now() + ttl;

        // Activate the cache on first insert
        if self.active.is_none() {
            let handle = rivio::spawn_background(eviction_loop());

            self.active = Some(ActiveCache {
                entries: HashMap::new(),
                expiry_queue: BinaryHeap::new(),
                wake_sender: None,
                _eviction_task: Some(handle),
            });
        }

        let capacity = self.capacity;
        let active = self.active.as_mut().expect("just activated");
        let contains_entry = active.entries.contains_key(&*host);

        // Evict oldest entry if at capacity and this is a new key
        if active.entries.len() >= capacity && !contains_entry {
            evict_oldest(active);
        }

        let existing_earliest = active.expiry_queue.peek().map(|Reverse(e)| e.expires_at);
        let is_sooner = match existing_earliest {
            Some(existing) => expires_at < existing,
            None => true,
        };

        // Add to expiry queue
        active.expiry_queue.push(Reverse(ExpiryEntry {
            expires_at,
            host: host.clone(),
        }));

        active
            .entries
            .insert(host, CacheEntry { addrs, expires_at });

        // Wake the eviction task if this entry expires sooner than all others
        if is_sooner && let Some(tx) = active.wake_sender.take() {
            let _ = tx.send(());
        }
    }

    /// Clears all cached entries and releases all allocations.
    ///
    /// The eviction task is cancelled and the cache returns to its initial
    /// empty state. Subsequent calls to [`lookup`](Self::lookup) will return
    /// `None` until new entries are inserted.
    pub fn clear(&mut self) {
        self.active = None;
    }
}

impl std::fmt::Debug for DnsCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let entries = self.active.as_ref().map_or(0, |a| a.entries.len());
        f.debug_struct("DnsCache")
            .field("entries", &entries)
            .field("capacity", &self.capacity)
            .finish()
    }
}

impl CacheEntry {
    /// Iterates over the IP addresses belonging to this entry.
    #[inline]
    pub fn iter_addrs(&self) -> std::slice::Iter<'_, IpAddr> {
        self.addrs.iter()
    }

    /// Unwraps the inner list of addresses.
    ///
    /// More efficient than [`CacheEntry::addrs`], useful if the object is not needed anymore.
    #[inline]
    pub fn into_addrs(self) -> Vec<IpAddr> {
        self.addrs
    }

    /// Returns the instant at which this entry expires.
    ///
    /// New requests to lookup the hostname associated with this entry will result in another
    /// DNS query.
    #[inline]
    pub fn expires_at(&self) -> Instant {
        self.expires_at
    }
}

fn evict_oldest(active: &mut ActiveCache) {
    let Reverse(entry) = active
        .expiry_queue
        .pop()
        .expect("evict called on empty queue");
    active.entries.remove(&entry.host);
}

/// Resets the cache to its empty state when dropped.
///
/// Created at the start of the eviction loop so that cancellation (e.g. when
/// `block_on` exits) automatically deactivates the cache, allowing a
/// subsequent executor run to reactivate it with a fresh eviction task.
struct DeactivateOnDrop;

impl Drop for DeactivateOnDrop {
    fn drop(&mut self) {
        CURRENT.with(|cell| {
            cell.borrow_mut().active = None;
        });
    }
}

async fn eviction_loop() {
    let _bomb = DeactivateOnDrop;

    loop {
        let sleep_duration = CURRENT.with(|cell| {
            let cache = cell.borrow_mut();
            let active = cache.active.as_ref()?;
            Some(
                active
                    .expiry_queue
                    .peek()
                    .map(|Reverse(e)| e.expires_at.saturating_duration_since(Instant::now())),
            )
        });

        let Some(sleep_duration) = sleep_duration else {
            // Cache was deactivated externally
            return;
        };

        let (tx, rx) = oneshot::channel();
        CURRENT.with(|cell| {
            let mut cache = cell.borrow_mut();
            if let Some(ref mut active) = cache.active {
                active.wake_sender = Some(tx);
            }
        });

        match sleep_duration {
            Some(duration) if !duration.is_zero() => {
                let _ = time::timeout(duration, rx).await;
            }
            Some(_) => {
                // Duration is zero, evict immediately
            }
            None => {
                // No valid entries in the queue, wait until an insert wakes us
                let _ = rx.await;
            }
        }

        // Evict expired entries
        let should_deactivate = CURRENT.with(|cell| {
            let mut cache = cell.borrow_mut();
            let Some(ref mut active) = cache.active else {
                return true;
            };

            let now = Instant::now();
            while let Some(Reverse(entry)) = active.expiry_queue.peek() {
                if entry.expires_at > now {
                    break;
                }
                let Reverse(entry) = active.expiry_queue.pop().unwrap();
                active.entries.remove(&entry.host);
            }

            active.entries.is_empty()
        });

        // If all entries have been evicted, reset to empty state
        if should_deactivate {
            CURRENT.with(|cell| cell.borrow_mut().active = None);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use rivio::executor::Executor;

    use super::*;

    #[test_log::test]
    fn test_current_always_returns_cache() {
        DnsCache::with_current(|_cache| {
            // Should not panic, always available
        });
    }

    #[test_log::test]
    fn test_empty_cache_lookup_returns_none() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear(); // ensure clean state
                    assert!(cache.lookup("example.com").is_none());
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_insert_activates_cache() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.insert(
                        "example.com".into(),
                        vec![IpAddr::from([1, 2, 3, 4])],
                        Duration::from_secs(300),
                    );

                    let entry = cache.lookup("example.com").unwrap();
                    assert_eq!(entry.into_addrs(), vec![IpAddr::from([1, 2, 3, 4])]);
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_clear_resets_to_empty() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.insert(
                        "example.com".into(),
                        vec![IpAddr::from([1, 2, 3, 4])],
                        Duration::from_secs(300),
                    );

                    cache.clear();
                    assert!(cache.lookup("example.com").is_none());
                    assert!(cache.active.is_none());
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_expired_entry_returns_none() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.insert(
                        "example.com".into(),
                        vec![IpAddr::from([1, 2, 3, 4])],
                        Duration::ZERO,
                    );

                    assert!(
                        cache.lookup("example.com").is_none(),
                        "expired entry should not be returned"
                    );
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_respects_capacity() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.set_capacity(2);
                    cache.insert(
                        "a.com".into(),
                        vec![IpAddr::from([1, 1, 1, 1])],
                        Duration::from_secs(10),
                    );
                    cache.insert(
                        "b.com".into(),
                        vec![IpAddr::from([2, 2, 2, 2])],
                        Duration::from_secs(20),
                    );
                    cache.insert(
                        "c.com".into(),
                        vec![IpAddr::from([3, 3, 3, 3])],
                        Duration::from_secs(30),
                    );

                    assert!(cache.lookup("c.com").is_some());
                    assert!(cache.lookup("b.com").is_some());
                    assert!(
                        cache.lookup("a.com").is_none(),
                        "earliest-expiring entry should be evicted at capacity"
                    );
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_set_capacity_shrinks() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.set_capacity(10);
                    cache.insert(
                        "a.com".into(),
                        vec![IpAddr::from([1, 1, 1, 1])],
                        Duration::from_secs(10),
                    );
                    cache.insert(
                        "b.com".into(),
                        vec![IpAddr::from([2, 2, 2, 2])],
                        Duration::from_secs(20),
                    );
                    cache.insert(
                        "c.com".into(),
                        vec![IpAddr::from([3, 3, 3, 3])],
                        Duration::from_secs(30),
                    );

                    cache.set_capacity(1);
                    // Only the longest-lived entry should remain
                    assert!(cache.lookup("c.com").is_some());
                    assert!(cache.lookup("b.com").is_none());
                    assert!(cache.lookup("a.com").is_none());
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_update_existing_entry() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.insert(
                        "example.com".into(),
                        vec![IpAddr::from([1, 2, 3, 4])],
                        Duration::from_secs(300),
                    );
                    cache.insert(
                        "example.com".into(),
                        vec![IpAddr::from([5, 6, 7, 8])],
                        Duration::from_secs(600),
                    );

                    let entry = cache.lookup("example.com").unwrap();
                    assert!(
                        entry.expires_at() > Instant::now() + Duration::from_secs(300),
                        "expected an updated expiry date"
                    );
                    assert_eq!(entry.into_addrs(), vec![IpAddr::from([5, 6, 7, 8])]);
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_cache_does_not_block_executor_exit() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    // Insert an entry with a very long TTL — the eviction task will sleep
                    cache.insert(
                        "long-lived.com".into(),
                        vec![IpAddr::from([10, 0, 0, 1])],
                        Duration::from_secs(3600),
                    );
                });
                // block_on should still return promptly because the eviction task
                // is a background task.
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_eviction_resets_when_all_expired() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.clear();
                    cache.insert(
                        "short.com".into(),
                        vec![IpAddr::from([1, 1, 1, 1])],
                        Duration::ZERO,
                    );
                });
                // Yield to let the eviction task run and observe the zero-TTL entry
                rivio::yield_now().await;
                rivio::yield_now().await;

                DnsCache::with_current(|cache| {
                    assert!(
                        cache.active.is_none(),
                        "cache should reset to empty state after all entries expire"
                    );
                });
            })
            .unwrap();
    }

    #[test_log::test]
    fn test_cache_resets_on_executor_exit() {
        let executor = Executor::new().unwrap();
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.insert(
                        "persist.com".into(),
                        vec![IpAddr::from([1, 2, 3, 4])],
                        Duration::from_secs(3600),
                    );
                });
            })
            .unwrap();

        // After block_on exits, the eviction future's drop bomb resets the cache
        DnsCache::with_current(|cache| {
            assert!(
                cache.active.is_none(),
                "cache should be reset after executor exit"
            );
        });
    }

    #[test_log::test]
    fn test_cache_reactivates_after_executor_reentry() {
        let executor = Executor::new().unwrap();

        // First block_on: insert and exit
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    cache.insert(
                        "first.com".into(),
                        vec![IpAddr::from([1, 1, 1, 1])],
                        Duration::from_secs(3600),
                    );
                });
            })
            .unwrap();

        // Second block_on: cache was reset, can be reactivated
        executor
            .block_on(async {
                DnsCache::with_current(|cache| {
                    assert!(cache.lookup("first.com").is_none(), "old entries are gone");
                    cache.insert(
                        "second.com".into(),
                        vec![IpAddr::from([2, 2, 2, 2])],
                        Duration::from_secs(300),
                    );
                    assert!(cache.lookup("second.com").is_some());
                });
            })
            .unwrap();
    }
}
