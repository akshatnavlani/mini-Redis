// Shared in-memory store.
//
// `Store` holds plain, synchronous operations that take the current `Instant`
// as a parameter. That keeps all expiry logic deterministic and unit-testable
// without sleeping. The async free functions below are what the server uses:
// each one takes the lock, calls one `Store` method, and releases the lock
// before returning. No lock guard is ever held across an `.await` point.
mod entry;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use lru::LruCache;
use tokio::sync::RwLock;

pub use self::entry::Entry;

pub struct Store {
    cache: LruCache<Bytes, Entry>,
}

pub type StoreHandle = Arc<RwLock<Store>>;

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum StoreError {
    InvalidCapacity,
}

/// Result of `EXPIRE`.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ExpireOutcome {
    /// Key exists; deadline updated (or key deleted because seconds <= 0).
    Updated,
    /// Key did not exist (or had already expired).
    Missing,
}

impl Store {
    // Function reference: STORE-001
    // Description: Create an LRU-bounded store holding at most `max_keys` keys.
    pub fn new(max_keys: usize) -> Result<Self, StoreError> {
        let capacity = NonZeroUsize::new(max_keys).ok_or(StoreError::InvalidCapacity)?;
        Ok(Self {
            cache: LruCache::new(capacity),
        })
    }

    /// Number of physically stored entries (may include not-yet-swept
    /// expired entries).
    pub fn len(&self) -> usize {
        self.cache.len()
    }

    pub fn is_empty(&self) -> bool {
        self.cache.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.cache.cap().get()
    }

    /// Keys from most- to least-recently used (for tests and debugging).
    pub fn keys_by_recency(&self) -> Vec<Bytes> {
        self.cache.iter().map(|(key, _)| key.clone()).collect()
    }

    // Function reference: STORE-002
    // Description: Read a key, apply lazy expiry, and mark it most recently
    // used. Expired keys behave as missing even before the sweeper runs.
    pub fn get(&mut self, key: &[u8], now: Instant) -> Option<Bytes> {
        match self.cache.get(key) {
            None => None,
            Some(entry) if !entry.is_expired(now) => Some(entry.value.clone()),
            Some(_) => {
                self.cache.pop(key);
                None
            }
        }
    }

    // Function reference: STORE-003
    // Description: Insert or replace a value. A plain SET clears any previous
    // TTL (Redis semantics). When the store is full and the key is new, the
    // least-recently-used entry is evicted; that entry is returned.
    pub fn set(
        &mut self,
        key: Bytes,
        value: Bytes,
        expires_at: Option<Instant>,
    ) -> Option<(Bytes, Entry)> {
        let evicted = self.cache.push(key.clone(), Entry::new(value, expires_at));
        // `push` also returns the old value when the key already existed;
        // only report a *different* key as evicted.
        evicted.filter(|(evicted_key, _)| *evicted_key != key)
    }

    // Function reference: STORE-004
    // Description: Remove keys and count the ones that logically existed.
    pub fn delete(&mut self, keys: &[Bytes], now: Instant) -> usize {
        keys.iter()
            .filter(|key| match self.cache.pop(key.as_ref()) {
                Some(entry) => !entry.is_expired(now),
                None => false,
            })
            .count()
    }

    // Function reference: STORE-005
    // Description: Existence check with lazy expiry. Uses `peek`, so it does
    // not change LRU order (like Redis, EXISTS does not "touch" a key).
    pub fn exists(&mut self, key: &[u8], now: Instant) -> bool {
        match self.cache.peek(key) {
            None => false,
            Some(entry) if !entry.is_expired(now) => true,
            Some(_) => {
                self.cache.pop(key);
                false
            }
        }
    }

    // Function reference: STORE-006
    // Description: Set a key's TTL in seconds without creating missing keys.
    // A non-positive TTL deletes the key immediately (Redis semantics).
    pub fn expire(&mut self, key: &[u8], seconds: i64, now: Instant) -> ExpireOutcome {
        let Some(entry) = self.cache.peek_mut(key) else {
            return ExpireOutcome::Missing;
        };
        if entry.is_expired(now) {
            self.cache.pop(key);
            return ExpireOutcome::Missing;
        }
        if seconds <= 0 {
            self.cache.pop(key);
            return ExpireOutcome::Updated;
        }
        // An absurdly large TTL that overflows Instant is treated as "never".
        entry.expires_at = now.checked_add(Duration::from_secs(seconds as u64));
        ExpireOutcome::Updated
    }

    // Function reference: STORE-007
    // Description: Remaining TTL in whole seconds (rounded like Redis), -1 for
    // a key without TTL, -2 for a missing or expired key. Does not touch LRU.
    pub fn ttl(&mut self, key: &[u8], now: Instant) -> i64 {
        let Some(entry) = self.cache.peek(key) else {
            return -2;
        };
        let Some(expires_at) = entry.expires_at else {
            return -1;
        };
        if expires_at <= now {
            self.cache.pop(key);
            return -2;
        }
        let remaining_ms = expires_at.duration_since(now).as_millis();
        i64::try_from((remaining_ms + 500) / 1000).unwrap_or(i64::MAX)
    }

    // Function reference: STORE-008
    // Description: Active expiry. Remove every entry whose deadline passed.
    pub fn remove_expired(&mut self, now: Instant) -> usize {
        let expired = self.expired_keys(now);
        expired
            .iter()
            .filter(|key| self.cache.pop(key.as_ref()).is_some())
            .count()
    }

    /// Read-only scan for expired keys (usable under a read lock).
    pub fn expired_keys(&self, now: Instant) -> Vec<Bytes> {
        self.cache
            .iter()
            .filter(|(_, entry)| entry.is_expired(now))
            .map(|(key, _)| key.clone())
            .collect()
    }
}

// Function reference: STORE-HANDLE-001
// Description: Create the shared, lock-protected store handle. `Arc` gives
// every connection task shared ownership; the `RwLock` serializes mutation.
pub fn new_store(max_keys: usize) -> Result<StoreHandle, StoreError> {
    Ok(Arc::new(RwLock::new(Store::new(max_keys)?)))
}

pub async fn get(store_handle: &StoreHandle, key: &[u8]) -> Option<Bytes> {
    // Write lock: an LRU read updates recency, which mutates the list.
    store_handle.write().await.get(key, Instant::now())
}

pub async fn set(
    store_handle: &StoreHandle,
    key: Bytes,
    value: Bytes,
    expires_at: Option<Instant>,
) {
    // The evicted entry (if any) is dropped after the guard is released.
    let evicted = store_handle.write().await.set(key, value, expires_at);
    drop(evicted);
}

pub async fn delete(store_handle: &StoreHandle, keys: &[Bytes]) -> usize {
    store_handle.write().await.delete(keys, Instant::now())
}

pub async fn exists(store_handle: &StoreHandle, key: &[u8]) -> bool {
    store_handle.write().await.exists(key, Instant::now())
}

pub async fn expire(store_handle: &StoreHandle, key: &[u8], seconds: i64) -> ExpireOutcome {
    store_handle
        .write()
        .await
        .expire(key, seconds, Instant::now())
}

pub async fn ttl(store_handle: &StoreHandle, key: &[u8]) -> i64 {
    store_handle.write().await.ttl(key, Instant::now())
}

// Function reference: STORE-009
// Description: Background-sweeper entry point. Scans under the shared read
// lock and only takes the exclusive write lock when something must be removed,
// so a sweep that finds nothing never takes the exclusive lock. A sweep that
// does find work re-checks each key under the write lock, because a client may
// have refreshed it between the scan and the removal.
pub async fn remove_expired(store_handle: &StoreHandle, now: Instant) -> usize {
    let candidates = store_handle.read().await.expired_keys(now);
    if candidates.is_empty() {
        return 0;
    }
    let mut store = store_handle.write().await;
    candidates
        .iter()
        .filter(|key| {
            let still_expired = store
                .cache
                .peek(key.as_ref())
                .is_some_and(|entry| entry.is_expired(now));
            still_expired && store.cache.pop(key.as_ref()).is_some()
        })
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn zero_capacity_is_rejected() {
        assert_eq!(Store::new(0).err(), Some(StoreError::InvalidCapacity));
    }

    #[test]
    fn set_get_overwrite_delete() {
        let now = Instant::now();
        let mut store = Store::new(10).unwrap();
        assert_eq!(store.get(b"k", now), None);
        store.set(b("k"), b("v1"), None);
        assert_eq!(store.get(b"k", now), Some(b("v1")));
        store.set(b("k"), b("v2"), None);
        assert_eq!(store.get(b"k", now), Some(b("v2")));
        assert_eq!(store.len(), 1);
        assert_eq!(store.delete(&[b("k"), b("k"), b("missing")], now), 1);
        assert!(store.is_empty());
    }

    #[test]
    fn lru_evicts_least_recently_used_in_order() {
        let now = Instant::now();
        let mut store = Store::new(3).unwrap();
        assert_eq!(store.set(b("a"), b("1"), None), None);
        assert_eq!(store.set(b("b"), b("2"), None), None);
        assert_eq!(store.set(b("c"), b("3"), None), None);
        // Full. Inserting "d" evicts the oldest: "a".
        let evicted = store.set(b("d"), b("4"), None).expect("eviction");
        assert_eq!(evicted.0, b("a"));
        assert_eq!(store.get(b"a", now), None);
        assert_eq!(store.len(), 3);
        // Order (most recent first) is now d, c, b; "e" evicts "b".
        assert_eq!(store.keys_by_recency(), vec![b("d"), b("c"), b("b")]);
        assert_eq!(store.set(b("e"), b("5"), None).unwrap().0, b("b"));
        assert_eq!(store.keys_by_recency(), vec![b("e"), b("d"), b("c")]);
    }

    #[test]
    fn get_refreshes_recency_and_changes_victim() {
        let now = Instant::now();
        let mut store = Store::new(3).unwrap();
        store.set(b("a"), b("1"), None);
        store.set(b("b"), b("2"), None);
        store.set(b("c"), b("3"), None);
        // Touch "a" so "b" becomes the least recently used.
        assert_eq!(store.get(b"a", now), Some(b("1")));
        assert_eq!(store.set(b("d"), b("4"), None).unwrap().0, b("b"));
        assert_eq!(store.get(b"a", now), Some(b("1")));
        assert_eq!(store.get(b"b", now), None);
    }

    #[test]
    fn overwrite_refreshes_recency_without_evicting() {
        let mut store = Store::new(2).unwrap();
        store.set(b("a"), b("1"), None);
        store.set(b("b"), b("2"), None);
        // Overwriting an existing key at capacity must not evict anything.
        assert_eq!(store.set(b("a"), b("1b"), None), None);
        assert_eq!(store.len(), 2);
        // ...and "a" is now most recent, so "b" is the next victim.
        assert_eq!(store.set(b("c"), b("3"), None).unwrap().0, b("b"));
    }

    #[test]
    fn exists_and_ttl_do_not_touch_lru_order() {
        let now = Instant::now();
        let mut store = Store::new(2).unwrap();
        store.set(b("a"), b("1"), None);
        store.set(b("b"), b("2"), None);
        assert!(store.exists(b"a", now));
        assert_eq!(store.ttl(b"a", now), -1);
        assert_eq!(store.set(b("c"), b("3"), None).unwrap().0, b("a"));
    }

    #[test]
    fn lazy_expiry_hides_and_removes_expired_keys() {
        let now = Instant::now();
        let mut store = Store::new(10).unwrap();
        store.set(b("k"), b("v"), Some(now + secs(10)));
        assert_eq!(store.get(b"k", now + secs(9)), Some(b("v")));
        // Logically gone at the deadline, and physically removed on access.
        assert_eq!(store.get(b"k", now + secs(10)), None);
        assert_eq!(store.len(), 0);

        store.set(b("e"), b("v"), Some(now + secs(1)));
        assert!(!store.exists(b"e", now + secs(2)));
        assert_eq!(store.len(), 0);

        store.set(b("t"), b("v"), Some(now + secs(1)));
        assert_eq!(store.ttl(b"t", now + secs(2)), -2);
        assert_eq!(store.len(), 0);

        store.set(b("x"), b("v"), Some(now + secs(1)));
        assert_eq!(
            store.expire(b"x", 100, now + secs(2)),
            ExpireOutcome::Missing
        );
        assert_eq!(store.len(), 0);

        // DEL of an expired-but-present key counts as 0.
        store.set(b("d"), b("v"), Some(now + secs(1)));
        assert_eq!(store.delete(&[b("d")], now + secs(2)), 0);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn active_expiry_removes_only_expired_keys() {
        let now = Instant::now();
        let mut store = Store::new(100).unwrap();
        for i in 0..10 {
            store.set(b(&format!("short{i}")), b("v"), Some(now + secs(1)));
            store.set(b(&format!("long{i}")), b("v"), Some(now + secs(100)));
            store.set(b(&format!("forever{i}")), b("v"), None);
        }
        assert_eq!(store.remove_expired(now), 0);
        assert_eq!(store.len(), 30);
        // No reads happen; the sweep alone reclaims the memory.
        assert_eq!(store.remove_expired(now + secs(1)), 10);
        assert_eq!(store.len(), 20);
        assert_eq!(store.remove_expired(now + secs(1000)), 10);
        assert_eq!(store.len(), 10);
        assert_eq!(store.get(b"forever3", now + secs(1000)), Some(b("v")));
    }

    #[test]
    fn ttl_values_and_rounding() {
        let now = Instant::now();
        let mut store = Store::new(10).unwrap();
        assert_eq!(store.ttl(b"missing", now), -2);
        store.set(b("p"), b("v"), None);
        assert_eq!(store.ttl(b"p", now), -1);
        store.set(b("t"), b("v"), Some(now + secs(10)));
        // Right after SET EX 10 Redis reports 10, not 9.
        assert_eq!(store.ttl(b"t", now), 10);
        assert_eq!(store.ttl(b"t", now + Duration::from_millis(100)), 10);
        assert_eq!(store.ttl(b"t", now + Duration::from_millis(600)), 9);
        assert_eq!(store.ttl(b"t", now + Duration::from_millis(9_600)), 0);
    }

    #[test]
    fn expire_semantics() {
        let now = Instant::now();
        let mut store = Store::new(10).unwrap();
        assert_eq!(store.expire(b"missing", 10, now), ExpireOutcome::Missing);
        store.set(b("k"), b("v"), None);
        assert_eq!(store.expire(b"k", 5, now), ExpireOutcome::Updated);
        assert_eq!(store.ttl(b"k", now), 5);
        // Re-EXPIRE replaces the deadline.
        assert_eq!(store.expire(b"k", 50, now), ExpireOutcome::Updated);
        assert_eq!(store.ttl(b"k", now), 50);
        // Plain SET clears the TTL.
        store.set(b("k"), b("v2"), None);
        assert_eq!(store.ttl(b"k", now), -1);
        // Non-positive TTL deletes immediately.
        assert_eq!(store.expire(b"k", 0, now), ExpireOutcome::Updated);
        assert_eq!(store.get(b"k", now), None);
        store.set(b("n"), b("v"), None);
        assert_eq!(store.expire(b"n", -5, now), ExpireOutcome::Updated);
        assert!(!store.exists(b"n", now));
        // Huge TTL must not panic on Instant overflow.
        store.set(b("h"), b("v"), None);
        assert_eq!(store.expire(b"h", i64::MAX, now), ExpireOutcome::Updated);
        assert!(store.exists(b"h", now));
    }

    #[test]
    fn expired_entries_still_occupy_lru_slots_until_removed() {
        // Documented behavior: an expired key that nobody touched and the
        // sweeper has not reached yet can still be an LRU victim. Eviction
        // prefers it simply because it is old, which is harmless.
        let now = Instant::now();
        let mut store = Store::new(2).unwrap();
        store.set(b("old"), b("v"), Some(now + secs(1)));
        store.set(b("live"), b("v"), None);
        assert_eq!(store.set(b("new"), b("v"), None).unwrap().0, b("old"));
    }

    #[tokio::test]
    async fn async_sweeper_entry_point_removes_expired_keys() {
        let handle = new_store(10).unwrap();
        let now = Instant::now();
        set(&handle, b("a"), b("1"), Some(now + secs(1))).await;
        set(&handle, b("b"), b("2"), None).await;
        assert_eq!(remove_expired(&handle, now).await, 0);
        assert_eq!(remove_expired(&handle, now + secs(2)).await, 1);
        assert_eq!(handle.read().await.len(), 1);
    }
}
