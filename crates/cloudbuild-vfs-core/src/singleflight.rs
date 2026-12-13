use std::collections::HashMap;
use std::hash::Hash;
use std::sync::Arc as StdArc;

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::sync::Mutex;

struct Entry {
    mutex: StdArc<AsyncMutex<()>>,
    waiters: usize,
}

/// Per-key async singleflight gate backed by `tokio::sync::Mutex`.
///
/// Tracks active waiters explicitly under `inflight` so map cleanup is race-free even when
/// `tokio::sync::OwnedMutexGuard::drop` unlocks before decrementing its internal `Arc` refcount
/// (a subtle interleaving caught by Loom!).
pub struct Singleflight<K> {
    inflight: Mutex<HashMap<K, Entry>>,
}

impl<K> std::fmt::Debug for Singleflight<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Singleflight").finish_non_exhaustive()
    }
}

impl<K: Eq + Hash + Clone> Default for Singleflight<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash + Clone> Singleflight<K> {
    pub fn new() -> Self {
        Self {
            inflight: Mutex::new(HashMap::new()),
        }
    }

    pub async fn lock(&self, key: K) -> SingleflightGuard<'_, K> {
        let slot = {
            let mut map = self.inflight.lock();
            let entry = map.entry(key.clone()).or_insert_with(|| Entry {
                mutex: StdArc::new(AsyncMutex::new(())),
                waiters: 0,
            });
            entry.waiters += 1;
            entry.mutex.clone()
        };
        // Ensure `waiters` is decremented even if the caller's future is cancelled while awaiting!
        struct WaiterCleanup<'a, K: Eq + Hash> {
            parent: &'a Singleflight<K>,
            key: Option<K>,
        }
        impl<K: Eq + Hash> Drop for WaiterCleanup<'_, K> {
            fn drop(&mut self) {
                if let Some(key) = self.key.take() {
                    self.parent.release_waiter(&key);
                }
            }
        }
        let mut cleanup = WaiterCleanup {
            parent: self,
            key: Some(key.clone()),
        };
        let guard = slot.lock_owned().await;
        cleanup.key = None; // ownership transferred to SingleflightGuard
        SingleflightGuard {
            parent: self,
            key,
            _guard: guard,
        }
    }
}

impl<K: Eq + Hash> Singleflight<K> {
    fn release_waiter(&self, key: &K) {
        let mut map = self.inflight.lock();
        if let Some(entry) = map.get_mut(key) {
            entry.waiters -= 1;
            if entry.waiters == 0 {
                map.remove(key);
            }
        }
    }

    pub fn inflight_len(&self) -> usize {
        self.inflight.lock().len()
    }
}

pub struct SingleflightGuard<'a, K: Eq + Hash> {
    parent: &'a Singleflight<K>,
    key: K,
    _guard: OwnedMutexGuard<()>,
}

impl<K: Eq + Hash + std::fmt::Debug> std::fmt::Debug for SingleflightGuard<'_, K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SingleflightGuard")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl<K: Eq + Hash> Drop for SingleflightGuard<'_, K> {
    fn drop(&mut self) {
        self.parent.release_waiter(&self.key);
    }
}
