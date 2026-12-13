use std::collections::{HashMap, HashSet, VecDeque};

use crate::BlobHash;

/// Whether a blob is already in R2, so evicting it locally loses nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    InR2,
    LocalOnly,
}

/// Which blobs an eviction may remove.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// Only blobs confirmed in R2: the cache has a remote to refetch them from.
    DurableOnly,
    /// Any unpinned blob: there is no remote, so the local cache is the only copy anyway.
    Any,
}

/// A blob an eviction removed, for the caller to delete from disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Evicted {
    pub hash: BlobHash,
    pub size: u64,
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    size: u64,
    generation: u64,
}

/// A use of a blob, in order; stale once the blob is used again (its generation moves on).
#[derive(Debug, Clone, Copy)]
struct Use {
    hash: BlobHash,
    generation: u64,
}

#[derive(Debug)]
pub struct LruState {
    entries: HashMap<BlobHash, Entry>,
    queue: VecDeque<Use>,
    /// Active-read pin refcounts.
    pinned: HashMap<BlobHash, u32>,
    /// Blobs durable in R2 (eligible for eviction under `EvictionPolicy::DurableOnly`).
    confirmed_in_r2: HashSet<BlobHash>,
    next_gen: u64,
    total_bytes: u64,
}

impl Default for LruState {
    fn default() -> Self {
        Self::new()
    }
}

impl LruState {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
            queue: VecDeque::new(),
            pinned: HashMap::new(),
            confirmed_in_r2: HashSet::new(),
            next_gen: 1,
            total_bytes: 0,
        }
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn contains(&self, hash: &BlobHash) -> bool {
        self.entries.contains_key(hash)
    }

    pub fn touch(&mut self, hash: &BlobHash) -> bool {
        if let Some(entry) = self.entries.get_mut(hash) {
            let g = self.next_gen;
            self.next_gen += 1;
            entry.generation = g;
            self.queue.push_back(Use {
                hash: *hash,
                generation: g,
            });
            true
        } else {
            false
        }
    }

    pub fn insert(&mut self, hash: BlobHash, size: u64, durability: Durability) {
        let g = self.next_gen;
        self.next_gen += 1;
        let entry = Entry {
            size,
            generation: g,
        };
        if let Some(old) = self.entries.insert(hash, entry) {
            self.total_bytes = self.total_bytes.saturating_sub(old.size);
        }
        self.total_bytes += size;
        if durability == Durability::InR2 {
            self.confirmed_in_r2.insert(hash);
        }
        self.queue.push_back(Use {
            hash,
            generation: g,
        });
    }

    pub fn mark_confirmed_in_r2(&mut self, hash: BlobHash) {
        self.confirmed_in_r2.insert(hash);
    }

    pub fn pin(&mut self, hash: BlobHash) {
        *self.pinned.entry(hash).or_insert(0) += 1;
    }

    pub fn unpin(&mut self, hash: BlobHash) {
        if let Some(count) = self.pinned.get_mut(&hash) {
            if *count <= 1 {
                self.pinned.remove(&hash);
            } else {
                *count -= 1;
            }
        }
    }

    pub fn evict_over(
        &mut self,
        max_bytes: u64,
        protect: Option<BlobHash>,
        policy: EvictionPolicy,
    ) -> Vec<Evicted> {
        let mut evicted = Vec::new();
        let mut deferred = Vec::new();
        while self.total_bytes > max_bytes {
            let Some(used) = self.queue.pop_front() else {
                break;
            };
            let Some(&entry) = self.entries.get(&used.hash) else {
                continue;
            };
            if entry.generation != used.generation {
                continue;
            }
            let hash = used.hash;
            // Never evict a protected blob, a pinned active-read blob, or an unconfirmed local write.
            if Some(hash) == protect
                || self.pinned.contains_key(&hash)
                || (policy == EvictionPolicy::DurableOnly && !self.confirmed_in_r2.contains(&hash))
            {
                deferred.push(used);
                continue;
            }
            self.entries.remove(&hash);
            self.total_bytes = self.total_bytes.saturating_sub(entry.size);
            evicted.push(Evicted {
                hash,
                size: entry.size,
            });
        }
        for item in deferred {
            self.queue.push_front(item);
        }
        evicted
    }
}
