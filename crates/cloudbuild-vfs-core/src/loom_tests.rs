//! Exhaustive deterministic concurrency model checks with `loom` + Loom-instrumented `tokio::sync`.
//!
//! Run with: `RUSTFLAGS="--cfg loom" cargo gc test -p cloudcache-core`

use loom::future::block_on;
use loom::thread;

use crate::BlobHash;
use crate::lru::{Durability, EvictionPolicy, LruState};
use crate::singleflight::Singleflight;
use crate::sync::{Arc, AtomicUsize, Mutex, Ordering, RwLock};

fn hash(id: u8) -> BlobHash {
    BlobHash([id; 32])
}

#[test]
fn loom_lru_pin_blocks_concurrent_eviction() {
    loom::model(|| {
        let lru = Arc::new(Mutex::new(LruState::new()));
        let h1 = hash(1);
        let h2 = hash(2);
        let h3 = hash(3);
        let cap = 200u64;

        {
            let mut g = lru.lock();
            g.insert(h1, 100, Durability::InR2);
            // Reader acquires active-read pin before concurrent eviction begins.
            assert!(g.touch(&h1));
            g.pin(h1);
        }

        let lru1 = lru.clone();
        let t1 = thread::spawn(move || {
            // Simulate active read across yield boundary while t2 attempts eviction.
            thread::yield_now();
            {
                let mut g = lru1.lock();
                assert!(g.contains(&h1), "pinned blob h1 was evicted mid-read!");
                g.unpin(h1);
                g.evict_over(cap, None, EvictionPolicy::DurableOnly);
            }
        });

        let lru2 = lru.clone();
        let t2 = thread::spawn(move || {
            {
                let mut g = lru2.lock();
                g.insert(h2, 100, Durability::InR2);
                g.evict_over(cap, Some(h2), EvictionPolicy::DurableOnly);
            }
            {
                let mut g = lru2.lock();
                g.insert(h3, 100, Durability::InR2);
                g.evict_over(cap, Some(h3), EvictionPolicy::DurableOnly);
            }
        });

        t1.join().unwrap();
        t2.join().unwrap();

        assert!(lru.lock().total_bytes() <= cap);
    });
}

#[test]
fn loom_lru_unconfirmed_write_blocks_eviction_until_r2_ack() {
    loom::model(|| {
        let lru = Arc::new(Mutex::new(LruState::new()));
        let local_write = hash(10);
        let other = hash(20);
        let cap = 100u64;

        let lru1 = lru.clone();
        let t1 = thread::spawn(move || {
            lru1.lock().insert(local_write, 100, Durability::LocalOnly);
            thread::yield_now();
            {
                let mut g = lru1.lock();
                assert!(
                    g.contains(&local_write),
                    "unconfirmed local write evicted before R2 ack!"
                );
                g.mark_confirmed_in_r2(local_write);
                g.evict_over(cap, None, EvictionPolicy::DurableOnly);
            }
        });

        let lru2 = lru.clone();
        let t2 = thread::spawn(move || {
            let mut g = lru2.lock();
            g.insert(other, 100, Durability::InR2);
            g.evict_over(cap, Some(other), EvictionPolicy::DurableOnly);
        });

        t1.join().unwrap();
        t2.join().unwrap();

        assert!(lru.lock().total_bytes() <= cap);
    });
}

#[test]
fn loom_tokio_async_singleflight_deduplicates_and_cleans_up() {
    // Tests the REAL production `Singleflight<BlobHash>` backed by Loom-instrumented
    // `tokio::sync::Mutex` across every possible thread/future interleaving!
    loom::model(|| {
        let lru = Arc::new(Mutex::new(LruState::new()));
        let sf = Arc::new(Singleflight::<BlobHash>::new());
        let remote_fetches = Arc::new(AtomicUsize::new(0));
        let target = hash(42);

        let spawn_fetcher = |lru: Arc<Mutex<LruState>>,
                             sf: Arc<Singleflight<BlobHash>>,
                             fetches: Arc<AtomicUsize>| {
            thread::spawn(move || {
                block_on(async move {
                    if lru.lock().touch(&target) {
                        return;
                    }
                    let _guard = sf.lock(target).await;
                    if !lru.lock().touch(&target) {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        lru.lock().insert(target, 64, Durability::InR2);
                    }
                });
            })
        };

        let t1 = spawn_fetcher(lru.clone(), sf.clone(), remote_fetches.clone());
        let t2 = spawn_fetcher(lru.clone(), sf.clone(), remote_fetches.clone());
        t1.join().unwrap();
        t2.join().unwrap();

        assert_eq!(remote_fetches.load(Ordering::SeqCst), 1);
        assert!(lru.lock().contains(&target));
        assert_eq!(
            sf.inflight_len(),
            0,
            "singleflight leaked an inflight entry"
        );
    });
}

#[test]
fn loom_cow_promotion_never_clobbers_concurrent_write() {
    loom::model(|| {
        #[derive(Clone)]
        enum Backing {
            CleanBlob,
            Dirty(Arc<Mutex<Vec<u8>>>),
        }

        let inode = Arc::new(RwLock::new(Backing::CleanBlob));
        let promote_and_write = |inode: Arc<RwLock<Backing>>, slot: usize, val: u8| {
            thread::spawn(move || {
                let dirty_buf = match &*inode.read() {
                    Backing::Dirty(buf) => Some(buf.clone()),
                    Backing::CleanBlob => None,
                };
                let dirty_buf = match dirty_buf {
                    Some(b) => b,
                    None => {
                        let staged = Arc::new(Mutex::new(vec![0u8, 0u8]));
                        let mut w = inode.write();
                        match &*w {
                            Backing::Dirty(existing) => existing.clone(),
                            Backing::CleanBlob => {
                                *w = Backing::Dirty(staged.clone());
                                staged
                            }
                        }
                    }
                };
                dirty_buf.lock()[slot] = val;
            })
        };

        let t1 = promote_and_write(inode.clone(), 0, 0xAA);
        let t2 = promote_and_write(inode.clone(), 1, 0xBB);
        t1.join().unwrap();
        t2.join().unwrap();

        match &*inode.read() {
            Backing::Dirty(buf) => assert_eq!(*buf.lock(), vec![0xAA, 0xBB]),
            Backing::CleanBlob => panic!("inode stayed clean after writes"),
        }
    });
}
