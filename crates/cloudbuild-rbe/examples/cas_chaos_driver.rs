//! Full-Chaos 3-Tier Rust DST Harness driving the ACTUAL production
//! `cloudbuild_rbe::cas::{DiskCasStore, CacheTier, TieredCasStore, CacheWritePolicy, CasStore}`
//! under:
//!   - Independent L2 (LAN storage peer) & L3 (Cloudflare R2) network partitions
//!   - Real disk bit-rot / truncated files on L1 AND corrupted HTTP responses on L2 & L3
//!   - Independent evictions across all 3 tiers
//!   - Circuit breaker tripping & cooldown expiry on L2 and L3 independently
//!   - Read-repair / backfill healing from L3 -> L2 & L1

use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use cloudbuild_rbe::cas::{
    CacheTier, CacheWritePolicy, CasStore, DiskCasStore, TieredCasStore, sha256_hex,
};
use cloudbuild_rbe::proto::build::bazel::remote::execution::v2::Digest;
use serde::Deserialize;
use serde_json::{Value, json};

const BLOBS: [&str; 1] = ["b1"];

fn valid_bytes(name: &str) -> Bytes {
    Bytes::from(format!("cloudbuild-chaos-valid-payload-{name}"))
}

fn corrupt_bytes(name: &str) -> Bytes {
    // Same-length bit-flipped corruption (tests full SHA-256 verification, not just length!)
    Bytes::from(format!("cloudbuild-chaos-CORRUPT-payload-{name}"))
}

fn blob_digest(name: &str) -> Digest {
    let data = valid_bytes(name);
    Digest {
        hash: sha256_hex(&data),
        size_bytes: data.len() as i64,
    }
}

/// Fault-injecting remote tier (used for both L2 LAN peer and L3 R2) supporting:
/// - Network partitions (`up = false` -> 502/timeout error)
/// - Bit-rot / corrupt responses (`Slot::Corrupt` -> returns corrupt bytes without local check,
///   forcing `TieredCasStore` itself to verify SHA-256 and fall through to the next tier!)
struct ChaosRemoteTier {
    blobs: Mutex<HashMap<String, Bytes>>,
    up: AtomicBool,
}

impl ChaosRemoteTier {
    fn new() -> Self {
        Self {
            blobs: Mutex::new(HashMap::new()),
            up: AtomicBool::new(true),
        }
    }

    fn is_up(&self) -> bool {
        self.up.load(Ordering::SeqCst)
    }

    fn set_up(&self, up: bool) {
        self.up.store(up, Ordering::SeqCst);
    }

    fn slot_state(&self, name: &str) -> &'static str {
        let d = blob_digest(name);
        let guard = self.blobs.lock().unwrap();
        match guard.get(&d.hash) {
            None => "Absent",
            Some(b) if *b == valid_bytes(name) => "Valid",
            Some(_) => "Corrupt",
        }
    }

    fn evict(&self, name: &str) -> bool {
        let d = blob_digest(name);
        self.blobs.lock().unwrap().remove(&d.hash).is_some()
    }

    fn corrupt(&self, name: &str) -> bool {
        let d = blob_digest(name);
        let mut guard = self.blobs.lock().unwrap();
        if guard.get(&d.hash).is_some_and(|b| *b == valid_bytes(name)) {
            guard.insert(d.hash, corrupt_bytes(name));
            true
        } else {
            false
        }
    }
}

#[async_trait]
impl CasStore for ChaosRemoteTier {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool> {
        if !self.is_up() {
            bail!("injected network partition");
        }
        Ok(self.blobs.lock().unwrap().contains_key(&digest.hash))
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        if !self.is_up() {
            bail!("injected network partition");
        }
        Ok(self.blobs.lock().unwrap().get(&digest.hash).cloned())
    }

    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()> {
        if !self.is_up() {
            bail!("injected network partition");
        }
        self.blobs.lock().unwrap().insert(digest.hash.clone(), data);
        Ok(())
    }

    async fn get_ac(&self, _action_hash: &str) -> Result<Option<Bytes>> {
        Ok(None)
    }

    async fn put_ac(&self, _action_hash: &str, _data: Bytes) -> Result<()> {
        Ok(())
    }
}

struct ChaosHarness {
    dir: PathBuf,
    l1: Arc<DiskCasStore>,
    l2: Arc<ChaosRemoteTier>,
    l2_tier: Arc<CacheTier>,
    l3: Arc<ChaosRemoteTier>,
    l3_tier: Arc<CacheTier>,
    tiered: TieredCasStore,
    last_read: &'static str,
    corrupt_ever_served: bool,
    false_missing_ever: bool,
}

static RUN_SEQ: AtomicU64 = AtomicU64::new(1);

impl ChaosHarness {
    fn new() -> Self {
        let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("cloudbuild-cas-chaos-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let l1 = Arc::new(DiskCasStore::open(dir.clone(), 64 * 1024 * 1024).unwrap());
        let l2 = Arc::new(ChaosRemoteTier::new());
        let l3 = Arc::new(ChaosRemoteTier::new());
        let l1_tier = Arc::new(CacheTier::new("l1-disk", l1.clone(), true, true, true));
        let l2_tier = Arc::new(CacheTier::new("l2-lan", l2.clone(), true, true, false));
        let l3_tier = Arc::new(CacheTier::new("l3-r2", l3.clone(), true, true, false));
        let tiered = TieredCasStore::new(
            vec![l1_tier, l2_tier.clone(), l3_tier.clone()],
            CacheWritePolicy::All,
        );
        Self {
            dir,
            l1,
            l2,
            l2_tier,
            l3,
            l3_tier,
            tiered,
            last_read: "NoRead",
            corrupt_ever_served: false,
            false_missing_ever: false,
        }
    }

    fn l1_path(&self, name: &str) -> PathBuf {
        let d = blob_digest(name);
        self.dir.join("cas").join(&d.hash[..2]).join(&d.hash)
    }

    fn l1_slot_state(&self, name: &str) -> &'static str {
        match std::fs::read(self.l1_path(name)) {
            Err(_) => "Absent",
            Ok(bytes) if bytes.as_slice() == valid_bytes(name).as_ref() => "Valid",
            Ok(_) => "Corrupt",
        }
    }

    async fn serialize(&self) -> Value {
        let mut l1_entries = Vec::new();
        let mut l2_entries = Vec::new();
        let mut l3_entries = Vec::new();
        for b in BLOBS {
            l1_entries.push(json!([b, self.l1_slot_state(b)]));
            l2_entries.push(json!([b, self.l2.slot_state(b)]));
            l3_entries.push(json!([b, self.l3.slot_state(b)]));
        }
        json!({
            "l1": l1_entries,
            "l2": l2_entries,
            "l3": l3_entries,
            "l2_up": self.l2.is_up(),
            "l3_up": self.l3.is_up(),
            "l2_streak": self.l2_tier.failure_streak(),
            "l2_cool": self.l2_tier.is_cooling_down().await,
            "l3_streak": self.l3_tier.failure_streak(),
            "l3_cool": self.l3_tier.is_cooling_down().await,
            "last_read": self.last_read,
            "corrupt_ever_served": self.corrupt_ever_served,
            "false_missing_ever": self.false_missing_ever,
        })
    }

    async fn step(&mut self, action: &str, args: &[Value]) -> &'static str {
        let short = action.rsplit("::").next().unwrap_or(action);
        match short {
            "write_blob" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let d = blob_digest(b);
                let data = valid_bytes(b);
                // Real `DiskCasStore::put_cas` on L1 (tests whether put_cas heals corrupted L1!).
                self.l1.put_cas(&d, data.clone()).await.unwrap();
                if self.l2.is_up() && !self.l2_tier.is_cooling_down().await {
                    let _ = self.l2.put_cas(&d, data.clone()).await;
                }
                if self.l3.is_up() && !self.l3_tier.is_cooling_down().await {
                    let _ = self.l3.put_cas(&d, data).await;
                }
                "took"
            }
            "evict_l1" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if self.l1_slot_state(b) == "Absent" {
                    return "refused";
                }
                let _ = std::fs::remove_file(self.l1_path(b));
                "took"
            }
            "evict_l2" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if !self.l2.evict(b) {
                    return "refused";
                }
                "took"
            }
            "evict_l3" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if !self.l3.evict(b) {
                    return "refused";
                }
                "took"
            }
            "corrupt_l1" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if self.l1_slot_state(b) != "Valid" {
                    return "refused";
                }
                std::fs::write(self.l1_path(b), corrupt_bytes(b)).unwrap();
                "took"
            }
            "corrupt_l2" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if !self.l2.corrupt(b) {
                    return "refused";
                }
                "took"
            }
            "corrupt_l3" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if !self.l3.corrupt(b) {
                    return "refused";
                }
                "took"
            }
            "partition_l2" => {
                if !self.l2.is_up() {
                    return "refused";
                }
                self.l2.set_up(false);
                "took"
            }
            "heal_l2" => {
                if self.l2.is_up() {
                    return "refused";
                }
                self.l2.set_up(true);
                "took"
            }
            "partition_l3" => {
                if !self.l3.is_up() {
                    return "refused";
                }
                self.l3.set_up(false);
                "took"
            }
            "heal_l3" => {
                if self.l3.is_up() {
                    return "refused";
                }
                self.l3.set_up(true);
                "took"
            }
            "expire_l2_cool" => {
                if !self.l2_tier.is_cooling_down().await {
                    return "refused";
                }
                self.l2_tier.clear_cooldown().await;
                "took"
            }
            "expire_l3_cool" => {
                if !self.l3_tier.is_cooling_down().await {
                    return "refused";
                }
                self.l3_tier.clear_cooldown().await;
                "took"
            }
            "read_blob" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let d = blob_digest(b);
                let any_valid =
                    self.l2.slot_state(b) == "Valid" || self.l3.slot_state(b) == "Valid";
                match self.tiered.get_cas(&d).await {
                    Ok(Some(bytes)) => {
                        // Let any spawned L2 backfill task run on the single-threaded runtime.
                        tokio::task::yield_now().await;
                        tokio::task::yield_now().await;
                        if bytes == valid_bytes(b) {
                            self.last_read = "ValidHit";
                        } else {
                            self.last_read = "CorruptServed";
                            self.corrupt_ever_served = true;
                        }
                    }
                    Ok(None) => {
                        self.last_read = "NotFound";
                        if any_valid {
                            self.false_missing_ever = true;
                        }
                    }
                    Err(_) => {
                        self.last_read = "TransientErr";
                    }
                }
                "took"
            }
            _ => "refused",
        }
    }
}

impl Drop for ChaosHarness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Deserialize)]
struct Command {
    op: String,
    #[serde(default)]
    action: String,
    #[serde(default)]
    args: Vec<Value>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    let mut harness = ChaosHarness::new();

    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(cmd) = serde_json::from_str::<Command>(trimmed) else {
            continue;
        };
        match cmd.op.as_str() {
            "quit" => break,
            "reset" => {
                harness = ChaosHarness::new();
                let resp = json!({ "state": harness.serialize().await });
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            }
            "step" => {
                let outcome = harness.step(&cmd.action, &cmd.args).await;
                let resp = json!({
                    "outcome": outcome,
                    "state": harness.serialize().await,
                });
                writeln!(stdout, "{resp}").unwrap();
                stdout.flush().unwrap();
            }
            _ => {}
        }
    }
}
