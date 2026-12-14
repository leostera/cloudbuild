//! Real `spock test` (`mode = drive`) Rust DST harness directly driving the production
//! `cloudbuild_rbe::cas::{DiskCasStore, CacheTier, TieredCasStore, CacheWritePolicy, CasStore}`
//! against `spec/rbe_cas_resilience.spock`.

use std::collections::{HashMap, HashSet};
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

const BLOBS: [&str; 2] = ["b1", "b2"];

fn blob_bytes(name: &str) -> Bytes {
    Bytes::from(format!("cloudbuild-dst-payload-{name}"))
}

fn blob_digest(name: &str) -> Digest {
    let data = blob_bytes(name);
    Digest {
        hash: sha256_hex(&data),
        size_bytes: data.len() as i64,
    }
}

/// Fault-injecting in-memory remote CAS simulating `HttpR2Cas` (including `known_present`
/// memoization + transient 502 injection + remote eviction).
struct FaultyRemoteCas {
    blobs: Mutex<HashMap<String, Bytes>>,
    known_present: Mutex<HashSet<String>>,
    healthy: AtomicBool,
}

impl FaultyRemoteCas {
    fn new() -> Self {
        Self {
            blobs: Mutex::new(HashMap::new()),
            known_present: Mutex::new(HashSet::new()),
            healthy: AtomicBool::new(true),
        }
    }

    fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::SeqCst)
    }

    fn set_healthy(&self, ok: bool) {
        self.healthy.store(ok, Ordering::SeqCst);
    }

    fn has_raw(&self, hash: &str) -> bool {
        self.blobs.lock().unwrap().contains_key(hash)
    }

    fn known_has(&self, hash: &str) -> bool {
        self.known_present.lock().unwrap().contains(hash)
    }

    fn evict_raw(&self, hash: &str) -> bool {
        self.blobs.lock().unwrap().remove(hash).is_some()
    }
}

#[async_trait]
impl CasStore for FaultyRemoteCas {
    async fn contains_cas(&self, digest: &Digest) -> Result<bool> {
        if self.known_present.lock().unwrap().contains(&digest.hash) {
            return Ok(true);
        }
        if !self.is_healthy() {
            bail!("injected transient remote 502");
        }
        let present = self.blobs.lock().unwrap().contains_key(&digest.hash);
        if present {
            self.known_present
                .lock()
                .unwrap()
                .insert(digest.hash.clone());
        }
        Ok(present)
    }

    async fn invalidate_cas(&self, digest: &Digest) {
        self.known_present.lock().unwrap().remove(&digest.hash);
    }

    async fn get_cas(&self, digest: &Digest) -> Result<Option<Bytes>> {
        if !self.is_healthy() {
            bail!("injected transient remote 502");
        }
        let found = self.blobs.lock().unwrap().get(&digest.hash).cloned();
        if found.is_some() {
            self.known_present
                .lock()
                .unwrap()
                .insert(digest.hash.clone());
        } else {
            self.known_present.lock().unwrap().remove(&digest.hash);
        }
        Ok(found)
    }

    async fn put_cas(&self, digest: &Digest, data: Bytes) -> Result<()> {
        if !self.is_healthy() {
            bail!("injected transient remote 502");
        }
        self.blobs.lock().unwrap().insert(digest.hash.clone(), data);
        self.known_present
            .lock()
            .unwrap()
            .insert(digest.hash.clone());
        Ok(())
    }

    async fn get_ac(&self, _action_hash: &str) -> Result<Option<Bytes>> {
        Ok(None)
    }

    async fn put_ac(&self, _action_hash: &str, _data: Bytes) -> Result<()> {
        Ok(())
    }
}

struct Harness {
    dir: PathBuf,
    l1: Arc<DiskCasStore>,
    remote: Arc<FaultyRemoteCas>,
    remote_tier: Arc<CacheTier>,
    tiered: TieredCasStore,
    last_get: &'static str,
    false_missing_occurred: bool,
    write_skipped_l1: bool,
}

static RUN_SEQ: AtomicU64 = AtomicU64::new(1);

impl Harness {
    fn new() -> Self {
        let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("cloudbuild-cas-dst-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let l1 = Arc::new(DiskCasStore::open(dir.clone(), 64 * 1024 * 1024).unwrap());
        let remote = Arc::new(FaultyRemoteCas::new());
        let l1_tier = Arc::new(CacheTier::new("l1", l1.clone(), true, true, true));
        let remote_tier = Arc::new(CacheTier::new("l3", remote.clone(), true, true, false));
        // Use synchronous `All` write policy so replication completes deterministically within step.
        let tiered = TieredCasStore::new(vec![l1_tier, remote_tier.clone()], CacheWritePolicy::All);
        Self {
            dir,
            l1,
            remote,
            remote_tier,
            tiered,
            last_get: "NoRead",
            false_missing_occurred: false,
            write_skipped_l1: false,
        }
    }

    fn l1_blob_path(&self, name: &str) -> PathBuf {
        let d = blob_digest(name);
        self.dir.join("cas").join(&d.hash[..2]).join(&d.hash)
    }

    async fn l1_has(&self, name: &str) -> bool {
        let d = blob_digest(name);
        self.l1.contains_cas(&d).await.unwrap_or(false)
    }

    async fn serialize(&self) -> Value {
        let mut l1_entries = Vec::new();
        let mut l3_entries = Vec::new();
        let mut kp_entries = Vec::new();
        for b in BLOBS {
            let d = blob_digest(b);
            l1_entries.push(json!([b, self.l1_has(b).await]));
            l3_entries.push(json!([b, self.remote.has_raw(&d.hash)]));
            kp_entries.push(json!([b, self.remote.known_has(&d.hash)]));
        }
        json!({
            "l1_has": l1_entries,
            "l3_has": l3_entries,
            "known_present": kp_entries,
            "remote_healthy": self.remote.is_healthy(),
            "fail_streak": self.remote_tier.failure_streak(),
            "in_cooldown": self.remote_tier.is_cooling_down().await,
            "last_get": self.last_get,
            "false_missing_occurred": self.false_missing_occurred,
            "write_skipped_l1": self.write_skipped_l1,
        })
    }

    async fn step(&mut self, action: &str, args: &[Value]) -> &'static str {
        let short = action.rsplit("::").next().unwrap_or(action);
        match short {
            "put_blob" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if self.l1_has(b).await {
                    return "refused";
                }
                let d = blob_digest(b);
                let data = blob_bytes(b);
                // Write directly to L1; replicate to L3 only if remote is healthy & not cooling down.
                self.l1.put_cas(&d, data.clone()).await.unwrap();
                if self.remote.is_healthy() && !self.remote_tier.is_cooling_down().await {
                    let _ = self.remote.put_cas(&d, data).await;
                }
                "took"
            }
            "evict_l1" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                if !self.l1_has(b).await {
                    return "refused";
                }
                let _ = std::fs::remove_file(self.l1_blob_path(b));
                "took"
            }
            "remote_evict" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let d = blob_digest(b);
                if !self.remote.evict_raw(&d.hash) {
                    return "refused";
                }
                "took"
            }
            "inject_remote_fault" => {
                if !self.remote.is_healthy() {
                    return "refused";
                }
                self.remote.set_healthy(false);
                "took"
            }
            "recover_remote" => {
                if self.remote.is_healthy() {
                    return "refused";
                }
                self.remote.set_healthy(true);
                "took"
            }
            "expire_cooldown" => {
                if !self.remote_tier.is_cooling_down().await {
                    return "refused";
                }
                self.remote_tier.clear_cooldown().await;
                "took"
            }
            "get_cas" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let d = blob_digest(b);
                let existed_in_l3 = self.remote.has_raw(&d.hash);
                match self.tiered.get_cas(&d).await {
                    Ok(Some(_)) => {
                        self.last_get = "Found";
                    }
                    Ok(None) => {
                        self.tiered.invalidate_cas(&d).await;
                        self.last_get = "NotFound";
                        if existed_in_l3 {
                            self.false_missing_occurred = true;
                        }
                    }
                    Err(_) => {
                        self.last_get = "TransientErr";
                    }
                }
                "took"
            }
            "bytestream_write" => {
                let Some(b) = args.first().and_then(Value::as_str) else {
                    return "refused";
                };
                let d = blob_digest(b);
                let data = blob_bytes(b);
                // Matches `RbeService::write`: short-circuit ONLY on `contains_cas_local`!
                let already_local = self.tiered.contains_cas_local(&d).await.unwrap_or(false);
                if already_local {
                    if !self.l1_has(b).await {
                        self.write_skipped_l1 = true;
                    }
                } else {
                    self.l1.put_cas(&d, data.clone()).await.unwrap();
                    if self.remote.is_healthy() && !self.remote_tier.is_cooling_down().await {
                        let _ = self.remote.put_cas(&d, data).await;
                    }
                }
                "took"
            }
            _ => "refused",
        }
    }
}

impl Drop for Harness {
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
    let mut harness = Harness::new();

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
                harness = Harness::new();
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
