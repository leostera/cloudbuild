---
id: RFD0005
title: Unified Mesh Peers — Storage Nodes, Tiered Cache Targets, and Caching Relays
status: implemented
authors:
  - Leandro Ostera
created: 2026-12-12
---

# RFD 0005: Unified Mesh Peers — Storage Nodes, Tiered Cache Targets, and Caching Relays

## Motivation

Earlier CloudBuild revisions split the topology into two distinct concepts:
1. A **Host** (Cloudflare Worker + R2, or a standalone server) that stores caches and routes builds.
2. **Nodes** (macOS/Linux/Windows machines) that only connect outbound as compute workers.

In practice, real developer fleets are **build meshes** of heterogeneous machines:
- **`linux_01`** has 64 cores, 121 GiB RAM, an GPU, and fast NVMe storage — it should act as both a **compute peer** and an **L2 NVMe storage/cache peer** (and relay) for the LAN and its hosted Windows VM (`win_01`).
- **A corporate laptop (`macbook-pro`)** may be the only machine on a home LAN with Cloudflare WARP / Access reachability to a hosted hub — it should act as a **relay** so `mac-01` can talk to its local `localhost:8980` daemon and seamlessly traverse `mac-01 → macbook-pro [relay] → Cloudflare Worker`.
- Every machine wants a **local cache policy** (L1 disk cache on NVMe) with ordered fallbacks to peer storage nodes (L2 LAN/Tailscale) and Cloudflare R2 (L3 global, `$0` egress).

## Design

### 1. Composable Peer Roles (One Binary, Every Machine)

Every `cloudbuild` daemon composes four independent roles via `~/.config/cloudbuild/config.toml`:

| Config section | Role | What it provides |
|---|---|---|
| `[agent]` | **`compute`** | Connects to upstream hub (`/mesh/agent`) and executes build/RBE sessions |
| `[storage]` | **`storage`** | Verified SHA-256 disk CAS (`/cas/{sha256}`) + ActionCache (`/ac/{sha256}`) with LRU byte quota |
| `[relay]` | **`relay`** | HTTP + WebSocket listener (default `:9876`) that forwards `/ws`, `/mesh/*`, `/jobs/*`, `/cas/*`, `/ac/*` to upstream with optional read-through/write-through `[storage]` |
| `[rbe]` | **`rbe`** | Local REAPI v2.2 gRPC adapter (`127.0.0.1:8980`) for Bazel, Buck2, and `rustc-wrapper`, backed by the configured `[cache]` tier waterfall |

Build tools **always** talk to `localhost:8980`. Topology changes (direct to Cloudflare, via a MacBook relay, via `linux_01` NVMe cache, or 100% air-gapped LAN) happen purely in daemon config.

### 2. Mesh Capability Advertisement

`NodeCapabilities` (`crates/cloudbuild-protocol/src/mesh.rs`) adds optional peer role advertisements:

```rust
pub struct StorageCapability {
    pub url: String,          // Advertised LAN / Tailscale HTTP(S) base URL
    pub max_bytes: u64,       // Configured LRU quota
    pub used_bytes: u64,      // Current CAS+AC disk footprint
}

pub struct RelayCapability {
    pub url: String,          // Advertised relay HTTP(S) base URL
    pub upstream: String,     // Upstream host alias or URL (never includes secrets)
}
```

Nodes running `[storage]` or `[relay]` automatically advertise the `storage` and/or `relay` capability tags so `cloudbuild nodes` and `cloudbuild nodes info <node>` display them alongside OS, GPUs, and toolchains.

### 3. Verified Disk CAS + LRU Eviction (`DiskCasStore`)

- Layout: `<dir>/cas/<first2>/<sha256>` and `<dir>/ac/<first2>/<sha256>`.
- **Write integrity:** every `put_cas` verifies `sha256(bytes) == digest.hash && bytes.len() == digest.size_bytes` before writing to a `.tmp-<pid>-<seq>` file and atomically renaming into place.
- **Read integrity:** every `get_cas` re-verifies SHA-256; corrupt/truncated files are unlinked and treated as a cache miss.
- **LRU quota enforcement:** reads update file `mtime`; when `used_bytes > max_bytes`, oldest entries by `mtime` are evicted down to 90% of `max_bytes`.
- **Empty digest (`EMPTY_SHA256`)** is handled in-memory without touching disk.

### 4. Tiered Cache Policy (`[cache]` & `TieredCasStore`)

```toml
[cache]
auto_discover = true          # Probe online `storage` mesh peers on LAN/Tailscale (150ms timeout)
write_policy = "primary_plus_async"  # "all" | "primary_plus_async" | "local_only"

[[cache.targets]]
name = "local"
kind = "disk"
path = "~/.cloudbuild/cas"
max_gb = 20
read = true
write = true

[[cache.targets]]
name = "linux_01"
kind = "url"                  # or kind = "node", node = "linux_01"
url = "http://192.168.1.50:9876"
read = true
write = true

[[cache.targets]]
name = "r2"
kind = "remote"
host = "cf"
read = true
write = true
```

**Semantics:**
- **Read waterfall:** queries readable tiers in order (`L1 → L2 → L3`). On first hit at tier `k > 0`, returns the verified bytes immediately and **backfills** earlier writable tiers (`0..k`) asynchronously (or synchronously for local disk).
- **Resilience:** unreachable LAN/Tailscale tiers fail fast (short connect timeout + cooldown circuit breaker) and fall through seamlessly to the next tier (e.g. Cloudflare R2 when away from home).
- **Write policies:**
  - `all`: writes synchronously to all writable tiers (best for strict CI durability).
  - `primary_plus_async` (default): writes synchronously to the first writable tier (e.g. local disk or LAN NVMe) and replicates asynchronously in the background to slower remote tiers (e.g. R2).
  - `local_only`: writes only to local disk tiers (read-through from mesh/R2 without mutating shared caches).

### 5. Caching Mesh Relay (`[relay]`)

A relay binds an HTTP/1.1 + WebSocket listener (e.g. `0.0.0.0:9876`) with:
- **Isolated auth boundary:** validates incoming `Authorization: Bearer <relay_token>` (if configured) from LAN peers, strips it, and injects the relay node's own upstream credentials (`Authorization`, `CF-Access-Client-Id/Secret`) + host TLS/WARP network path when dialing upstream.
- **Loop prevention (`X-CloudBuild-Relay-Hops`):** every relay checks if its own `node_id` is already present in `X-CloudBuild-Relay-Hops` or if hop count `>= max_hops` (default `4`). Cycles immediately return **HTTP `508 Loop Detected`**.
- **Caching fast path:**
  - `GET /cas/{sha256}` / `HEAD /cas/{sha256}` / `GET /ac/{sha256}`: checks local `[storage]` first; on miss, fetches upstream, verifies SHA-256 (for `/cas`), stores locally, and streams back to the downstream peer.
  - `PUT /cas/{sha256}` / `PUT /ac/{sha256}`: verifies SHA-256 (for `/cas`), stores locally, and forwards upstream according to write policy.
- **Full WebSocket & HTTP streaming proxy:** `/ws`, `/mesh/agent`, `/mesh/session/*`, `/mesh/nodes`, `/jobs/*`, and `/healthz` proxy cleanly upstream (with bidirectional WebSocket frame tunneling for `/ws` and `/mesh/*`).

## Formal Verification (`spec/relay_and_cache.spock`)

We formally model and verify four safety invariants + three negative mutation tests in Spock:
1. **`loop_free_relay`**: no request ever visits the same relay node twice, and hop count never exceeds `MAX_HOPS`.
2. **`cas_integrity`**: every blob served from any tier (L1/L2/L3) or backfilled into a local tier matches its content hash; corrupted uploads are rejected before storage.
3. **`quota_bounded`**: after every eviction cycle, local storage bytes stay `<= MAX_QUOTA`.
4. **`auth_isolation`**: upstream credentials are never exposed on inbound hops; unauthenticated inbound requests are never forwarded upstream.
