# RFD0001 - cargo-cloud: Streaming Remote Cargo Builds over WebSocket JSON-RPC

- Feature Name: `cargo-cloud-architecture`
- Status: Proposal
- Author: `@leostera`
- Start Date: `2026-12-12`
- Mode: Proposal RFD

## Summary

`cargo-cloud` offloads Cargo builds, checks, clippy, and tests from a developer laptop to remote build hosts—either self-hosted machines (`cargo-cloud serve` on macOS, Linux, or Windows, natively or in Docker) or Cloudflare Containers behind a thin Durable Object router (`./workers/cargo-cloud-worker`). Both self-hosted servers and Cloudflare Containers run the exact same `cargo-cloud serve` binary and speak one streaming **WebSocket + JSON-RPC 2.0 + binary chunk** protocol. Locally, users can invoke `cargo cloud <cmd>` explicitly or install a transparent PATH shim (`~/.cargo-cloud/shims/cargo`) that offloads heavy build commands while passing metadata and local tooling commands straight through.

## Motivation

Rust compilation is CPU-, RAM-, and disk-intensive:

1. **Laptop thermal and battery wall:** Compiling large Rust workspaces (or running multiple coding agents in parallel) saturates laptop CPUs, throttles machines, and burns battery—even when a faster Mac Studio, Linux workstation, or cloud container is available.
2. **Existing tools are tied to SSH/rsync or one host:** Traditional `cargo-remote` shells out to `ssh` and `rsync`, requiring SSH keys, host rsync versions, and manual flags, and cannot target serverless container platforms like Cloudflare Containers.
3. **Target and toolchain heterogeneity:** macOS developers need `aarch64-apple-darwin` binaries (which a Mac Studio running natively produces trivially, while a Linux container cannot), whereas Linux builds, `cargo check`, `cargo clippy`, and pure-Rust tests run great in Linux containers or Cloudflare Containers with custom toolchains.

## Goals

- **One protocol, one server binary:** `cargo-cloud serve` handles both self-hosted machines (macOS, Linux, Windows; native or Docker) and the process running inside a Cloudflare Container.
- **Streaming WebSocket + JSON-RPC 2.0:** Real-time stdout/stderr streaming with ANSI colors, structured lifecycle events, immediate build cancellation on Ctrl-C / disconnect, and zero-base64 binary frames for source uploads and artifact downloads.
- **Content-addressed delta sync:** BLAKE3 manifest diffing syncs only changed non-ignored files; repeat builds upload zero blobs.
- **Safe transparent PATH shim:** `~/.cargo-cloud/shims/cargo` offloads build/check/clippy/test/bench/doc/nextest while passing `metadata`, `fmt`, `locate-project`, `add`, `remove`, `update`, and `version` straight to the real local `cargo`.
- **Warm Cloudflare Containers via snapshots:** The Worker uses `scheduling_policy: "durable_object"`, named images, runtime instance sizing, and `ctx.container.snapshotContainer()` to preserve `target/` and `$CARGO_HOME` across container sleeps.
- **Fail-closed authentication:** Bearer tokens (constant-time compared) or Cloudflare Access JWT verification; `workers_dev: false` and `preview_urls: false` on all Workers.

## Non-goals

- **Distributed per-crate compilation (like `sccache` or Bazel RBE):** `cargo-cloud` runs whole Cargo invocations remotely with persistent remote `target/` directories.
- **Cross-compiling macOS binaries inside Linux containers:** Target-aware host routing sends `apple-darwin` builds to macOS hosts (e.g. a Mac Studio) and Linux/check builds to Linux or Cloudflare hosts.
- **SSH/rsync transport:** Everything speaks HTTPS/WSS so firewalls, Cloudflare Access, and NAT work uniformly.

## Domain Model & Invariants

| Entity | Representation | Invariants |
| --- | --- | --- |
| `HostName` | `[a-z0-9][a-z0-9._-]{0,63}` | Unique key in user host registry (`~/.config/cargo-cloud/config.toml`). |
| `WorkspaceId` | `[a-z0-9][a-z0-9_-]{0,63}` | Deterministic per local workspace; isolates `src/` and `target/` on the server. |
| `RelPath` | Normalized UTF-8 `/` path | Non-empty, relative, no `..` or `.` segments, no NUL, never inside `.git/` or root `target/`. |
| `ContentHash` | 64-char lowercase hex | Exact BLAKE3-256 digest of blob bytes. Server verifies before committing to CAS. |
| `BuildId` | Opaque unique string | At most one active build mutates a given `WorkspaceId` at a time (per-workspace mutex). |

Key safety invariants:

1. **Path containment:** Every file written during `workspace.apply` or read during `artifact.get` is parsed into a `RelPath` and verified to remain strictly under the workspace root; symlinks are validated to never escape.
2. **Content integrity:** `blob.put` writes to a temp file, hashes streamed bytes with BLAKE3, rejects mismatches, and atomically renames into `<state_dir>/blobs/<prefix>/<hash>`.
3. **Workspace serialization:** A per-workspace async lock serializes `workspace.apply` + `cargo.exec` so concurrent builds on the same workspace cannot race on source files or `target/`.
4. **Cancellation on disconnect:** Dropping a WebSocket connection cancels any running child process owned by that connection.
5. **Fail-closed auth:** Requests without valid auth are rejected with `401` before WebSocket upgrade unless the server was explicitly started with `--allow-unauthenticated` on loopback.

## Guide-level explanation

### Self-hosted server (Mac Studio, Linux, Windows)

```sh
# On your Mac Studio or Linux server:
cargo cloud serve --listen 0.0.0.0:7420 --token "$CARGO_CLOUD_TOKEN"
# Or run builds inside a Docker image on a Linux host:
cargo cloud serve --listen 0.0.0.0:7420 --token "$CARGO_CLOUD_TOKEN" --docker rust:1.89
```

### Cloudflare Worker + Containers (`./workers/cargo-cloud-worker`)

```sh
cd workers/cargo-cloud-worker
bun install
# Configure custom domain + Cloudflare Access in wrangler.jsonc (workers_dev stays false)
bun run deploy
```

### Client setup & transparent shim

```sh
cargo cloud host add mac-01 ws://mac-01.local:7420 --token "$CARGO_CLOUD_TOKEN" --default
cargo cloud host add cf wss://build.example.com --token "$CF_TOKEN" --image rust-stable

cargo cloud ping

# Explicit invocation:
cargo cloud check
cargo cloud test
cargo cloud build --release --host cf

# Optional transparent shim (every `cargo build/check/clippy/test` runs remotely):
cargo cloud shim install
export PATH="$HOME/.cargo-cloud/shims:$PATH"

# Escape hatch for one local command:
CARGO_CLOUD=local cargo test
```

## Reference-level explanation

### Wire protocol: WebSocket + JSON-RPC 2.0 + Binary Frames

Connections upgrade at `GET /ws` with headers:
- `Authorization: Bearer <token>` (or `CF-Access-Client-Id` / `CF-Access-Client-Secret` / `Cf-Access-Jwt-Assertion`)
- `X-Cargo-Cloud-Workspace: <workspace_id>` (used by Cloudflare Worker to route to `env.BUILD_BOX.getByName(workspaceId)`)
- Optional `X-Cargo-Cloud-Image: <image_name>` and `X-Cargo-Cloud-Instance: <instance_type>`

**Text frames** carry JSON-RPC 2.0 objects (`jsonrpc: "2.0"`).

**Binary frames** carry raw file/artifact chunks with a 6-byte big-endian header:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  version (1)  |    kind (1)   |         stream_id (hi)        |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         stream_id (lo)        |         payload bytes ...
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

- `version = 1`
- `kind = 1`: `BlobChunk` (client → server, for `blob.put`)
- `kind = 2`: `ArtifactChunk` (server → client, for `artifact.get`)
- `kind = 3`: `StdinChunk` (client → server, reserved for interactive stdin)

#### Minimal end-to-end trace (one edit, one `cargo build`)

1. Client → Server (`host.info`):
   `{"jsonrpc":"2.0","id":1,"method":"host.info","params":{}}`
   Server → Client:
   `{"jsonrpc":"2.0","id":1,"result":{"protocol_version":1,"target_triple":"aarch64-apple-darwin","os":"macos","arch":"aarch64","cpus":16,"runner":"native","cargo_version":"cargo 1.100.0","rustc_version":"rustc 1.100.0","images":[]}}`
2. Client scans workspace (ignoring `.gitignore`, `.git/`, `target/`) and sends `workspace.diff`:
   `{"jsonrpc":"2.0","id":2,"method":"workspace.diff","params":{"workspace_id":"my-app-a1b2c3d4","manifest":{"entries":[{"path":"Cargo.toml","kind":"file","hash":"...","len":210,"mode":420},{"path":"src/main.rs","kind":"file","hash":"...","len":54,"mode":420}]}}}`
   Server checks CAS and replies:
   `{"jsonrpc":"2.0","id":2,"result":{"missing_blobs":["<hash-of-src-main-rs>"]}}`
3. For each missing blob, client opens a `blob.put` request (`stream_id = 1`), sends 1..N binary `BlobChunk` frames (64 KiB each), and server verifies BLAKE3 and responds:
   `{"jsonrpc":"2.0","id":3,"result":{"stored":true,"hash":"..."}}`
4. Client sends `workspace.apply` with the manifest. Server materializes changed/new files from CAS and removes deleted paths (preserving `target/`):
   `{"jsonrpc":"2.0","id":4,"result":{"written":1,"deleted":0,"unchanged":1}}`
5. Client sends `exec.run` (tool-agnostic — works for `cargo`, `vite`/`pnpm`, `go`, etc.):
   `{"jsonrpc":"2.0","id":5,"method":"exec.run","params":{"workspace_id":"my-app-a1b2c3d4","program":"cargo","args":["build"],"color":"always","fetch_artifacts":true,"env":{},"artifact_dirs":[]}}`
   Server streams notifications as output arrives:
   `{"jsonrpc":"2.0","method":"exec.output","params":{"build_id":"b-1","stream":"stderr","text":"   Compiling my-app v0.1.0 (/workspace/src)\n"}}`
   Then responds when the command exits:
   `{"jsonrpc":"2.0","id":5,"result":{"build_id":"b-1","exit_code":0,"duration_ms":842,"workspace_root":"/state/workspaces/my-app-a1b2c3d4/src","artifacts":[{"path":"target/debug/my-app","hash":"...","len":481230,"mode":493,"executable":true}]}}`
6. For each requested artifact, client sends `artifact.get` (`stream_id = 2`). Server streams `ArtifactChunk` binary frames, then responds `{ hash, len, mode }`. Client verifies BLAKE3 and atomically writes `target/debug/my-app`.

### Interoperability: Bazel HTTP Remote Cache & REAPI v2

Alongside `/ws`, `cargo-cloud serve` and `workers/cargo-cloud-worker` expose the standard **Bazel HTTP Remote Cache** (`/cas/{sha256}` with SHA-256 verification and `/ac/{sha256}`) behind the same fail-closed auth. Digests align with REAPI v2.2 (`blake3` + `sha256`), allowing native REAPI v2 gRPC (`Capabilities`, `CAS`, `ByteStream`, `ActionCache`, `Execution`) to layer onto `cargo-cloud serve` in a follow-up slice without changing the core storage model.

### Shim command classification

| Cargo subcommand | Default routing | Reason |
| --- | --- | --- |
| `build`, `b`, `check`, `c`, `clippy`, `test`, `t`, `bench`, `doc`, `nextest`, `rustc` | **Remote** | Heavy compilation / verification; benefits from remote CPU & warm cache. |
| `run`, `r` | **Remote build + local exec** (v1: fetch binary & exec locally; `--remote-run` runs on host) | Needs local stdio/env/OS by default. |
| `metadata`, `locate-project`, `pkgid`, `fmt`, `add`, `remove`, `update`, `tree`, `version`, `help`, `login`, `publish`, `cloud`, `gc` | **Local passthrough** | Tools like `rust-analyzer` expect local paths and fast local metadata. |

### Cloudflare Worker + Containers (`./workers/cargo-cloud-worker`)

- Uses `scheduling_policy: "durable_object"` with a SQLite-backed `BuildBox` Durable Object keyed by `WorkspaceId`.
- On each `/ws` request:
  1. Worker authenticates Bearer token (timing-safe) or Cloudflare Access JWT (`fail-closed`).
  2. Routes to `env.BUILD_BOX.getByName(workspaceId)`.
  3. `BuildBox` starts its container from the stored `containerSnapshot` (if matching the requested image key) or from `ctx.container.images[imageName]`, with `enableInternet: true` (for crates.io fetches) and `instance` (default `"standard-4"`).
  4. Waits for `http://container/health` on port `8080` (sharing the readiness promise across concurrent callers).
  5. Forwards the WebSocket upgrade directly via `ctx.container.getTcpPort(8080).fetch(forwarded)`.
  6. Schedules a Durable Object alarm after build idle time to call `ctx.container.snapshotContainer({})` and store the snapshot handle in DO SQLite storage, preserving `$CARGO_HOME` and `target/` across container sleeps (up to Cloudflare's 30-day snapshot TTL).

## Drawbacks & Tradeoffs

- **Network round-trip on small edits:** Even with delta sync, a 1-file `cargo check` adds 1–3 RTTs over local builds. Worth it on large workspaces or parallel agent runs; `CARGO_CLOUD=local` bypasses instantly.
- **Native system dependencies:** Projects linking against local macOS frameworks or custom system C libraries need matching host environments (Mac Studio native server or a custom Dockerfile image).
- **Cloudflare Container disk cap (20 GB default):** Very large monorepo `target/` dirs can hit 20 GB unless periodically compacted (running `cargo gc` inside the container image mitigates this cleanly).

## Alternatives Considered

1. **HTTP + SSE instead of WebSocket + JSON-RPC:** Simpler initially, but awkward for bidirectional streaming (stdin, cancellation, pipelined binary chunk uploads) and requires extra coordination to keep Cloudflare Containers active during long builds. WebSocket keeps the Durable Object + Container alive naturally and supports clean cancellation on drop.
2. **SSH + rsync (classic `cargo-remote`):** Cannot target Cloudflare Containers, requires SSH config and rsync per OS (especially painful on Windows), and cannot share a content-addressed blob cache across workspaces.
3. **Forcing Docker on all self-hosted servers:** Breaks native macOS (`aarch64-apple-darwin`) builds on a Mac Studio and adds unnecessary Linux VM overhead on macOS/Windows hosts.

## Unresolved Questions (Implementation-time)

- Whether `cargo-cloud serve` should auto-invoke `cargo gc` after builds when `cargo-gc` is installed on the server.
- Multi-host target auto-routing priority rules when multiple hosts match a target triple.
