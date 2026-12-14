# Contributing to cloudbuild

## Repository layout

- [`crates/cloudbuild`](crates/cloudbuild/) — Unified `cloudbuild` + `cargo-cloud` CLI, `rustc-wrapper`, local daemon, direct LAN router (`local_mesh.rs`), relay, Mesh Docker Proxy, and `dash` TUI.
- [`crates/cloudbuild-protocol`](crates/cloudbuild-protocol/) — WebSocket JSON-RPC 2.0 + binary framing, routing constraints, dynamic capability probes, and REAPI-aligned digests (`blake3` + `sha256`).
- [`crates/cloudbuild-sync`](crates/cloudbuild-sync/) — `.gitignore`-aware BLAKE3 workspace scanner, LZ4 pack transfers, and safe delta materializer.
- [`crates/cloudbuild-rbe`](crates/cloudbuild-rbe/) — Zero-`protoc` REAPI v2.2 gRPC gateway (`Execution`, `CAS`, `ByteStream`, `ActionCache`, `Capabilities`) and resilient 3-tier `TieredCasStore` / `DiskCasStore`.
- [`crates/cloudbuild-vfs-core`](crates/cloudbuild-vfs-core/) & [`crates/cloudbuild-vfs`](crates/cloudbuild-vfs/) — Manifest format, L1/L2-LAN/R2 blob fetcher, and lazy NFSv3/FUSE VFS daemon.
- [`workers/cloudbuild-worker`](workers/cloudbuild-worker/) — Cloudflare Worker (`MeshHub`, `JobHub`, `BuildBox` Containers, `CacheLedger` DO, R2 CAS, `/mcp`, `/jobs`, `/api/*` VFS API, and web dashboard).
- [`packages/vp-cloudbuild`](packages/vp-cloudbuild/) — Vite / Vite+ (`vp`) plugin with remote build offload and lazy VFS `autoMount`.
- [`apps/menubar`](apps/menubar/) — Native Swift macOS menu bar app.
- [`sites/cloudbuild.leostera.dev`](sites/cloudbuild.leostera.dev/) — Project website.
- [`spec/`](spec/) — 55 Spock formal models + real Rust & TypeScript `spock test` chaos DST harnesses.
- [`formal/CloudBuild.lean`](formal/CloudBuild.lean) — 20 Lean 4.36.0 machine-checked unbounded theorems (`0 sorry`).
- [`docs/rfds/`](docs/rfds/) — Architecture RFDs (0001–0005).

## Checks & formal verification

Run the full check suite before opening a PR:

```sh
bun run check       # cargo fmt, clippy -D warnings, cargo test, TS typecheck, worker & site tests
bun run check:spec  # 55 Spock models (exhaustive BFS + 5 unbounded inductive proofs)
bun run check:dst   # Real Rust & TypeScript chaos DST via `spock test`
bun run check:lean  # 20 Lean 4 machine-checked proofs (0 sorry, 0 axioms)
```

## Deploying the Cloudflare Worker

`cloudbuild` uses the `cf` CLI (`cloudflare.config.ts` + gitignored `cloudflare.local.json`) with `workersDev: false` and `previewUrls: false`:

```sh
cd workers/cloudbuild-worker
DOCKER_HOST="unix://$HOME/.cloudbuild/docker.sock" cf deploy
```
