# cloudbuild

Streaming remote build engine for your own machines (Mac Studio, Linux, Windows) and **Cloudflare Containers**, over one **WebSocket + JSON-RPC 2.0** protocol (+ Bazel HTTP Remote Cache `/cas` & `/ac`).

Ships with **`cargo-cloud`** built in: run `cargo cloud build/check/test` explicitly or install the transparent `cargo` PATH shim so plain `cargo` offloads automatically while `cargo metadata`, `cargo fmt`, and `rust-analyzer` stay local. Use `cloudbuild exec` to offload any other build tool (Vite, Bun, Go, Swift, etc.) to the exact same server.

## Quick start

### 1. Run a build host

On your Mac Studio, Linux box, or Windows workstation:

```sh
TOKEN=$(openssl rand -hex 32)
cloudbuild serve --listen 0.0.0.0:7420 --token "$TOKEN"
```

Or run builds inside a Docker image on a self-hosted host:

```sh
cloudbuild serve --listen 0.0.0.0:7420 --token "$TOKEN" --docker rust:slim-bookworm
```

Or deploy the Cloudflare Worker + Containers backend in [`workers/cloudbuild-worker`](workers/cloudbuild-worker/):

```sh
cd workers/cloudbuild-worker
bun install
# Configure a custom domain + Cloudflare Access in wrangler.local.jsonc (workers_dev stays false)
bun run deploy
```

### 2. Connect your laptop

```sh
cloudbuild host add mac-01 ws://mac-01.local:7420 --token "$TOKEN" --default
cloudbuild ping

# Cargo integration (`cargo cloud ...`):
cargo cloud check
cargo cloud test
cargo cloud build --release

# Generic build offload (e.g. Vite / Bun / Go):
cloudbuild exec --preserve-dir node_modules --artifact-dir dist -- bun run build
```

### 3. Optional transparent `cargo` shim

```sh
cloudbuild shim install
export PATH="$HOME/.cloudbuild/shims:$PATH"

# Now plain `cargo` offloads build/check/clippy/test/bench/doc/nextest:
cargo test

# Bypass for a single command:
CLOUDBUILD=local cargo test
```

## Architecture

- [`crates/cloudbuild-protocol`](crates/cloudbuild-protocol/): Pure typed WebSocket JSON-RPC 2.0 + binary chunk framing (`[version][kind][stream_id][payload]`), aligned with REAPI v2.2 digests (`blake3` + `sha256`).
- [`crates/cloudbuild-sync`](crates/cloudbuild-sync/): `.gitignore`-aware BLAKE3 workspace scanner, content-addressed blob store, and safe delta materializer.
- [`crates/cloudbuild`](crates/cloudbuild/): Unified `cloudbuild` + `cargo-cloud` CLI, PATH shim, WebSocket client, and `serve` daemon (native, Docker, and Bazel HTTP Remote Cache `/cas` & `/ac`).
- [`workers/cloudbuild-worker`](workers/cloudbuild-worker/): Thin Cloudflare Worker + `BuildBox` Durable Object + Container snapshot router running the same `cloudbuild serve` binary.
- [`docs/rfds/RFD0001-cloudbuild.md`](docs/rfds/RFD0001-cloudbuild.md): Protocol, invariants, and design tradeoffs.

## Develop

```sh
bun run check
```

## License

MIT
