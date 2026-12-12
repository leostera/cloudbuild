# Agent instructions for cargo-cloud

## Layout

- `crates/cargo-cloud-protocol/`: Pure typed JSON-RPC 2.0 + binary WebSocket framing (zero I/O).
- `crates/cargo-cloud-sync/`: Deterministic workspace scanner, BLAKE3 CAS manifest, diffing, path safety.
- `crates/cargo-cloud/`: Single binary CLI, PATH shim, WebSocket client, and `serve` daemon.
- `workers/cargo-cloud-worker/`: Cloudflare Worker + Durable Object + Container router (`workers_dev: false`).
- `docs/rfds/`: Architecture RFDs (start with `RFD0001-cargo-cloud.md`).

## Builds and checks

- Rust: `cargo gc build`, `cargo gc test`, `cargo gc clippy --workspace --all-targets -- -D warnings`, and `cargo fmt --all --check`.
- Workers: `bun run typecheck` and `bun run test:workers`.
- Integration: direct to `main` (small focused Conventional Commits).

## Cloudflare Workers security

- Always keep `workers_dev: false` and `preview_urls: false` in `workers/*/wrangler.jsonc`.
- Protect deployments with a custom domain + Cloudflare Access (or fail-closed Bearer token for personal setups).
