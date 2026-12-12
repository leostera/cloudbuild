# Agent instructions for cloudbuild

## Layout

- `crates/cloudbuild-protocol/`: Pure typed JSON-RPC 2.0 + binary WebSocket framing (zero I/O).
- `crates/cloudbuild-sync/`: Deterministic workspace scanner, BLAKE3 CAS manifest, diffing, path safety.
- `crates/cloudbuild/`: Unified `cloudbuild` CLI/server + `cargo-cloud` Cargo subcommand & PATH shim.
- `workers/cloudbuild-worker/`: Cloudflare Worker + `BuildBox` Durable Object + Container router (`workers_dev: false`).
- `docs/rfds/`: Architecture RFDs (start with `RFD0001-cloudbuild.md`).

## Builds and checks

- Rust: `cargo gc build`, `cargo gc test`, `cargo gc clippy --workspace --all-targets -- -D warnings`, and `cargo fmt --all --check`.
- Workers: `bun run typecheck` and `bun run test:workers`.
- Integration: direct to `main` (small focused Conventional Commits).

## Cloudflare Workers security

- Always keep `workers_dev: false` and `preview_urls: false` in `workers/*/wrangler.jsonc`.
- Never commit personal account IDs, domains, or tokens — keep local deploy configs in gitignored `wrangler.local.jsonc`.
- Protect deployments with a custom domain + Cloudflare Access (verified before deploying).
