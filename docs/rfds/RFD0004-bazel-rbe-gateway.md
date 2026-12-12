# RFD 0004: REAPI v2.2 Remote Build Execution (RBE) Gateway

- **Status**: Implementing
- **Author**: Leo Ostera
- **Date**: 2026-12-12
- **Depends on**: RFD 0001 (`cloudbuild`), RFD 0002 (Mesh Routing), RFD 0003 (R2 CAS & Remote Jobs)

## 1. Summary

Add a **Remote Execution API (REAPI) v2.2** gRPC gateway (`crates/cloudbuild-rbe`, exposed via `cloudbuild rbe`) so **Bazel**, **Buck2**, **Pants**, **Please**, and **Reclient** execute build actions directly across the CloudBuild mesh (`mac-01`, `linux_01`, `win_01`, and elastic Cloudflare Containers) while sharing the fleet-wide **Cloudflare R2** Content-Addressable Storage (`/cas/{sha256}`) and Action Cache (`/ac/{sha256}`).

```text
Bazel / Buck2 / Reclient
  │  gRPC / HTTP2 (REAPI v2.2: Capabilities, CAS, ByteStream, ActionCache, Execution)
  ▼
cloudbuild rbe  (crates/cloudbuild-rbe, tonic HTTP/2 server on 127.0.0.1:8980 or shared host)
  ├── CAS & ActionCache ──► HTTPS /cas/{sha256}, /ac/{sha256} ──► Cloudflare R2 ($0 egress)
  └── Execution ──────────► WSS /ws (Platform → RouteConstraints) ──► MeshHub DO / BuildBox DO
                                                                        ├── mac-01 (macOS / xcode / ios-signing)
                                                                        ├── linux_01  (Linux / GPU / cuda)
                                                                        ├── win_01  (Windows 11 / msvc)
                                                                        └── Cloudflare Containers (generic Linux burst)
```

## 2. Motivation

CloudBuild already operates the three hard pieces of a heterogeneous Remote Build Execution cluster:

1. **Content-Addressable Storage & Action Cache**: Cloudflare R2 (`cloudbuild-artifacts`) with SHA-256 verification, `$0` egress, and 30-day lifecycle TTLs on `cas/` and `ac/`.
2. **Capability-Routed Multi-OS Fleet**: `MeshHub` routes workloads by OS, CPU architecture, GPU presence, and custom capability tags (`ios-signing`, `cuda`, `msvc`) with formal safety proofs (`spec/mesh_router.spock`).
3. **Incremental Remote Execution**: `cloudbuild serve` / `cloudbuild agent` sync workspaces via BLAKE3 CAS, execute arbitrary commands with isolated working directories and environment variables, and stream artifacts back.

Cloudflare Workers do not emit arbitrary HTTP/2 gRPC trailing headers cleanly on long-lived bidirectional/server-streaming RPCs (`Execution.Execute`, `WaitExecution`). Running a thin Rust `tonic` REAPI v2.2 frontend (`cloudbuild rbe`) bridges standard gRPC REAPI clients cleanly onto our existing authenticated HTTPS + WebSocket edge protocol with zero protocol hacks and zero changes to mesh agents.

## 3. REAPI v2.2 Surface

`crates/cloudbuild-rbe` implements all five core services:

| Service | RPCs | Backing Store / Behavior |
|---|---|---|
| `build.bazel.remote.execution.v2.Capabilities` | `GetCapabilities` | Advertises REAPI `2.0`–`2.2`, `SHA256`, `IDENTITY` compression, 4 MiB batch limit, AC updates enabled, execution enabled. |
| `build.bazel.remote.execution.v2.ContentAddressableStorage` | `FindMissingBlobs`, `BatchUpdateBlobs`, `BatchReadBlobs`, `GetTree` | Parallel `HEAD`/`PUT`/`GET` against `/cas/{sha256}` on R2 with empty-blob fast path and SHA-256 digest verification. |
| `google.bytestream.ByteStream` | `Read`, `Write`, `QueryWriteStatus` | Standard `[instance/]blobs/{hash}/{size}` and `[instance/]uploads/{uuid}/blobs/{hash}/{size}` streaming over R2 `/cas/{sha256}`. |
| `build.bazel.remote.execution.v2.ActionCache` | `GetActionResult`, `UpdateActionResult` | Serialized `ActionResult` protobufs stored in R2 `/ac/{action_hash}`. Verifies digest format; never caches non-zero exit codes or `do_not_cache` actions. |
| `build.bazel.remote.execution.v2.Execution` | `Execute`, `WaitExecution` | Streams `google.longrunning.Operation` (`QUEUED` → `EXECUTING` → `COMPLETED`) with `ExecuteOperationMetadata` and `ExecuteResponse`. |

### Zero-`protoc` Build Policy

`crates/cloudbuild-rbe/proto/` stores the minimal REAPI v2.2 `.proto` definitions alongside checked-in generated Rust files under `crates/cloudbuild-rbe/src/gen/`. Normal `cargo build`, Docker container builds, and Windows/macOS/Linux installs never require `protoc`.

## 4. Platform Properties → `MeshHub` RouteConstraints

`Action.platform` (with fallback to `Command.platform` per REAPI v2.2) maps directly to CloudBuild's `RouteConstraints`:

| REAPI `Platform.Property` | CloudBuild `RouteConstraints` |
|---|---|
| `OSFamily` (`linux`, `macos`/`darwin`, `windows`) | `os: Some(OsKind)` |
| `ISA` / `Arch` / `cpu-arch` (`x86_64`/`amd64`, `aarch64`/`arm64`) | `arch: Some(ArchKind)` |
| `gpu` (`true`, `1`, `yes`) | `gpu: true` |
| `cloudbuild:require` / `tag` / `tags` (comma-separated) | `require_tags: Vec<CapabilityTag>` |
| `cloudbuild:node` | `node: Some(NodeId)` |
| `cloudbuild:fallback` (`container`, `none`) | `fallback: FallbackPolicy` |
| `cloudbuild:min-ram-mb` | `min_memory_mb: Some(u64)` |

When an action omits `OSFamily`, the gateway applies the operator's `--default-os` (if configured) or leaves `os` unconstrained so `MeshHub` routes to the best available node or elastic container. Hardware/OS-constrained actions retain `MeshHub`'s strict fail-fast 503 guarantee (never silently routed to an incompatible host).

## 5. Action Execution Lifecycle

1. **ActionCache lookup**: Unless `ExecuteRequest.skip_cache_lookup` is set, query `/ac/{action_digest.hash}`. If present (and its referenced output blobs exist), immediately stream a completed `Operation` with `cached_result = true`.
2. **Fetch `Action` and `Command`**: Read and decode both protobufs from CAS. Verify `Command.arguments` is non-empty.
3. **Materialize `input_root_digest`**: Recursively walk `Directory` nodes in CAS into a flat in-memory manifest of files (content + executable bit), directories, and symlinks.
4. **Route & Connect**: Map `Platform.properties` → `RouteConstraints` and open an authenticated WebSocket (`/ws`) to `cloudbuild-worker` with workspace ID `rbe-{short_action_hash}-{nonce}`.
5. **Sync Inputs**: Sync input files to the routed node via native BLAKE3 CAS (`workspace.diff` → `blob.put` binary frames → `workspace.apply`). Ensure parent directories of declared `output_paths` / `output_files` / `output_directories` and any input symlinks exist before running the command.
6. **Execute**: Run `Command.arguments` with `Command.environment_variables` and `Command.working_directory` via `exec.run`, capturing `stdout` and `stderr` separately.
7. **Collect Outputs → R2 CAS**:
   - Upload `stdout` and `stderr` to R2 CAS (`stdout_digest`, `stderr_digest`, inlining `stdout_raw`/`stderr_raw` up to 64 KiB).
   - For each declared `output_paths` / `output_files` / `output_directories`, pull files from the node via `artifact.get`, hash with SHA-256, upload every blob to R2 CAS (`/cas/{sha256}`), and construct REAPI `OutputFile` entries and `OutputDirectory` `Tree` protobufs (also uploaded to R2 CAS).
8. **ActionCache Commit**: Only if `exit_code == 0`, `!action.do_not_cache`, and **all** output blobs + tree blobs have been durably committed to CAS, upload `ActionResult` to R2 `/ac/{action_digest.hash}`.
9. **Stream Completion**: Emit final `Operation { done: true, response: Any(ExecuteResponse) }` and cleanly close the WebSocket so the mesh node slot returns to `0/N`.

## 6. Formal Verification (`spec/rbe_execution.spock`)

`spec/rbe_execution.spock` formally models and verifies:

- **`cas_integrity`**: Every blob committed to CAS matches its declared SHA-256 digest.
- **`no_poisoned_action_cache`**: The Action Cache never holds a result from a non-zero exit code, never holds a result for a `do_not_cache` action, and never holds a result whose outputs are not committed in CAS.
- **`platform_routing_safety`**: Platform-constrained actions only execute on nodes satisfying their OS/capability requirements.
- **`cache_hit_outputs_exist`**: Any Action Cache hit returned to a client guarantees all output blobs exist in CAS.

Intentional bug counterexample models (`bug_cache_failed_action`, `bug_cache_before_cas_upload`) verify the invariants catch both classic RBE caching bugs.

## 7. CLI UX

When you install the CloudBuild daemon, the local REAPI v2.2 RBE gateway starts **automatically** on `127.0.0.1:8980` (`[rbe]` in `~/.config/cloudbuild/config.toml`), so Bazel/Buck2 work out of the box without keeping a foreground proxy terminal open:

```bash
# On a compute node (joins mesh + listens locally on grpc://127.0.0.1:8980)
cloudbuild install

# On a laptop / client-only machine (local RBE gateway only, does not join mesh as a worker)
cloudbuild install --no-agent

# Verify daemon + local RBE listener status
cloudbuild status

# Optional: run foreground RBE gateway on a custom port or with default routing flags
cloudbuild rbe --listen 127.0.0.1:8980

# Point Bazel straight at the always-on local daemon (or add to ~/.bazelrc)
bazel build --remote_executor=grpc://127.0.0.1:8980 //...

# Route Linux actions to linux_01 (GPU) or macOS actions to mac-01
bazel build \
  --remote_executor=grpc://127.0.0.1:8980 \
  --remote_default_exec_properties=OSFamily=linux \
  --remote_default_exec_properties=gpu=true \
  //...
```
