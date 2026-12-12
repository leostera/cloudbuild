# RFD 0003 — Unified R2 CAS, Remote Jobs API, and MCP `files` + `tasks` Extensions

- **Status**: Implemented
- **Authors**: Leo Ostera, Pi
- **Related**:
  - [RFD 0001 — CloudBuild](./RFD0001-cloudbuild.md)
  - [RFD 0002 — Mesh Hub & Capability-Based Routing](./RFD0002-mesh-routing.md)
  - [MCP Files Extension (`io.modelcontextprotocol/files`, SEP-3635)](https://github.com/modelcontextprotocol/experimental-ext-file-uploads)
  - [MCP Tasks Extension (`io.modelcontextprotocol/tasks`, SEP-2663)](https://github.com/modelcontextprotocol/ext-tasks)

## 1. Problem Statement

RFD 0001 and RFD 0002 built a fast, capability-routed build mesh across physical machines (`mac-01`, `linux_01`, `win_01`) and elastic Cloudflare Containers. Two gaps remain:

1. **No remote task / job submission API for AI agents over `/mcp`.** Today `/mcp` is read-only (`list_nodes`, `list_builds`, `route_preview`). Agents without the local `cloudbuild` CLI cannot submit a remote command, stream `stdout`/`stderr`, cancel a runaway job, or fetch produced artifacts — especially for **private local repositories** with uncommitted edits.
2. **Large binary transfers stream through Durable Object WebSockets and have no fleet-wide object store.** Small incremental source diffs (1 KB – 4 MiB) are ideal over WebSocket, but multi-hundred-MB archives, build artifacts (`.ipa`, `.dmg`, `.exe`, model weights), and Bazel `/cas/{sha256}` blobs belong in **Cloudflare R2** (`$0.015/GB-month`, `$0` egress, automatic lifecycle expiry).

## 2. Architecture Overview

One shared core engine inside `workers/cloudbuild-worker/` powers **all** callers (local CLI, REST, plain `/mcp` tools, and spec-compliant MCP `files` + `tasks` clients):

```
                           ┌─────────────────────────────────────────┐
  CLI / Agent / MCP ──────►│  cloudbuild-worker (Cloudflare Edge)    │
  (plain tools OR          │  ├─ /mcp  (files + tasks + plain tools) │
   io.mcp/files + tasks)   │  ├─ /jobs (REST lifecycle + logs)       │
                           │  ├─ /cas/:sha256, /ac/:sha256 (R2 CAS)  │
                           │  ├─ /mcp/uploads/:id  ──► R2 staging/   │
                           │  ├─ /mcp/downloads/:id ◄─ R2 cas/       │
                           │  ├─ JobRunner DO (durable job/upload    │
                           │  │    SQLite state + WS RPC client)     │
                           │  └─ MeshHub DO ──► mac-01 /         │
                           │                    linux_01 /          │
                           │                    win_01 /          │
                           │                    BuildBox Container   │
                           └─────────────────────────────────────────┘
                                         │               ▲
                                         ▼               │
                           ┌─────────────────────────────────────────┐
                           │  R2 Bucket: cloudbuild-artifacts        │
                           │  ├─ staging/   (1d lifecycle TTL)       │
                           │  ├─ ephemeral/ (1d lifecycle TTL)       │
                           │  ├─ cas/       (30d lifecycle TTL)      │
                           │  ├─ ac/        (30d lifecycle TTL)      │
                           │  └─ logs/      (30d lifecycle TTL)      │
                           └─────────────────────────────────────────┘
```

## 3. R2 Storage Layout & Cost-to-Serve

| Prefix | Contents | Lifecycle Rule | Notes |
|---|---|---|---|
| `staging/{upload_id}` | Unconfirmed uploads awaiting retry | Expire after 1 day | Single-write enforced; deleted on finalize or abort |
| `ephemeral/{artifact_id}` | Private repo input snapshots (`delete_after_job: true`) | Expire after 1 day | Deleted immediately when the job finishes |
| `cas/{sha256}` | Content-addressed build artifacts & Bazel CAS blobs | Expire after 30 days | Deduplicated globally across all nodes & containers |
| `ac/{sha256}` | Bazel Action Cache entries | Expire after 30 days | Shared across fleet |
| `logs/{job_id}.log` | Full stdout + stderr stream for completed jobs | Expire after 30 days | Live tail kept in JobRunner DO + KeystoneDB |

### Direct Presigned URLs vs. Streaming Worker Targets
- When R2 S3 credentials (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_BUCKET_NAME`) are configured, the Worker mints **AWS SigV4 presigned R2 URLs** (`credentials: "omit"`), streaming bytes directly between Client ↔ R2 with zero Worker memory/CPU usage and zero Cloudflare Access interference.
- When only the R2 Worker binding (`env.ARTIFACTS`) is configured, the Worker mints signed **`path: "/uploads/{upload_id}"`** and **`path: "/downloads/{token}"`** targets (`credentials: "include"` under `/mcp`), streaming `request.body` straight into/out of `env.ARTIFACTS` with full RFC 9110 `Range` (`206 Partial Content`) support.

## 4. Protocol Compliance: `io.modelcontextprotocol/files` + `io.modelcontextprotocol/tasks`

### 4.1 Capability Negotiation
`initialize` (and `server/discover`) advertises:
```json
{
  "capabilities": {
    "tools": {},
    "extensions": {
      "io.modelcontextprotocol/files": {
        "upload": {},
        "maxInlineBytes": 1048576
      },
      "io.modelcontextprotocol/tasks": {}
    }
  }
}
```

Per-request client capabilities are inspected from `params._meta["io.modelcontextprotocol/clientCapabilities"].extensions`.

### 4.2 File Uploads (`io.modelcontextprotocol/files`, SEP-3635)
- `cloudbuild_run` marks its optional `archive` parameter with `x-mcp-file` (`maxSize: 536870912`).
- **Inline (`size <= 1 MiB` with `data`)**: base64-decoded, verified for exact `size` and optional `sha-256` digest, and executed immediately.
- **Out-of-band (`size > 0` without `data`)**:
  1. If client did not declare `io.modelcontextprotocol/files.upload`, return JSON-RPC error `-32021` (`MissingRequiredClientCapability`).
  2. Validate metadata (`maxSize`, routing constraints) before moving any bytes.
  3. Issue `resultType: "upload_required"` **before** creating any task, with one `UploadTarget` per file and an HMAC-signed, single-use `requestState` bound to `(toolName, canonicalArgsHash, principal, stagedTargets, expiresAt)`.
  4. On retry with `requestState`, execute the normative 5-step sequence:
     1. Verify `requestState` signature, expiry, and unconsumed status (`-32602` on failure/replay).
     2. Verify canonical JSON Schema instance equality of tool name, arguments, and principal (`-32602` on mismatch).
     3. Confirm staged object exists in R2, verify exact byte `size` and optional `sha-256` digest (`isError: true` if unconfirmed).
     4. Atomically consume `requestState` in `JobRunner` DO SQLite (preventing duplicate execution on repeated retries).
     5. Finalize staged bytes into `ephemeral/{id}` or `cas/{sha256}`, then dispatch the job.
- **Downloads**: When a job produces artifacts and the client declared `io.modelcontextprotocol/files.download`, return `_meta["io.modelcontextprotocol/files"].downloads` with `name`, `mimeType`, `size`, `digest: { algorithm: "sha-256", value: "<base64url>" }`, target (`url` or `path`), `credentials`, and `expiresAt`.

### 4.3 Long-Running Tasks (`io.modelcontextprotocol/tasks`, SEP-2663)
- When `cloudbuild_run` is invoked by a client declaring `io.modelcontextprotocol/tasks`:
  - Durably create the job in `JobRunner` DO + KeystoneDB before replying.
  - If the job completes within `wait_ms` (optional short fast-path), return `resultType: "complete"` with `CallToolResult`.
  - Otherwise return `resultType: "task"` (`CreateTaskResult`: `{ taskId, status: "working", statusMessage, createdAt, lastUpdatedAt, ttlMs, pollIntervalMs }`).
- **`tasks/get({ taskId })`**: returns `GetTaskResult` (`resultType: "complete"`, `status: working | completed | failed | cancelled`, `statusMessage`, and `result: CallToolResult` when `completed` or `error` when `failed`). Non-zero command exit codes complete with `status: "completed"` and `result.isError = true` per spec.
- **`tasks/cancel({ taskId })`**: returns `{ resultType: "complete" }` immediately and cooperatively cancels the in-flight execution (`exec.cancel` over the active node session).

### 4.4 Plain-Tool Ergonomics (Works Today in `mcpfs` & Pi)
Clients that do not yet declare `files`/`tasks` use the exact same core engine via plain `tools/call`:
- `create_upload`: mints `{ artifact_id, upload_url, method, headers, expires_at }` (caller uploads with `curl -T` or `fetch`).
- `cloudbuild_run`: accepts `command`, routing constraints (`os`, `arch`, `gpu`, `require_tags`, `node`, `fallback`), inputs (`git`, inline `files`, `input_artifact_id`, or `x-mcp-file` `archive`), `artifact_dirs`, `delete_after_job`, and `wait_ms`.
- `get_job`, `get_job_logs` (paginated live `stdout`/`stderr`), `get_artifact`, `cancel_job`.

## 5. Formal Verification (`spec/jobs_and_uploads.spock`)

Modeled and proved in Spock:
- `no_double_execution`: a `requestState` can trigger at most one job dispatch, even under concurrent/repeated retries.
- `no_run_without_confirmed_bytes`: no job ever starts before staged bytes are confirmed and size/digest verified.
- `terminal_state_immutable`: once a task reaches `completed`, `failed`, or `cancelled`, it never transitions again.
- `ephemeral_cleaned_after_terminal`: every `delete_after_job` input blob is cleaned up once its job terminates (or expired by lifecycle TTL if abandoned).
- `no_upload_required_after_retry`: a retry carrying a `requestState` never receives a second `upload_required`.
