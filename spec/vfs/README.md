# CloudCache specs

Executable [spock](https://spock.leostera.dev) specifications of CloudCache's shared CAS,
lazy-hydration mount, bounded local LRU eviction, copy-on-write worktree isolation, and
content-integrity protocols. Each file pairs a `fixed` model with bug models
(`expect = invariant(...)`) proving every check catches regressions.

```sh
spock test specs --no-cache
sh specs/prove.sh                 # Z3 unbounded inductive proofs
SPOCK_SOLVER=cvc5 sh specs/prove.sh
```

| Spec | What it proves |
| --- | --- |
| [`publish-before-manifest.spock`](publish-before-manifest.spock) | Referential integrity of prefilled/shared R2 trees (`manifest_blobs_exist_in_r2`), zero-blob instant mount, strict lazy hydration (`unused_packs_never_fetched`), no missing-blob `EIO` (`no_missing_blob_read`), and read completion liveness. Bug models: `publishes_manifest_before_blobs`, `eager_mount_fetches_unused`. |
| [`lru-eviction-safety.spock`](lru-eviction-safety.spock) | Bounded local SSD cache with active-read pinning (`active_reads_present_locally`), R2 durability before eviction (`evicted_always_recoverable`), and space reclamation liveness (`cache_reclaims_to_cap`). Bug models: `evicts_in_flight_pack`, `evicts_unpushed_blob`. |
| [`copy-on-write-isolation.spock`](copy-on-write-isolation.spock) | Worktree isolation over a shared local pack cache (`shared_pack_immutable`, `worktree_isolation`) and read-your-own-writes across shared-pack LRU evictions (`read_your_own_writes`). Bug model: `mutates_shared_blob_in_place`. |
| [`content-integrity.spock`](content-integrity.spock) | Shared team Worker anti-poisoning (`r2_never_holds_corrupt_blob`) and client-side BLAKE3 verification on `GET` (`local_cache_never_admits_corrupt_blob`). Bug models: `worker_skips_put_verification`, `client_skips_get_verification`. |
| [`api-auth.spock`](api-auth.spock) | Fail-closed public `/api/*` deployment (`r2_requires_configured_auth`) and Bearer token enforcement (`no_unauthorized_r2_access`). Bug models: `fails_open_when_unconfigured`, `skips_bearer_check`. |
| [`mount-retention.spock`](mount-retention.spock) | Long-lived mounts against retention and the storage budget (RFD0003): a mounted tree never loses a blob it has not read (`mounted_reads_never_miss`). Bug models: `budget_expires_mounted_tree`, `retention_below_heartbeat`. |
| [`root-publish-race.spock`](root-publish-race.spock) | Concurrent publishes of one root name with different contents (RFD0003): what a lookup serves only references blobs in R2 (`served_root_is_complete`), because the ledger binds references to the object's etag. Bug model: `refs_unbound_to_object`. |
| [`ledger-retention.spock`](ledger-retention.spock) | Collection under concurrent pushes (RFD0003): a live root only references blobs in R2 (`live_roots_reference_existing_blobs`) and a blob the ledger calls live exists (`ledger_live_implies_r2`). Bug models: `upload_skips_deletion_wait`, `publish_trusts_client`. |
