// The usage ledger (RFD0003): one SQLite Durable Object per CloudCache instance that records
// roots (trees and Bazel action results), the blobs they reference, and when each was last used.
// It is the commit point for publishing, the source of truth for liveness, and runs collection.
//
// Invariants (specs/ledger-retention.spock):
// - A live root only references blobs that exist in R2.
// - A blob in state `live` exists in R2.
// Every state change is one synchronous SQL transaction; only R2 I/O interleaves with requests.

import { DurableObject } from "cloudflare:workers";
import { chunks, mapInBatches } from "./vfs-batches.ts";
import { type BlobRef, blobKey, rootKey, STAGING_PREFIX, stagingKey } from "./vfs-keys.ts";
import { manifestBlobRefs } from "./vfs-manifest.ts";
import type { BlobNamespace, CollectionRun, LedgerStats, Policy, RootKind } from "./vfs-stats.ts";
import { logError, logInfo, logWarn } from "./vfs-log.ts";

export { type BlobRef, blobKey, rootKey, STAGING_PREFIX, stagingKey };
export type PublishResult = { ok: true } | { ok: false; missing: string[]; rootLive?: boolean };

export interface LedgerEnv {
  ARTIFACTS: R2Bucket;
  RETENTION_DAYS?: string;
  MAX_STORAGE_GB?: string;
  /** Test-only: allows `advanceClock`. Never set by `cloudcache()`. */
  CLOUDCACHE_TEST_CLOCK?: string;
  /** Test-only: overrides the 24-hour grace window, in milliseconds. */
  CLOUDCACHE_TEST_GRACE_MS?: string;
}

const DAY_MS = 24 * 60 * 60 * 1000;
const HOUR_MS = 60 * 60 * 1000;
const DEFAULT_RETENTION_DAYS = 30;
/**
 * Roots used this recently are never expired, not even over budget: mounting daemons look their
 * trees up every 6 hours, so a mounted tree is always inside it (specs/mount-retention.spock).
 * Retention may not be shorter, for the same reason.
 */
export const PROTECTION_MS = DAY_MS;
const MIN_RETENTION_DAYS = PROTECTION_MS / DAY_MS;
/** R2's batch delete accepts at most 1,000 keys. */
const R2_DELETE_BATCH = 1000;
const SWEEP_BATCH = R2_DELETE_BATCH;
const BUDGET_EXPIRY_BATCH = 200;
const REINDEX_BLOB_PAGE = 1000;
const REINDEX_MANIFEST_PAGE = 50;
/** Manifests fetched at a time while indexing; each may be megabytes. */
const MANIFEST_FETCH_BATCH = 10;
/** R2 lookups at a time when adopting blobs during indexing. */
const HEAD_BATCH = 50;
const FALLBACK_HEAD_LIMIT = 200;

/** A root lookup: live with the etag its references are bound to (`null`: unbound), or a miss. */
export type RootLookup = Readonly<{ live: true; etag: string | null } | { live: false }>;

/** A `ns` column: only the ledger writes it, so anything else is a corrupt row. */
function blobNamespace(value: SqlStorageValue | undefined): BlobNamespace {
  if (value === "b" || value === "cas") return value;
  throw new Error(`ledger: unknown blob namespace ${JSON.stringify(value)}`);
}

/** A `kind` column: only the ledger writes it, so anything else is a corrupt row. */
function rootKind(value: SqlStorageValue | undefined): RootKind {
  if (value === "tree" || value === "action") return value;
  throw new Error(`ledger: unknown root kind ${JSON.stringify(value)}`);
}

export function parsePolicy(env: LedgerEnv): Policy {
  const days = env.RETENTION_DAYS === undefined || env.RETENTION_DAYS === "" ? DEFAULT_RETENTION_DAYS : Number(env.RETENTION_DAYS);
  if (!Number.isFinite(days) || days < MIN_RETENTION_DAYS) {
    throw new RangeError(`RETENTION_DAYS must be at least ${MIN_RETENTION_DAYS}, got ${JSON.stringify(env.RETENTION_DAYS)}`);
  }
  let maxStorageBytes: number | null = null;
  if (env.MAX_STORAGE_GB !== undefined && env.MAX_STORAGE_GB !== "") {
    const gb = Number(env.MAX_STORAGE_GB);
    if (!Number.isFinite(gb) || gb <= 0) {
      throw new RangeError(`MAX_STORAGE_GB must be a positive number, got ${JSON.stringify(env.MAX_STORAGE_GB)}`);
    }
    maxStorageBytes = Math.floor(gb * 1024 ** 3);
  }
  const graceMs = env.CLOUDCACHE_TEST_GRACE_MS === undefined ? DAY_MS : Number(env.CLOUDCACHE_TEST_GRACE_MS);
  if (!Number.isFinite(graceMs) || graceMs < 0) {
    throw new RangeError(`CLOUDCACHE_TEST_GRACE_MS must be a non-negative number`);
  }
  return { retentionMs: days * DAY_MS, maxStorageBytes, graceMs };
}

/** The tool a root belongs to: the tree-name prefix (`pnpm-macos-…` → `pnpm`), or `bazel`. */
export function toolOf(kind: RootKind, name: string): string {
  if (kind === "action") return "bazel";
  const prefix = name.split("-", 1)[0] ?? "";
  return /^[a-z0-9]{1,32}$/.test(prefix) ? prefix : "other";
}

function dayOf(ms: number): string {
  return new Date(ms).toISOString().slice(0, 10);
}

type Row = Record<string, SqlStorageValue>;

const SCHEMA = `
CREATE TABLE IF NOT EXISTS roots (
  kind TEXT NOT NULL, name TEXT NOT NULL, tool TEXT NOT NULL, bytes INTEGER NOT NULL,
  created_at INTEGER NOT NULL, last_used_at INTEGER NOT NULL, hits INTEGER NOT NULL DEFAULT 0,
  etag TEXT,
  PRIMARY KEY (kind, name)
);
CREATE INDEX IF NOT EXISTS roots_by_use ON roots (last_used_at);
CREATE TABLE IF NOT EXISTS refs (
  kind TEXT NOT NULL, name TEXT NOT NULL, ns TEXT NOT NULL, hash TEXT NOT NULL,
  PRIMARY KEY (kind, name, ns, hash)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS refs_by_blob ON refs (ns, hash);
CREATE TABLE IF NOT EXISTS blobs (
  ns TEXT NOT NULL, hash TEXT NOT NULL, bytes INTEGER NOT NULL, state TEXT NOT NULL,
  created_at INTEGER NOT NULL, seen_at INTEGER NOT NULL, upload_epoch INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (ns, hash)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS daily (
  day TEXT NOT NULL, tool TEXT NOT NULL, hits INTEGER NOT NULL DEFAULT 0, misses INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, tool)
);
CREATE TABLE IF NOT EXISTS gc_runs (
  started_at INTEGER PRIMARY KEY, finished_at INTEGER NOT NULL, roots_expired INTEGER NOT NULL,
  blobs_deleted INTEGER NOT NULL, bytes_freed INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
`;

export class CacheLedger extends DurableObject<LedgerEnv> {
  private readonly policy: Policy;
  /** In-flight R2 deletions by blob key; uploads of the same blob wait for these. */
  private readonly deletions = new Map<string, Promise<void>>();
  /** In-flight R2 deletions by root key; publishes of the same root wait for these. */
  private readonly rootDeletions = new Map<string, Promise<void>>();
  private collecting: Promise<CollectionRun | null> | null = null;

  constructor(ctx: ConstructorParameters<typeof DurableObject<LedgerEnv>>[0], env: LedgerEnv) {
    super(ctx, env);
    this.policy = parsePolicy(env);
    void ctx.blockConcurrencyWhile(async () => {
      this.ctx.storage.sql.exec(SCHEMA);
      const columns = this.ctx.storage.sql.exec<{ name: string }>("PRAGMA table_info(roots)").toArray();
      if (!columns.some((c) => c.name === "etag")) {
        // Ledgers from 0.3 and earlier: their roots stay unbound until republished.
        this.ctx.storage.sql.exec("ALTER TABLE roots ADD COLUMN etag TEXT");
      }
      const blobCols = this.ctx.storage.sql.exec<{ name: string }>("PRAGMA table_info(blobs)").toArray();
      if (!blobCols.some((c) => c.name === "upload_epoch")) {
        this.ctx.storage.sql.exec("ALTER TABLE blobs ADD COLUMN upload_epoch INTEGER NOT NULL DEFAULT 0");
      }
      if (this.meta("created_at") === null) {
        this.setMeta("created_at", String(Date.now()));
        // A new instance on an empty bucket has nothing to index.
        const [blobs, trees] = await Promise.all([
          this.env.ARTIFACTS.list({ prefix: "b/", limit: 1 }),
          this.env.ARTIFACTS.list({ prefix: "m/", limit: 1 }),
        ]);
        if (blobs.objects.length === 0 && trees.objects.length === 0) this.setMeta("complete", "1");
      }
      if ((await this.ctx.storage.getAlarm()) === null) {
        await this.ctx.storage.setAlarm(Date.now() + 1000);
      }
    });
  }


  private now(): number {
    return Date.now() + Number(this.meta("clock_offset_ms") ?? "0");
  }

  /** Test-only: moves the ledger's clock forward. */
  advanceClock(ms: number): number {
    if (this.env.CLOUDCACHE_TEST_CLOCK !== "1") {
      throw new Error("advanceClock is only available with CLOUDCACHE_TEST_CLOCK=1");
    }
    const offset = Number(this.meta("clock_offset_ms") ?? "0") + ms;
    this.setMeta("clock_offset_ms", String(offset));
    return this.now();
  }

  private meta(key: string): string | null {
    const rows = this.ctx.storage.sql.exec<{ value: string }>("SELECT value FROM meta WHERE key = ?", key).toArray();
    return rows[0]?.value ?? null;
  }

  private setMeta(key: string, value: string): void {
    this.ctx.storage.sql.exec(
      "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
      key,
      value,
    );
  }

  /** Whether the ledger has indexed every pre-existing object in the bucket. */
  private isComplete(): boolean {
    return this.meta("complete") === "1";
  }


  /** `/has`: returns the hashes that are missing. Live blobs are refreshed. */
  async has(ns: BlobNamespace, hashes: string[]): Promise<string[]> {
    const now = this.now();
    const unknown: string[] = [];
    const missing: string[] = [];
    const complete = this.isComplete();
    this.ctx.storage.transactionSync(() => {
      for (const hash of hashes) {
        const row = this.blobRow(ns, hash);
        if (row?.state === "live") {
          this.ctx.storage.sql.exec("UPDATE blobs SET seen_at = ? WHERE ns = ? AND hash = ?", now, ns, hash);
        } else if (row === undefined && !complete) {
          unknown.push(hash);
        } else {
          missing.push(hash);
        }
      }
    });
    missing.push(...(await this.adoptFromR2(ns, unknown)));
    return missing;
  }

  private nextUploadEpoch(): number {
    const next = Number(this.meta("upload_epoch_seq") ?? "0") + 1;
    this.setMeta("upload_epoch_seq", String(next));
    return next;
  }

  /**
   * Before an upload's R2 put: waits for any in-flight or leftover deletion of the blob so the put
   * lands strictly after it, then marks the blob `uploading` (or refreshes it when already live)
   * and returns the upload epoch that `finishUpload` must present to commit.
   */
  async beginUpload(ns: BlobNamespace, hash: string): Promise<number> {
    const key = blobKey({ ns, hash });
    for (;;) {
      const inFlight = this.deletions.get(key);
      if (inFlight) {
        await inFlight;
        continue;
      }
      if (this.blobRow(ns, hash)?.state === "deleting") {
        // A deletion left by a previous incarnation or transient R2 error: finish it before the
        // put, and register it so a concurrent sweep does not issue another delete that lands later.
        let finish!: () => void;
        const done = new Promise<void>((resolve) => {
          finish = resolve;
        });
        this.deletions.set(key, done);
        try {
          await this.env.ARTIFACTS.delete(key);
          this.ctx.storage.sql.exec("DELETE FROM blobs WHERE ns = ? AND hash = ? AND state = 'deleting'", ns, hash);
        } finally {
          this.deletions.delete(key);
          finish();
        }
        continue;
      }
      break;
    }
    const now = this.now();
    return this.ctx.storage.transactionSync(() => {
      const existing = this.blobRow(ns, hash);
      if (existing && (existing.state === "uploading" || existing.state === "live")) {
        this.ctx.storage.sql.exec("UPDATE blobs SET seen_at = ? WHERE ns = ? AND hash = ?", now, ns, hash);
        return existing.upload_epoch;
      }
      const epoch = this.nextUploadEpoch();
      this.ctx.storage.sql.exec(
        "INSERT INTO blobs (ns, hash, bytes, state, created_at, seen_at, upload_epoch) VALUES (?, ?, 0, 'uploading', ?, ?, ?)",
        ns,
        hash,
        now,
        now,
        epoch,
      );
      return epoch;
    });
  }

  /**
   * After an upload's R2 put succeeded: marks the blob `live` iff no GC deletion invalidated the
   * upload epoch issued by `beginUpload`. Returns `false` if the upload was invalidated by GC.
   */
  finishUpload(ns: BlobNamespace, hash: string, bytes: number, uploadEpoch?: number): boolean {
    const key = blobKey({ ns, hash });
    if (this.deletions.has(key)) {
      return false;
    }
    const now = this.now();
    return this.ctx.storage.transactionSync(() => {
      const row = this.blobRow(ns, hash);
      if (uploadEpoch !== undefined) {
        if (!row || (row.state !== "uploading" && row.state !== "live") || row.upload_epoch !== uploadEpoch) {
          return false;
        }
        this.ctx.storage.sql.exec(
          "UPDATE blobs SET bytes = ?, state = 'live', seen_at = ? WHERE ns = ? AND hash = ? AND state IN ('uploading', 'live') AND upload_epoch = ?",
          bytes,
          now,
          ns,
          hash,
          uploadEpoch,
        );
        return true;
      }
      if (row?.state === "deleting") {
        return false;
      }
      if (row) {
        this.ctx.storage.sql.exec(
          "UPDATE blobs SET bytes = ?, state = 'live', seen_at = ? WHERE ns = ? AND hash = ?",
          bytes,
          now,
          ns,
          hash,
        );
        return true;
      }
      const epoch = this.nextUploadEpoch();
      this.ctx.storage.sql.exec(
        "INSERT INTO blobs (ns, hash, bytes, state, created_at, seen_at, upload_epoch) VALUES (?, ?, ?, 'live', ?, ?, ?)",
        ns,
        hash,
        bytes,
        now,
        now,
        epoch,
      );
      return true;
    });
  }

  private blobRow(ns: BlobNamespace, hash: string): { state: string; upload_epoch: number } | undefined {
    return this.ctx.storage.sql
      .exec<{ state: string; upload_epoch: number }>("SELECT state, upload_epoch FROM blobs WHERE ns = ? AND hash = ?", ns, hash)
      .toArray()[0];
  }

  /** While indexing: records blobs that exist in R2 but not yet in the ledger; returns the rest. */
  private async adoptFromR2(ns: BlobNamespace, hashes: string[]): Promise<string[]> {
    if (hashes.length > FALLBACK_HEAD_LIMIT) {
      throw new Error(`ledger is still indexing the bucket; retry with at most ${FALLBACK_HEAD_LIMIT} unknown blobs`);
    }
    const heads = await mapInBatches(hashes, HEAD_BATCH, (hash) => this.env.ARTIFACTS.head(blobKey({ ns, hash })));
    const now = this.now();
    const missing: string[] = [];
    this.ctx.storage.transactionSync(() => {
      hashes.forEach((hash, i) => {
        const head = heads[i];
        if (head) {
          this.ctx.storage.sql.exec(
            `INSERT INTO blobs (ns, hash, bytes, state, created_at, seen_at) VALUES (?, ?, ?, 'live', ?, ?)
             ON CONFLICT (ns, hash) DO NOTHING`,
            ns,
            hash,
            head.size,
            now,
            now,
          );
        } else {
          missing.push(hash);
        }
      });
    });
    return missing;
  }


  /**
   * The commit point of a publish: atomically checks every reference is live, refreshes them, and
   * records the root with exactly these references, bound to the R2 etag of the object they were
   * parsed from. Two publishes of one name can interleave their puts and commits, so the object in
   * R2 may be another client's; lookups serve it only if its etag is this one
   * (specs/root-publish-race.spock). `null` leaves the root unbound (indexing without an etag).
   */
  /**
   * Before writing a root object to R2: waits for any in-flight expiry deletion of that root key
   * so the new R2 put lands strictly after it, and pre-validates that all referenced blobs are
   * live (refreshing their `seen_at`) so a 409 publish never overwrites an existing live root.
   */
  async beginPublishRoot(kind: RootKind, name: string, refs: BlobRef[]): Promise<PublishResult> {
    const key = rootKey(kind, name);
    while (this.rootDeletions.has(key)) {
      await this.rootDeletions.get(key);
    }
    if (!this.isComplete()) {
      const unknownIn = (ns: BlobNamespace) =>
        refs.filter((r) => r.ns === ns && this.blobRow(ns, r.hash) === undefined).map((r) => r.hash);
      await Promise.all([this.adoptFromR2("b", unknownIn("b")), this.adoptFromR2("cas", unknownIn("cas"))]);
    }
    const now = this.now();
    return this.ctx.storage.transactionSync((): PublishResult => {
      const missing = refs.filter((r) => this.blobRow(r.ns, r.hash)?.state !== "live").map((r) => r.hash);
      if (missing.length > 0) {
        return { ok: false, missing, rootLive: this.rootExists(kind, name) };
      }
      for (const ns of ["b", "cas"] as const) {
        const hashes = JSON.stringify(refs.filter((r) => r.ns === ns).map((r) => r.hash));
        this.ctx.storage.sql.exec(
          "UPDATE blobs SET seen_at = ? WHERE ns = ? AND hash IN (SELECT value FROM json_each(?))",
          now,
          ns,
          hashes,
        );
      }
      return { ok: true };
    });
  }

  async publish(kind: RootKind, name: string, bytes: number, refs: BlobRef[], etag: string | null): Promise<PublishResult> {
    if (!this.isComplete()) {
      const unknownIn = (ns: BlobNamespace) =>
        refs.filter((r) => r.ns === ns && this.blobRow(ns, r.hash) === undefined).map((r) => r.hash);
      await Promise.all([this.adoptFromR2("b", unknownIn("b")), this.adoptFromR2("cas", unknownIn("cas"))]);
    }
    const now = this.now();
    return this.ctx.storage.transactionSync((): PublishResult => {
      const missing = refs.filter((r) => this.blobRow(r.ns, r.hash)?.state !== "live").map((r) => r.hash);
      if (missing.length > 0) return { ok: false, missing, rootLive: this.rootExists(kind, name) };
      this.ctx.storage.sql.exec(
        `INSERT INTO roots (kind, name, tool, bytes, created_at, last_used_at, hits, etag) VALUES (?, ?, ?, ?, ?, ?, 0, ?)
         ON CONFLICT (kind, name) DO UPDATE SET bytes = excluded.bytes, last_used_at = excluded.last_used_at, etag = excluded.etag`,
        kind,
        name,
        toolOf(kind, name),
        bytes,
        now,
        now,
        etag,
      );
      this.ctx.storage.sql.exec("DELETE FROM refs WHERE kind = ? AND name = ?", kind, name);
      for (const ns of ["b", "cas"] as const) {
        const hashes = JSON.stringify(refs.filter((r) => r.ns === ns).map((r) => r.hash));
        this.ctx.storage.sql.exec(
          "INSERT OR IGNORE INTO refs (kind, name, ns, hash) SELECT ?, ?, ?, value FROM json_each(?)",
          kind,
          name,
          ns,
          hashes,
        );
        this.ctx.storage.sql.exec(
          "UPDATE blobs SET seen_at = ? WHERE ns = ? AND hash IN (SELECT value FROM json_each(?))",
          now,
          ns,
          hashes,
        );
      }
      return { ok: true };
    });
  }

  /**
   * A lookup of a root: refreshes and counts a hit when live, counts a miss otherwise. A live root
   * comes with the etag of the object its references belong to, or `null` when unbound.
   */
  async use(kind: RootKind, name: string): Promise<RootLookup> {
    const row = this.ctx.storage.sql
      .exec<{ etag: string | null }>("SELECT etag FROM roots WHERE kind = ? AND name = ?", kind, name)
      .toArray()[0];
    let live = row !== undefined;
    if (!live && kind === "tree" && !this.isComplete()) {
      // While indexing, a manifest uploaded before the ledger existed is live if it is in R2;
      // indexing records its refs. Anything newer went through `publish`.
      const head = await this.env.ARTIFACTS.head(rootKey(kind, name));
      live = head !== null && (head.uploaded?.getTime() ?? 0) < Number(this.meta("created_at") ?? "0");
    }
    const now = this.now();
    const tool = toolOf(kind, name);
    this.ctx.storage.transactionSync(() => {
      if (live) {
        this.ctx.storage.sql.exec(
          "UPDATE roots SET last_used_at = ?, hits = hits + 1 WHERE kind = ? AND name = ?",
          now,
          kind,
          name,
        );
      }
      this.ctx.storage.sql.exec(
        `INSERT INTO daily (day, tool, hits, misses) VALUES (?, ?, ?, ?)
         ON CONFLICT (day, tool) DO UPDATE SET hits = hits + excluded.hits, misses = misses + excluded.misses`,
        dayOf(now),
        tool,
        live ? 1 : 0,
        live ? 0 : 1,
      );
    });
    return live ? { live: true, etag: row?.etag ?? null } : { live: false };
  }

  private rootExists(kind: RootKind, name: string): boolean {
    return (
      this.ctx.storage.sql.exec("SELECT 1 AS x FROM roots WHERE kind = ? AND name = ?", kind, name).toArray()
        .length > 0
    );
  }

  /** Records a pre-existing manifest found while indexing, with its references. */
  private async indexManifest(name: string, body: Uint8Array, etag: string | null): Promise<void> {
    let hashes: string[];
    try {
      hashes = manifestBlobRefs(body);
    } catch (error) {
      logWarn({ message: "skipping undecodable manifest while indexing", name, error: String(error) });
      return;
    }
    // Blobs were indexed first, so unknown refs are blobs missing from R2: such a tree was
    // already broken, and is left out of the ledger (a lookup becomes a miss and it is rebuilt).
    const refs = hashes.map((hash) => ({ ns: "b" as const, hash }));
    const unknown = refs.filter((r) => this.blobRow(r.ns, r.hash) === undefined);
    if (unknown.length > 0) {
      logWarn({ message: "pre-existing manifest references missing blobs", name, missing: unknown.length });
      return;
    }
    await this.publish("tree", name, body.byteLength, refs, etag);
  }


  async alarm(): Promise<void> {
    let next = this.now() + HOUR_MS;
    try {
      if (!this.isComplete()) {
        const done = await this.reindexStep();
        next = this.now() + (done ? 1000 : 200);
      } else {
        const run = await this.collect();
        if (run && run.blobsDeleted >= SWEEP_BATCH) next = this.now() + 60_000;
      }
    } catch (error) {
      logError({ message: "ledger alarm failed", error: String(error) });
      next = this.now() + 60_000;
    }
    await this.ctx.storage.setAlarm(Date.now() + (next - this.now()));
  }

  /** Indexes one page of pre-existing objects. Returns true when the ledger became complete. */
  private async reindexStep(): Promise<boolean> {
    const phase = this.meta("reindex_phase") ?? "b";
    const cursor = this.meta("reindex_cursor") ?? undefined;
    if (phase === "b") {
      const page = await this.env.ARTIFACTS.list({ prefix: "b/", limit: REINDEX_BLOB_PAGE, ...(cursor ? { cursor } : {}) });
      const now = this.now();
      this.ctx.storage.transactionSync(() => {
        for (const object of page.objects) {
          this.ctx.storage.sql.exec(
            `INSERT INTO blobs (ns, hash, bytes, state, created_at, seen_at) VALUES ('b', ?, ?, 'live', ?, ?)
             ON CONFLICT (ns, hash) DO NOTHING`,
            object.key.slice(2),
            object.size,
            object.uploaded.getTime(),
            now,
          );
        }
        this.advanceReindex(page.truncated ? "b" : "m", page.truncated ? page.cursor : undefined);
      });
      return false;
    }
    const page = await this.env.ARTIFACTS.list({ prefix: "m/", limit: REINDEX_MANIFEST_PAGE, ...(cursor ? { cursor } : {}) });
    const unindexed = page.objects.filter((object) => !this.rootExists("tree", object.key.slice(2)));
    await mapInBatches(unindexed, MANIFEST_FETCH_BATCH, async (object) => {
      const body = await this.env.ARTIFACTS.get(object.key);
      if (body) await this.indexManifest(object.key.slice(2), new Uint8Array(await body.arrayBuffer()), body.etag ?? null);
    });
    if (page.truncated) {
      this.advanceReindex("m", page.cursor);
      return false;
    }
    this.setMeta("complete", "1");
    logInfo({ message: "ledger indexing complete" });
    return true;
  }

  private advanceReindex(phase: string, cursor: string | undefined): void {
    this.setMeta("reindex_phase", phase);
    if (cursor) this.setMeta("reindex_cursor", cursor);
    else this.ctx.storage.sql.exec("DELETE FROM meta WHERE key = 'reindex_cursor'");
  }

  /** Finishes indexing now instead of waiting for alarms (operators and tests). */
  async ensureIndexed(): Promise<void> {
    for (let step = 0; step < 10_000 && !this.isComplete(); step++) {
      // semguard: -typescript/no-await-in-loop -- each step continues from the cursor the last one saved.
      await this.reindexStep();
    }
  }

  /** Runs one collection: expire roots by retention and budget, then sweep unreferenced blobs. */
  async collect(): Promise<CollectionRun | null> {
    if (!this.isComplete()) return null;
    this.collecting ??= this.runCollection().finally(() => {
      this.collecting = null;
    });
    return this.collecting;
  }

  private async runCollection(): Promise<CollectionRun> {
    const startedAt = this.now();
    const expired = this.expireRoots(startedAt);
    // Root objects are deleted after their ledger rows: a lookup in between is already a miss.
    // Register in-flight root deletions so a concurrent publish of the same name waits for the
    // delete to land before putting its new root object.
    const expiredKeys = expired.map((r) => rootKey(r.kind, r.name));
    if (expiredKeys.length > 0) {
      let finishRoots!: () => void;
      const doneRoots = new Promise<void>((resolve) => {
        finishRoots = resolve;
      });
      for (const key of expiredKeys) this.rootDeletions.set(key, doneRoots);
      try {
        await mapInBatches(chunks(expiredKeys, R2_DELETE_BATCH), 4, (keys) => this.env.ARTIFACTS.delete(keys));
      } finally {
        for (const key of expiredKeys) this.rootDeletions.delete(key);
        finishRoots();
      }
    }
    const freedByRoots = expired.reduce((sum, r) => sum + r.bytes, 0);
    const swept = await this.sweepBlobs(startedAt);
    await this.sweepStaging(startedAt);
    const run: CollectionRun = {
      startedAt,
      finishedAt: this.now(),
      rootsExpired: expired.length,
      blobsDeleted: swept.count,
      bytesFreed: freedByRoots + swept.bytes,
    };
    this.ctx.storage.sql.exec(
      `INSERT OR REPLACE INTO gc_runs (started_at, finished_at, roots_expired, blobs_deleted, bytes_freed)
       VALUES (?, ?, ?, ?, ?)`,
      run.startedAt,
      run.finishedAt,
      run.rootsExpired,
      run.blobsDeleted,
      run.bytesFreed,
    );
    this.ctx.storage.sql.exec("DELETE FROM gc_runs WHERE started_at < ?", startedAt - 30 * DAY_MS);
    this.ctx.storage.sql.exec("DELETE FROM daily WHERE day < ?", dayOf(startedAt - 90 * DAY_MS));
    logInfo({ message: "collection finished", ...run });
    return run;
  }

  /** Synchronously removes expired roots and their refs; returns what was removed. */
  private expireRoots(now: number): { kind: RootKind; name: string; bytes: number }[] {
    return this.ctx.storage.transactionSync(() => {
      const removed: { kind: RootKind; name: string; bytes: number }[] = [];
      const remove = (kind: RootKind, name: string, bytes: number): void => {
        this.ctx.storage.sql.exec("DELETE FROM refs WHERE kind = ? AND name = ?", kind, name);
        this.ctx.storage.sql.exec("DELETE FROM roots WHERE kind = ? AND name = ?", kind, name);
        removed.push({ kind, name, bytes });
      };
      const stale = this.ctx.storage.sql
        .exec<{ kind: RootKind; name: string; bytes: number }>(
          "SELECT kind, name, bytes FROM roots WHERE last_used_at < ?",
          now - this.policy.retentionMs,
        )
        .toArray();
      for (const r of stale) remove(r.kind, r.name, r.bytes);

      if (this.policy.maxStorageBytes !== null) {
        let total = this.referencedBytes();
        const lru = this.ctx.storage.sql
          .exec<{ kind: RootKind; name: string; bytes: number }>(
            "SELECT kind, name, bytes FROM roots WHERE last_used_at < ? ORDER BY last_used_at ASC LIMIT ?",
            now - PROTECTION_MS,
            BUDGET_EXPIRY_BATCH,
          )
          .toArray();
        for (const r of lru) {
          if (total <= this.policy.maxStorageBytes) break;
          total -= this.exclusiveBytes(r.kind, r.name) + r.bytes;
          remove(r.kind, r.name, r.bytes);
        }
      }
      return removed;
    });
  }

  /** Bytes held by live roots: their objects plus every distinct blob they reference. */
  private referencedBytes(): number {
    const row = this.ctx.storage.sql
      .exec<{ blobs: number; roots: number }>(
        `SELECT
           (SELECT COALESCE(SUM(b.bytes), 0) FROM blobs b WHERE EXISTS
              (SELECT 1 FROM refs f WHERE f.ns = b.ns AND f.hash = b.hash)) AS blobs,
           (SELECT COALESCE(SUM(bytes), 0) FROM roots) AS roots`,
      )
      .one();
    return Number(row.blobs) + Number(row.roots);
  }

  /** Bytes of blobs referenced only by this root: what expiring it frees. */
  private exclusiveBytes(kind: RootKind, name: string): number {
    const row = this.ctx.storage.sql
      .exec<{ bytes: number }>(
        `SELECT COALESCE(SUM(b.bytes), 0) AS bytes FROM refs f
         JOIN blobs b ON b.ns = f.ns AND b.hash = f.hash
         WHERE f.kind = ? AND f.name = ? AND NOT EXISTS (
           SELECT 1 FROM refs g WHERE g.ns = f.ns AND g.hash = f.hash AND NOT (g.kind = f.kind AND g.name = f.name))`,
        kind,
        name,
      )
      .one();
    return Number(row.bytes);
  }

  /** Deletes staged uploads a crashed request left behind, once they are older than the grace window. */
  private async sweepStaging(now: number): Promise<void> {
    let cursor: string | undefined;
    do {
      // semguard: -typescript/no-await-in-loop -- listing pages follows the cursor the last page returned.
      const page = await this.env.ARTIFACTS.list({ prefix: STAGING_PREFIX, limit: R2_DELETE_BATCH, ...(cursor ? { cursor } : {}) });
      const stale = page.objects.filter((o) => o.uploaded.getTime() < now - this.policy.graceMs).map((o) => o.key);
      // semguard: -typescript/no-await-in-loop -- one page's deletes before the next page is listed.
      if (stale.length > 0) await this.env.ARTIFACTS.delete(stale);
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
  }

  /**
   * Deletes up to one batch of blobs that no root references and that are not fresh. Each blob is
   * marked `deleting` synchronously first, so `/has` reports it missing and re-uploads wait.
   */
  private async sweepBlobs(now: number): Promise<{ count: number; bytes: number }> {
    const doomed = this.ctx.storage.transactionSync(() => {
      const rows = this.ctx.storage.sql
        .exec<{ ns: BlobNamespace; hash: string; bytes: number }>(
          `SELECT ns, hash, bytes FROM blobs b
           WHERE (b.state = 'deleting' OR b.seen_at < ?)
             AND NOT EXISTS (SELECT 1 FROM refs f WHERE f.ns = b.ns AND f.hash = b.hash)
           LIMIT ?`,
          now - this.policy.graceMs,
          SWEEP_BATCH,
        )
        .toArray()
        .filter((r) => !this.deletions.has(blobKey(r)));
      for (const r of rows) {
        this.ctx.storage.sql.exec("UPDATE blobs SET state = 'deleting' WHERE ns = ? AND hash = ?", r.ns, r.hash);
      }
      return rows;
    });
    if (doomed.length === 0) return { count: 0, bytes: 0 };

    let finish!: () => void;
    const done = new Promise<void>((resolve) => {
      finish = resolve;
    });
    for (const r of doomed) this.deletions.set(blobKey(r), done);
    try {
      await this.env.ARTIFACTS.delete(doomed.map(blobKey));
      this.ctx.storage.transactionSync(() => {
        for (const r of doomed) {
          this.ctx.storage.sql.exec("DELETE FROM blobs WHERE ns = ? AND hash = ? AND state = 'deleting'", r.ns, r.hash);
        }
      });
    } finally {
      for (const r of doomed) this.deletions.delete(blobKey(r));
      finish();
    }
    return { count: doomed.length, bytes: doomed.reduce((sum, r) => sum + Number(r.bytes), 0) };
  }


  async stats(): Promise<LedgerStats> {
    const now = this.now();
    const sql = this.ctx.storage.sql;
    const num = (v: SqlStorageValue | undefined): number => Number(v ?? 0);
    const since = dayOf(now - 6 * DAY_MS);

    const blobs = sql
      .exec<Row>("SELECT ns, COUNT(*) AS count, COALESCE(SUM(bytes), 0) AS bytes FROM blobs WHERE state = 'live' GROUP BY ns")
      .toArray()
      .map((r) => ({ ns: blobNamespace(r["ns"]), count: num(r["count"]), bytes: num(r["bytes"]) }));
    const unreferencedRow = sql
      .exec<Row>(
        `SELECT COUNT(*) AS count, COALESCE(SUM(bytes), 0) AS bytes FROM blobs b
         WHERE NOT EXISTS (SELECT 1 FROM refs f WHERE f.ns = b.ns AND f.hash = b.hash)`,
      )
      .one();
    const roots = sql
      .exec<Row>(
        "SELECT kind, COUNT(*) AS count, COALESCE(SUM(bytes), 0) AS bytes, COALESCE(SUM(hits), 0) AS hits FROM roots GROUP BY kind",
      )
      .toArray()
      .map((r) => ({ kind: rootKind(r["kind"]), count: num(r["count"]), bytes: num(r["bytes"]), hits: num(r["hits"]) }));

    const toolBytes = new Map(
      sql
        .exec<Row>(
          `SELECT tool, COALESCE(SUM(bytes), 0) AS bytes FROM (
             SELECT DISTINCT ro.tool AS tool, b.ns, b.hash, b.bytes AS bytes FROM roots ro
             JOIN refs f ON f.kind = ro.kind AND f.name = ro.name
             JOIN blobs b ON b.ns = f.ns AND b.hash = f.hash)
           GROUP BY tool`,
        )
        .toArray()
        .map((r) => [String(r["tool"]), num(r["bytes"])]),
    );
    const toolUse = new Map(
      sql
        .exec<Row>("SELECT tool, SUM(hits) AS hits, SUM(misses) AS misses FROM daily WHERE day >= ? GROUP BY tool", since)
        .toArray()
        .map((r) => [String(r["tool"]), { hits: num(r["hits"]), misses: num(r["misses"]) }]),
    );
    const toolRoots = sql
      .exec<Row>(
        "SELECT tool, COUNT(*) AS roots, COALESCE(SUM(bytes), 0) AS bytes, MAX(last_used_at) AS last FROM roots GROUP BY tool",
      )
      .toArray();
    const toolNames = new Set<string>([...toolRoots.map((r) => String(r["tool"])), ...toolUse.keys()]);
    const tools = [...toolNames].sort((a, b) => a.localeCompare(b)).map((tool) => {
      const r = toolRoots.find((x) => String(x["tool"]) === tool);
      return {
        tool,
        roots: num(r?.["roots"]),
        bytes: num(r?.["bytes"]) + (toolBytes.get(tool) ?? 0),
        hits7d: toolUse.get(tool)?.hits ?? 0,
        misses7d: toolUse.get(tool)?.misses ?? 0,
        lastUsedAt: r?.["last"] == null ? null : num(r["last"]),
      };
    });

    const trees = sql
      .exec<Row>(
        `WITH rc AS (SELECT hash, COUNT(*) AS n FROM refs WHERE ns = 'b' GROUP BY hash)
         SELECT ro.name, ro.tool, ro.bytes AS manifest_bytes, ro.hits, ro.created_at, ro.last_used_at,
                COUNT(f.hash) AS blobs,
                COALESCE(SUM(b.bytes), 0) AS bytes,
                COALESCE(SUM(CASE WHEN rc.n = 1 THEN b.bytes ELSE 0 END), 0) AS exclusive_bytes
         FROM roots ro
         LEFT JOIN refs f ON f.kind = ro.kind AND f.name = ro.name
         LEFT JOIN blobs b ON b.ns = f.ns AND b.hash = f.hash
         LEFT JOIN rc ON rc.hash = f.hash
         WHERE ro.kind = 'tree'
         GROUP BY ro.name
         ORDER BY ro.last_used_at DESC
         LIMIT 200`,
      )
      .toArray()
      .map((r) => ({
        name: String(r["name"]),
        tool: String(r["tool"]),
        manifestBytes: num(r["manifest_bytes"]),
        bytes: num(r["bytes"]),
        exclusiveBytes: num(r["exclusive_bytes"]),
        blobs: num(r["blobs"]),
        hits: num(r["hits"]),
        createdAt: num(r["created_at"]),
        lastUsedAt: num(r["last_used_at"]),
        expiresAt: num(r["last_used_at"]) + this.policy.retentionMs,
      }));

    const runs = sql
      .exec<Row>("SELECT * FROM gc_runs ORDER BY started_at DESC LIMIT 10")
      .toArray()
      .map((r) => ({
        startedAt: num(r["started_at"]),
        finishedAt: num(r["finished_at"]),
        rootsExpired: num(r["roots_expired"]),
        blobsDeleted: num(r["blobs_deleted"]),
        bytesFreed: num(r["bytes_freed"]),
      }));

    const alarm = await this.ctx.storage.getAlarm();
    return {
      now,
      complete: this.isComplete(),
      policy: this.policy,
      nextCollectionAt: alarm === null ? null : alarm + (now - Date.now()),
      blobs,
      unreferenced: { count: num(unreferencedRow["count"]), bytes: num(unreferencedRow["bytes"]) },
      roots,
      tools,
      trees,
      runs,
    };
  }
}
