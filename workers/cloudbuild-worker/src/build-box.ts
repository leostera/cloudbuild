import { DurableObject } from "cloudflare:workers";

import type { AuthEnv } from "./auth.ts";
import type { CacheLedger } from "./cache-ledger.ts";
import type { JobHub } from "./job-hub.ts";
import type { MeshHub } from "./mesh-hub.ts";
import {
  recordBuildSession,
  recordWorkspaceSnapshot,
  type KeystoneServiceRpc,
} from "./metadata.ts";

export const CONTAINER_PORT = 8080;
export const INACTIVITY_TIMEOUT_MS = 5 * 60 * 1000;
export const SNAPSHOT_DELAY_MS = 30 * 1000;
export const DEFAULT_IMAGE_NAME = "rust-stable";
export const DEFAULT_INSTANCE_TYPE = "standard-4";

export type InstanceSize = "lite" | "standard-1" | "standard-2" | "standard-3" | "standard-4";

const ALLOWED_INSTANCES = new Set<string>([
  "lite",
  "standard-1",
  "standard-2",
  "standard-3",
  "standard-4",
]);

export function parseInstanceSize(raw: string | null): InstanceSize {
  if (raw && ALLOWED_INSTANCES.has(raw)) {
    return raw as InstanceSize;
  }
  return DEFAULT_INSTANCE_TYPE;
}

export interface StoredSnapshot {
  snapshot: unknown;
  imageName: string;
  imageRef?: string | undefined;
  savedAtMs: number;
}

/** Minimal typed surface for Cloudflare's `durable_object` Container API (`ctx.container`). */
export interface ContainerHandle {
  readonly running: boolean;
  readonly images?: Record<string, string>;
  start(options: {
    image?: string;
    containerSnapshot?: unknown;
    instance?: InstanceSize;
    enableInternet: boolean;
    env?: Record<string, string>;
  }): void;
  monitor?(): Promise<void>;
  inspect?(): Promise<{ image?: string; labels?: Record<string, string> } | null>;
  destroy?(): Promise<void>;
  signal?(signo: number): void;
  setInactivityTimeout(ms: number): Promise<void>;
  getTcpPort(port: number): {
    fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
  };
  snapshotContainer?(options: Record<string, never>): Promise<unknown>;
}

export interface WorkerEnv extends AuthEnv {
  ASSETS?: Fetcher;
  BUILD_BOX: DurableObjectNamespace<BuildBox>;
  MESH_HUB?: DurableObjectNamespace<MeshHub>;
  JOB_HUB?: DurableObjectNamespace<JobHub>;
  CACHE_LEDGER?: DurableObjectNamespace<CacheLedger>;
  ARTIFACTS?: R2Bucket;
  KEYSTONE?: KeystoneServiceRpc;
  DEFAULT_INSTANCE_TYPE?: string;
  R2_ACCOUNT_ID?: string;
  R2_ACCESS_KEY_ID?: string;
  R2_SECRET_ACCESS_KEY?: string;
  R2_BUCKET_NAME?: string;
}

const SNAPSHOT_KEY = "cloudbuild:snapshot";
const IMAGE_KEY = "cloudbuild:image";
const IMAGE_REF_KEY = "cloudbuild:image_ref";
const WORKSPACE_KEY = "cloudbuild:workspace";

/**
 * Per-workspace Durable Object managing a Cloudflare Container running `cargo-cloud serve`.
 *
 * Lifecycle:
 * - On first build, boots the requested named image (`ctx.container.images[imageName]`).
 * - On subsequent cold starts, restores the saved `ContainerSnapshot` so `target/` and
 *   `$CARGO_HOME` remain warm across container sleeps.
 * - Forwards `/ws` WebSocket upgrades directly into port 8080 inside the container.
 * - Uses a DO alarm to persist a fresh filesystem snapshot after builds settle.
 */
export class BuildBox extends DurableObject<WorkerEnv> {
  private starting: Promise<void> | undefined;

  constructor(ctx: DurableObjectState, env: WorkerEnv) {
    super(ctx, env);
    const container = this.container();
    if (container?.running) {
      void ctx.blockConcurrencyWhile(() => container.setInactivityTimeout(INACTIVITY_TIMEOUT_MS));
    }
  }

  private container(): ContainerHandle | undefined {
    return (this.ctx as unknown as { container?: ContainerHandle }).container;
  }

  async fetch(request: Request): Promise<Response> {
    const workspaceId = request.headers.get("X-Cloudbuild-Workspace") || "default";
    const imageName = request.headers.get("X-Cloudbuild-Image") || DEFAULT_IMAGE_NAME;
    const instance = parseInstanceSize(
      request.headers.get("X-Cloudbuild-Instance") ?? this.env.DEFAULT_INSTANCE_TYPE ?? null,
    );
    const wasRunning = Boolean(this.container()?.running);
    let restoredSnapshot = false;

    this.starting ??= this.startAndWaitForPort(imageName, instance, (restored) => {
      restoredSnapshot = restored;
    }).finally(() => {
      this.starting = undefined;
    });
    await this.starting;

    // Schedule a snapshot alarm so warm caches survive container sleep.
    await this.ctx.storage.put(IMAGE_KEY, imageName);
    await this.ctx.storage.put(WORKSPACE_KEY, workspaceId);
    await this.ctx.storage.setAlarm(Date.now() + SNAPSHOT_DELAY_MS);

    // Record minimal build session metadata in KeystoneDB (best-effort, non-blocking).
    if (new URL(request.url).pathname === "/ws" && this.env.KEYSTONE) {
      const sessionId = crypto.randomUUID();
      this.ctx.waitUntil(
        recordBuildSession(this.env.KEYSTONE, {
          sessionId,
          workspaceId,
          imageName,
          instance,
          startedAt: new Date().toISOString(),
          coldStart: !wasRunning,
          restoredSnapshot,
          routedTo: `container:${imageName}`,
        }).catch((err) => console.warn("keystone metadata write failed", err)),
      );
    }

    const url = new URL(request.url);
    url.protocol = "http:";
    url.host = "container";
    const forwarded = new Request(url, request);
    forwarded.headers.delete("host");

    const container = this.container();
    if (!container) {
      return new Response("container binding unavailable", { status: 500 });
    }
    return container.getTcpPort(CONTAINER_PORT).fetch(forwarded);
  }

  async alarm(): Promise<void> {
    const container = this.container();
    if (!container?.running || typeof container.snapshotContainer !== "function") {
      return;
    }
    const imageName = (await this.ctx.storage.get<string>(IMAGE_KEY)) ?? DEFAULT_IMAGE_NAME;
    const imageRef =
      (await this.ctx.storage.get<string>(IMAGE_REF_KEY)) ?? container.images?.[imageName];
    const workspaceId = (await this.ctx.storage.get<string>(WORKSPACE_KEY)) ?? "default";
    const snapshot = await container.snapshotContainer({});
    const savedAtMs = Date.now();
    const record: StoredSnapshot = {
      snapshot,
      imageName,
      imageRef,
      savedAtMs,
    };
    await this.ctx.storage.put(SNAPSHOT_KEY, record);
    if (this.env.MESH_HUB) {
      const hub = this.env.MESH_HUB.getByName("global");
      await hub
        .fetch("https://mesh-hub.internal/mesh/container-release", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ workspace_id: workspaceId }),
        })
        .catch(() => {});
    }
    if (this.env.KEYSTONE) {
      await recordWorkspaceSnapshot(
        this.env.KEYSTONE,
        workspaceId,
        imageName,
        new Date(savedAtMs).toISOString(),
      ).catch((err) => console.warn("keystone snapshot metadata write failed", err));
    }
  }

  private async startAndWaitForPort(
    imageName: string,
    instance: InstanceSize,
    onStartMode?: (restoredSnapshot: boolean) => void,
  ): Promise<void> {
    const container = this.container();
    if (!container) {
      throw new Error("container binding is not attached to BuildBox Durable Object");
    }

    const imageRef = container.images?.[imageName];
    if (!imageRef) {
      const available = Object.keys(container.images ?? {}).join(", ") || "none";
      throw new Error(`unknown container image "${imageName}" (available: ${available})`);
    }

    // If a new container image digest was deployed while an older container was still running,
    // stop the old container and wait for exit so builds pick up the updated toolchain / binary.
    if (container.running) {
      const info =
        typeof container.inspect === "function"
          ? await container.inspect().catch(() => null)
          : null;
      const runningRef = info?.image ?? (await this.ctx.storage.get<string>(IMAGE_REF_KEY));
      if (runningRef !== imageRef) {
        if (typeof container.destroy === "function") {
          await container.destroy().catch(() => {});
        } else if (typeof container.signal === "function") {
          container.signal(9);
        }
        if (typeof container.monitor === "function") {
          await Promise.race([
            container.monitor().catch(() => {}),
            new Promise((resolve) => setTimeout(resolve, 5000)),
          ]);
        }
      }
    }

    if (!container.running) {
      const saved = await this.ctx.storage.get<StoredSnapshot>(SNAPSHOT_KEY);
      if (saved && saved.imageName === imageName && saved.imageRef === imageRef) {
        onStartMode?.(true);
        container.start({
          containerSnapshot: saved.snapshot,
          instance,
          enableInternet: true,
        });
      } else {
        onStartMode?.(false);
        container.start({
          image: imageRef,
          instance,
          enableInternet: true,
        });
      }
      await this.ctx.storage.put(IMAGE_REF_KEY, imageRef);
    }

    await container.setInactivityTimeout(INACTIVITY_TIMEOUT_MS);

    const port = container.getTcpPort(CONTAINER_PORT);
    let lastError: unknown;
    for (let attempt = 0; attempt < 200; attempt++) {
      try {
        const res = await port.fetch("http://container/health", {
          signal: AbortSignal.timeout(1000),
        });
        await res.body?.cancel();
        if (res.ok) {
          return;
        }
        lastError = new Error(`health check returned HTTP ${res.status}`);
      } catch (err) {
        lastError = err;
      }
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
    console.error("container readiness failed", { imageName, instance, lastError: String(lastError) });
    throw new Error(`container did not become ready on port ${CONTAINER_PORT}: ${String(lastError)}`, {
      cause: lastError,
    });
  }
}
