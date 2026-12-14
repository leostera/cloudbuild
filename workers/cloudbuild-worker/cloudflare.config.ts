import { existsSync, readFileSync } from "node:fs";
import { bindings, defineConfig, defineContainer, exports } from "cf/config";
import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

interface LocalOverrides {
  accountId?: string;
  domains?: string[];
  accessTeamDomain?: string;
  accessAud?: string;
  r2Bucket?: string;
  keystoneService?: string;
  keystoneEntrypoint?: string;
}

const localPath = new URL("./cloudflare.local.json", import.meta.url);
const local: LocalOverrides = existsSync(localPath)
  ? (JSON.parse(readFileSync(localPath, "utf8")) as LocalOverrides)
  : {};

const buildBoxContainer = defineContainer({
  name: "cloudbuild-buildbox",
  schedulingPolicy: "durable-object",
  images: {
    "rust-stable": {
      dockerfile: "./Dockerfile",
      buildContext: "../..",
    },
    "bun-vite": {
      dockerfile: "./Dockerfile.bun-vite",
      buildContext: "../..",
    },
  },
});

const env: Record<
  string,
  | ReturnType<typeof bindings.assets>
  | ReturnType<typeof bindings.text>
  | ReturnType<typeof bindings.durableObject>
  | ReturnType<typeof bindings.r2>
  | ReturnType<typeof bindings.worker>
> = {
  ASSETS: bindings.assets(),
  BUILD_BOX: bindings.durableObject({ worker: "cloudbuild", exportName: "BuildBox" }),
  MESH_HUB: bindings.durableObject({ worker: "cloudbuild", exportName: "MeshHub" }),
  JOB_HUB: bindings.durableObject({ worker: "cloudbuild", exportName: "JobHub" }),
  CACHE_LEDGER: bindings.durableObject({ worker: "cloudbuild", exportName: "CacheLedger" }),
};

if (local.accessTeamDomain) {
  env.ACCESS_TEAM_DOMAIN = bindings.text(local.accessTeamDomain);
}
if (local.accessAud) {
  env.ACCESS_AUD = bindings.text(local.accessAud);
}
if (local.r2Bucket) {
  env.ARTIFACTS = bindings.r2({ name: local.r2Bucket });
}
if (local.keystoneService) {
  env.KEYSTONE = bindings.worker({
    worker: local.keystoneService,
    exportName: local.keystoneEntrypoint ?? "Keystone",
  });
}

export default defineConfig({
  ...(local.accountId ? { accountId: local.accountId } : {}),
  worker: {
    name: "cloudbuild",
    compatibilityDate: "2026-11-09",
    entrypoint,
    // Security: never expose an unauthenticated workers.dev or preview URL.
    workersDev: false,
    previewUrls: false,
    assets: {
      notFoundHandling: "single-page-application",
      runWorkerFirst: [
        "/health",
        "/healthz",
        "/ws",
        "/api/*",
        "/jobs",
        "/jobs/*",
        "/mesh/*",
        "/mcp",
        "/mcp/*",
        "/sync/*",
        "/cas/*",
        "/ac/*",
      ],
    },
    observability: { enabled: true },
    ...(local.domains ? { domains: local.domains } : {}),
    exports: {
      BuildBox: exports.durableObject({
        storage: "sqlite",
        container: buildBoxContainer,
      }),
      MeshHub: exports.durableObject({ storage: "sqlite" }),
      JobHub: exports.durableObject({ storage: "sqlite" }),
      CacheLedger: exports.durableObject({ storage: "sqlite" }),
    },
    env,
  },
  containers: [buildBoxContainer],
});
