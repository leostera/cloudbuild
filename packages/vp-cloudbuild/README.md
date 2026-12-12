# `vp-cloudbuild`

Vite & Vite+ (`vp`) plugin that offloads production builds to your CloudBuild Mesh or Cloudflare Containers and syncs `dist/` back transparently.

```ts
// vite.config.ts / vp.config.ts
import { defineConfig } from "vite";
import { cloudbuild } from "vp-cloudbuild";

export default defineConfig({
  plugins: [
    cloudbuild({
      os: "linux",
      // require: ["docker"],
      // node: "linux_01",
    }),
  ],
});
```

Run `vp build` or `vite build` as usual. CloudBuild sets `CLOUDBUILD=local` on the remote host to prevent recursion; pass `CLOUDBUILD=local vp build` anytime to force a local build.
