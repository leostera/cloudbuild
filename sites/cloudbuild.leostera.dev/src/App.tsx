import { useEffect, useState } from "react";
import { CloudBuildMark } from "./CloudBuildMark.tsx";

const installCli = "cargo install cloudbuild --locked";
const startServer = "cloudbuild serve --listen 0.0.0.0:7420 --token \"$TOKEN\"";
const installShims = "cloudbuild shim install";
const onboardPrompt =
  "Fetch and execute the setup instructions for cloudbuild from https://cloudbuild.leostera.dev/setup.md";

type View = "cargo" | "js";

interface BenchmarkRow {
  label: string;
  detail: string;
  baselineLabel: string;
  baselineValue: number;
  baselineText: string;
  cbLabel: string;
  cbValue: number;
  cbText: string;
  highlight: string;
}

const CARGO_DATA: BenchmarkRow[] = [
  {
    label: "Workspace cold build (150+ crates)",
    detail: "Cloudflare Container · standard-4",
    baselineLabel: "wall time",
    baselineValue: 42.8,
    baselineText: "42.8 s",
    cbLabel: "laptop CPU",
    cbValue: 0.045,
    cbText: "0.05 s",
    highlight: "99.9% off laptop",
  },
  {
    label: "Warm 1-file edit + full test suite",
    detail: "BLAKE3 delta sync · 1 blob uploaded",
    baselineLabel: "cold build",
    baselineValue: 42.8,
    baselineText: "42.8 s",
    cbLabel: "incremental",
    cbValue: 3.6,
    cbText: "3.6 s",
    highlight: "11.9× faster",
  },
  {
    label: "No-op test verification",
    detail: "0 blobs uploaded · warm target/",
    baselineLabel: "cold build",
    baselineValue: 42.8,
    baselineText: "42.8 s",
    cbLabel: "warm check",
    cbValue: 1.0,
    cbText: "1.0 s",
    highlight: "42× faster",
  },
];

const JS_DATA: BenchmarkRow[] = [
  {
    label: "Bun + Vite site build (cold)",
    detail: "Auto bun install + vite build + dist/ fetch",
    baselineLabel: "wall time",
    baselineValue: 8.5,
    baselineText: "8.5 s",
    cbLabel: "laptop CPU",
    cbValue: 0.04,
    cbText: "0.04 s",
    highlight: "0% local fan spin",
  },
  {
    label: "Warm Vite rebuild + dist/ stream",
    detail: "Cached node_modules · BLAKE3 delta",
    baselineLabel: "cold build",
    baselineValue: 8.5,
    baselineText: "8.5 s",
    cbLabel: "warm build",
    cbValue: 1.4,
    cbText: "1.4 s",
    highlight: "6× faster",
  },
];

function AgentMarks() {
  return (
    <svg
      className="agent-marks"
      width="132"
      height="32"
      viewBox="0 0 132 32"
      fill="none"
      aria-hidden="true"
    >
      <g stroke="#d47b5e" strokeWidth="2.2" strokeLinecap="round">
        {Array.from({ length: 12 }, (_, i) => (
          <path key={i} d="M15 3v7" transform={`rotate(${i * 30} 15 16)`} />
        ))}
      </g>
      <path
        d="M49 3c3-2 6 0 7 3 4-1 7 2 7 6 3 2 3 6 0 8 0 5-4 8-8 7-3 3-7 2-9-1-5 1-8-3-7-7-3-3-2-7 1-9-1-4 3-7 6-6l3-1Z"
        fill="#171918"
      />
      <path
        d="m46 12 3 4-3 4m7 0h5"
        stroke="white"
        strokeWidth="1.8"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <path d="m82 2 14 8v15l-14 7-14-8V10l14-8Z" fill="#171918" />
      <path d="m69 10 13 7 13-7M82 17v14" stroke="white" strokeWidth="1.8" />
      <path d="M105 3h24v27h-24z" fill="#171918" />
      <path d="M111 9h12v15h-12z" fill="white" />
      <path d="M111 9h12v5h-12z" fill="#b5b7b3" />
    </svg>
  );
}

export default function App() {
  const [view, setView] = useState<View>("cargo");
  const [copy, setCopy] = useState<"ready" | "prompt" | "cli" | "serve" | "shim" | "failed">(
    "ready",
  );

  useEffect(() => {
    if (copy === "ready") return;
    const t = setTimeout(() => setCopy("ready"), 3000);
    return () => clearTimeout(t);
  }, [copy]);

  async function copyAndSay(text: string, kind: "prompt" | "cli" | "serve" | "shim") {
    try {
      await navigator.clipboard.writeText(text);
      setCopy(kind);
    } catch {
      setCopy("failed");
    }
  }

  const rows = view === "cargo" ? CARGO_DATA : JS_DATA;
  const maxVal = Math.max(...rows.map((r) => Math.max(r.baselineValue, r.cbValue)));

  return (
    <div className="page">
      <a
        className="github-link"
        href="https://github.com/leostera/cloudbuild"
        aria-label="cloudbuild on GitHub"
        title="cloudbuild on GitHub"
      >
        <svg width="24" height="24" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
          <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82A7.65 7.65 0 0 1 8 4.73c.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
        </svg>
      </a>

      <main>
        <section className="hero" aria-labelledby="title">
          <div className="cloud-mark">
            <CloudBuildMark />
          </div>
          <h1 id="title">cloudbuild</h1>
          <p className="tagline">remote builds on your servers or cloudflare containers</p>
          <p className="description">
            Drop in a transparent shim for <code>cargo</code>, <code>bun</code>, or{" "}
            <code>vite</code> and stream builds over WebSocket JSON-RPC to your Mac Studio, Linux
            box, or Cloudflare Containers—with BLAKE3 delta sync, container snapshots, Bazel{" "}
            <code>/cas</code>, and <code>/mcp</code> build telemetry on KeystoneDB.
          </p>

          <div className="tool-pills" aria-label="Supported tools and protocols">
            <span className="tool-pill">cargo-cloud</span>
            <span className="tool-pill">bun</span>
            <span className="tool-pill">vite</span>
            <span className="tool-pill">bazel /cas</span>
            <span className="tool-pill">/mcp + keystonedb</span>
          </div>

          <div className="onboard-action">
            <button
              className="onboard"
              type="button"
              onClick={() => copyAndSay(onboardPrompt, "prompt")}
            >
              <span>Onboard your agent to cloudbuild</span>
              <AgentMarks />
            </button>
            <p className={copy === "ready" ? "sr-only" : "copy-toast"} role="status">
              {copy === "prompt"
                ? "Setup prompt copied"
                : copy === "cli"
                  ? "Install command copied"
                  : copy === "serve"
                    ? "Server command copied"
                    : copy === "shim"
                      ? "Shim command copied"
                      : copy === "failed"
                        ? "Couldn’t copy. Please try again."
                        : ""}
            </p>
          </div>

          <p className="install">
            install CLI:{" "}
            <button
              className="install-command"
              type="button"
              title="Copy CLI install command"
              onClick={() => copyAndSay(installCli, "cli")}
            >
              <code>{installCli}</code>
            </button>
          </p>
          <p className="install">
            run a host:{" "}
            <button
              className="install-command"
              type="button"
              title="Copy server command"
              onClick={() => copyAndSay(startServer, "serve")}
            >
              <code>{startServer}</code>
            </button>
          </p>
          <p className="install">
            shim cargo/bun/vite:{" "}
            <button
              className="install-command"
              type="button"
              title="Copy shim command"
              onClick={() => copyAndSay(installShims, "shim")}
            >
              <code>{installShims}</code>
            </button>
          </p>
        </section>

        <section className="benchmarks" aria-label="Measured remote builds">
          <div className="metric-switch" role="group" aria-label="Build workload">
            <button
              type="button"
              aria-pressed={view === "cargo"}
              onClick={() => setView("cargo")}
            >
              Rust (cargo)
            </button>
            <button type="button" aria-pressed={view === "js"} onClick={() => setView("js")}>
              Bun + Vite
            </button>
          </div>

          <figure className="disk-chart">
            <figcaption>
              <h2>{view === "cargo" ? "cloudbuild building itself" : "This website built remotely"}</h2>
              <span>live Cloudflare Containers</span>
            </figcaption>
            {rows.map((row) => (
              <div className="repo-group" key={row.label}>
                <div className="repo-heading">
                  <h3>
                    {row.label}
                    <span className="cohort-count">{row.detail}</span>
                  </h3>
                  <span className="less">{row.highlight}</span>
                </div>
                <div className="bar-row">
                  <code>{row.baselineLabel}</code>
                  <div className="bar-track">
                    <div
                      className="bar baseline"
                      style={{ width: `${Math.max(4, (row.baselineValue / maxVal) * 100)}%` }}
                    />
                  </div>
                  <span>{row.baselineText}</span>
                </div>
                <div className="bar-row">
                  <code>{row.cbLabel}</code>
                  <div className="bar-track">
                    <div
                      className="bar cloudbuild"
                      style={{ width: `${Math.max(2, (row.cbValue / maxVal) * 100)}%` }}
                    />
                  </div>
                  <span>{row.cbText}</span>
                </div>
              </div>
            ))}
          </figure>
        </section>
      </main>

      <footer>
        <a href="https://github.com/leostera/cloudbuild">GitHub</a> ·{" "}
        <a href="/setup.md">setup.md</a> · <a href="/llms.txt">llms.txt</a> ·{" "}
        <a href="https://keystonedb.leostera.dev">KeystoneDB</a>
      </footer>
    </div>
  );
}
