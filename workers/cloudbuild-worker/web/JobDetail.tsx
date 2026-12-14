import { Badge, Button, ClipboardText, Loader } from "@cloudflare/kumo";
import {
  CheckCircleIcon,
  DownloadSimpleIcon,
  StopCircleIcon,
  WarningCircleIcon,
  XCircleIcon,
} from "@phosphor-icons/react";
import { useEffect, useRef } from "react";
import type { JobRecord } from "./types.ts";

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let v = bytes;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
}

export function formatAgo(iso?: string | null): string {
  if (!iso) return "—";
  const ms = Date.now() - Date.parse(iso);
  if (!Number.isFinite(ms)) return iso;
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return `${s}s ago`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.floor(h / 24)}d ago`;
}

export function formatDuration(ms?: number | null): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms < 0) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  return `${(ms / 1000).toFixed(2)}s`;
}

export function JobStatusIcon({ status }: { status: JobRecord["status"] }) {
  switch (status) {
    case "working":
      return <Loader size="sm" />;
    case "completed":
      return <CheckCircleIcon size={15} weight="fill" className="text-emerald-600 shrink-0" />;
    case "failed":
      return <XCircleIcon size={15} weight="fill" className="text-rose-600 shrink-0" />;
    case "cancelled":
    default:
      return <WarningCircleIcon size={15} weight="fill" className="text-amber-600 shrink-0" />;
  }
}

export function jobBadgeVariant(
  status: JobRecord["status"],
): "info" | "success" | "error" | "secondary" {
  switch (status) {
    case "working":
      return "info";
    case "completed":
      return "success";
    case "failed":
      return "error";
    case "cancelled":
    default:
      return "secondary";
  }
}

interface JobDetailProps {
  job: JobRecord;
  logs: string;
  loadingLogs: boolean;
  cancelling: boolean;
  onCancel: (jobId: string) => void;
}

export function JobDetail({
  job,
  logs,
  loadingLogs,
  cancelling,
  onCancel,
}: JobDetailProps) {
  const logEndRef = useRef<HTMLDivElement | null>(null);
  const cmd = Array.isArray(job.command) ? job.command.join(" ") : String(job.command ?? "");

  useEffect(() => {
    if (job.status === "working") {
      logEndRef.current?.scrollIntoView({ behavior: "smooth" });
    }
  }, [logs, job.status]);

  return (
    <div className="h-full flex flex-col overflow-hidden bg-[var(--cb-surface)]">
      {/* Header strip */}
      <div className="px-4 py-3 border-b border-[var(--cb-hair)] flex items-start justify-between gap-3 shrink-0">
        <div className="min-w-0 space-y-1">
          <div className="flex items-center gap-2 min-w-0">
            <JobStatusIcon status={job.status} />
            <span className="font-mono text-xs font-semibold text-[var(--cb-ink)] truncate" title={cmd}>
              {cmd || "(command)"}
            </span>
            <Badge variant={jobBadgeVariant(job.status)}>
              {job.status === "working" ? "running" : job.status}
            </Badge>
          </div>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] font-mono text-[var(--cb-ink-3)]">
            <span>id: {job.job_id}</span>
            <span>target: {job.routed_to ?? "pending"}</span>
            {job.exit_code !== null && job.exit_code !== undefined && (
              <span>exit: {job.exit_code}</span>
            )}
            <span>duration: {formatDuration(job.duration_ms)}</span>
            <span>started: {formatAgo(job.created_at)}</span>
          </div>
          {job.status_message && (
            <div className="text-xs text-[var(--cb-ink-2)]">{job.status_message}</div>
          )}
        </div>

        <div className="flex items-center gap-2 shrink-0">
          <ClipboardText size="sm" text={job.job_id.slice(0, 12)} textToCopy={job.job_id} />
          {job.status === "working" && (
            <Button
              size="sm"
              variant="destructive"
              disabled={cancelling}
              icon={<StopCircleIcon size={14} />}
              onClick={() => onCancel(job.job_id)}
            >
              {cancelling ? "Cancelling…" : "Cancel"}
            </Button>
          )}
        </div>
      </div>

      {/* Artifacts strip (when present) */}
      {job.artifacts && job.artifacts.length > 0 && (
        <div className="px-4 py-2 border-b border-[var(--cb-hair)] bg-[var(--cb-paper)] shrink-0 space-y-1">
          <div className="text-[10px] font-mono uppercase tracking-wider text-[var(--cb-ink-3)]">
            Artifacts ({job.artifacts.length})
          </div>
          <div className="flex flex-wrap gap-2">
            {job.artifacts.map((art) => (
              <div
                key={art.path}
                className="inline-flex items-center gap-2 px-2 py-1 rounded border border-[var(--cb-hair)] bg-[var(--cb-surface)] text-[11px] font-mono"
              >
                <span className="text-[var(--cb-ink)]">{art.path}</span>
                <span className="text-[var(--cb-ink-3)]">{formatBytes(art.size)}</span>
                {art.download_url && (
                  <a
                    href={art.download_url}
                    target="_blank"
                    rel="noreferrer"
                    className="inline-flex items-center gap-1 text-[var(--cb-brand)] hover:underline"
                  >
                    <DownloadSimpleIcon size={12} />
                    get
                  </a>
                )}
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Dark terminal log viewer */}
      <div className="flex-1 min-h-0 flex flex-col p-3 bg-[var(--cb-paper)]">
        <div className="flex-1 min-h-0 flex flex-col rounded-lg border cb-term overflow-hidden">
          <div className="h-8 px-3 border-b cb-term-head flex items-center justify-between text-[11px] font-mono shrink-0">
            <span>stdout / stderr</span>
            <span>{loadingLogs ? "loading…" : `${logs.length.toLocaleString()} chars`}</span>
          </div>
          <div className="flex-1 min-h-0 overflow-auto p-3 font-mono text-xs leading-[1.55] whitespace-pre-wrap break-words">
            {logs ? (
              logs
            ) : (
              <span className="text-[var(--cb-term-dim)]">
                {loadingLogs ? "Fetching logs…" : "(no output captured yet)"}
              </span>
            )}
            <div ref={logEndRef} />
          </div>
        </div>
      </div>
    </div>
  );
}
