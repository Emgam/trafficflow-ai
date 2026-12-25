import { type ReactNode, useState } from "react";

import { ApiError } from "../api/client";
import type { ComponentState, Source } from "../api/types";

export function PageHeader({ title, subtitle, actions }: { title: string; subtitle?: ReactNode; actions?: ReactNode }) {
  return (
    <header className="mb-6 flex flex-wrap items-end justify-between gap-4">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">{title}</h1>
        {subtitle && <p className="mt-1 max-w-3xl text-sm text-ink-2">{subtitle}</p>}
      </div>
      {actions && <div className="flex flex-wrap items-center gap-2">{actions}</div>}
    </header>
  );
}

export function Card({
  title,
  subtitle,
  actions,
  children,
  className = "",
}: {
  title?: ReactNode;
  subtitle?: ReactNode;
  actions?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={`rounded-lg border border-line bg-surface p-4 ${className}`}>
      {(title || actions) && (
        <div className="mb-3 flex flex-wrap items-start justify-between gap-2">
          <div>
            {title && <h2 className="text-sm font-medium">{title}</h2>}
            {subtitle && <p className="mt-0.5 text-xs text-ink-2">{subtitle}</p>}
          </div>
          {actions}
        </div>
      )}
      {children}
    </section>
  );
}

export function StatTile({
  label,
  value,
  unit,
  hint,
  tone,
}: {
  label: string;
  value: ReactNode;
  unit?: string;
  hint?: ReactNode;
  tone?: "default" | "muted";
}) {
  return (
    <div className="rounded-lg border border-line bg-surface p-4">
      <div className="text-xs font-medium uppercase tracking-wide text-ink-2">{label}</div>
      <div className={`mt-2 text-2xl font-semibold ${tone === "muted" ? "text-ink-2" : "text-ink"}`}>
        {value}
        {unit && <span className="ml-1 text-sm font-normal text-ink-2">{unit}</span>}
      </div>
      {hint && <div className="mt-1 text-xs text-ink-2">{hint}</div>}
    </div>
  );
}

export function Skeleton({ className = "h-40" }: { className?: string }) {
  return <div className={`animate-pulse rounded-md bg-surface-2 ${className}`} aria-hidden="true" />;
}

export function Loading({ label = "Loading…", className = "h-40" }: { label?: string; className?: string }) {
  return (
    <div role="status" aria-live="polite">
      <span className="sr-only">{label}</span>
      <Skeleton className={className} />
    </div>
  );
}

export function ErrorState({ error, onRetry }: { error: unknown; onRetry?: () => void }) {
  const e = error instanceof ApiError ? error : null;
  const message = e?.message ?? (error instanceof Error ? error.message : "Unexpected error");
  return (
    <div role="alert" className="rounded-md border border-critical/40 bg-critical/10 p-3 text-sm">
      <div className="flex items-center gap-2 font-medium">
        <StatusIcon state="down" /> {e?.status === 0 ? "API not reachable" : "Request failed"}
      </div>
      <p className="mt-1 text-ink-2">
        {message}
        {e && e.status > 0 && <span className="ml-1 text-ink-3">({e.code}, HTTP {e.status})</span>}
      </p>
      {onRetry && (
        <button onClick={onRetry} className="mt-2 rounded border border-line px-2 py-1 text-xs hover:bg-surface-2">
          Retry
        </button>
      )}
    </div>
  );
}

export function EmptyState({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="rounded-md border border-dashed border-line p-6 text-center">
      <div className="text-sm font-medium">{title}</div>
      {children && <div className="mt-1 text-sm text-ink-2">{children}</div>}
    </div>
  );
}

/** Wraps a query result: skeleton while loading, error box on failure, children when data exists. */
export function QueryView<T>({
  query,
  children,
  skeleton = "h-40",
}: {
  query: { data?: T; error: unknown; isLoading: boolean; refetch: () => unknown };
  children: (data: T) => ReactNode;
  skeleton?: string;
}) {
  if (query.isLoading) return <Loading className={skeleton} />;
  if (query.error && query.data === undefined) return <ErrorState error={query.error} onRetry={() => query.refetch()} />;
  if (query.data === undefined) return null;
  return <>{children(query.data)}</>;
}

const SOURCE_TEXT: Record<Source, string> = {
  historical: "Historical dataset",
  test_backtest: "Backtest on test year",
  stream_replay: "Replay of historical data",
  kafka: "Kafka stream",
  online: "Online forecast",
};

export function SourceBadge({ source }: { source: Source | string | null | undefined }) {
  if (!source) return null;
  return (
    <span
      className="inline-flex items-center rounded border border-line bg-surface-2 px-1.5 py-0.5 text-[11px] text-ink-2"
      title={`Data source: ${source}`}
    >
      {SOURCE_TEXT[source as Source] ?? source}
    </span>
  );
}

const STATE_COLOR: Record<ComponentState, string> = {
  ok: "var(--color-good)",
  degraded: "var(--color-warning)",
  down: "var(--color-critical)",
  not_configured: "var(--color-ink-3)",
};
const STATE_TEXT: Record<ComponentState, string> = {
  ok: "OK",
  degraded: "Degraded",
  down: "Down",
  not_configured: "Not configured",
};

/** Status is never colour alone: icon shape + label. */
export function StatusIcon({ state }: { state: ComponentState }) {
  const c = STATE_COLOR[state];
  return (
    <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true" className="shrink-0">
      {state === "ok" && (
        <>
          <circle cx="7" cy="7" r="6" fill={c} />
          <path d="M4 7.2l2 2 4-4.4" stroke="#0b0b0b" strokeWidth="1.6" fill="none" />
        </>
      )}
      {state === "degraded" && (
        <>
          <path d="M7 1l6 11H1z" fill={c} />
          <path d="M7 5v3.2M7 9.6v.6" stroke="#0b0b0b" strokeWidth="1.5" />
        </>
      )}
      {state === "down" && (
        <>
          <circle cx="7" cy="7" r="6" fill={c} />
          <path d="M4.6 4.6l4.8 4.8M9.4 4.6l-4.8 4.8" stroke="#fff" strokeWidth="1.6" />
        </>
      )}
      {state === "not_configured" && <circle cx="7" cy="7" r="5.2" fill="none" stroke={c} strokeWidth="1.6" strokeDasharray="2 2" />}
    </svg>
  );
}

export function StatusBadge({ state }: { state: ComponentState }) {
  return (
    <span className="inline-flex items-center gap-1.5 text-xs text-ink">
      <StatusIcon state={state} />
      {STATE_TEXT[state] ?? state}
    </span>
  );
}

export function Notice({ children, tone = "info" }: { children: ReactNode; tone?: "info" | "warning" }) {
  return (
    <div
      className={`flex gap-2 rounded-md border px-3 py-2 text-xs ${
        tone === "warning" ? "border-warning/40 bg-warning/10 text-ink" : "border-line bg-surface-2 text-ink-2"
      }`}
    >
      <span aria-hidden="true">{tone === "warning" ? "⚠" : "ⓘ"}</span>
      <div>{children}</div>
    </div>
  );
}

/** Chart / table toggle: every chart offers its data as a table (accessibility, exact values). */
export function ChartOrTable({ chart, table, label }: { chart: ReactNode; table: ReactNode; label: string }) {
  const [view, setView] = useState<"chart" | "table">("chart");
  return (
    <div>
      <div className="mb-2 flex justify-end">
        <div role="group" aria-label={`${label}: view`} className="inline-flex rounded border border-line text-xs">
          {(["chart", "table"] as const).map((v) => (
            <button
              key={v}
              onClick={() => setView(v)}
              aria-pressed={view === v}
              className={`px-2 py-0.5 capitalize ${view === v ? "bg-surface-2 text-ink" : "text-ink-2 hover:text-ink"}`}
            >
              {v}
            </button>
          ))}
        </div>
      </div>
      {view === "chart" ? chart : <div className="max-h-80 overflow-auto">{table}</div>}
    </div>
  );
}

export function DataTable<T>({
  rows,
  columns,
  caption,
}: {
  rows: T[];
  columns: { key: string; header: string; render: (r: T) => ReactNode; align?: "right" | "left" }[];
  caption?: string;
}) {
  return (
    <table className="w-full border-collapse text-sm">
      {caption && <caption className="sr-only">{caption}</caption>}
      <thead className="sticky top-0 bg-surface">
        <tr className="border-b border-line text-left text-xs text-ink-2">
          {columns.map((c) => (
            <th key={c.key} scope="col" className={`px-2 py-1.5 font-medium ${c.align === "right" ? "text-right" : ""}`}>
              {c.header}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((r, i) => (
          <tr key={i} className="border-b border-line/60 last:border-0">
            {columns.map((c) => (
              <td key={c.key} className={`px-2 py-1.5 ${c.align === "right" ? "text-right tabular-nums" : ""}`}>
                {c.render(r)}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function Select<T extends string | number>({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: T;
  options: { value: T; label: string }[];
  onChange: (v: T) => void;
}) {
  return (
    <label className="flex items-center gap-2 text-xs text-ink-2">
      {label}
      <select
        value={String(value)}
        onChange={(e) => {
          const raw = e.target.value;
          const opt = options.find((o) => String(o.value) === raw);
          if (opt) onChange(opt.value);
        }}
        className="rounded border border-line bg-surface-2 px-2 py-1 text-sm text-ink focus:outline-none focus-visible:ring-2 focus-visible:ring-series-1"
      >
        {options.map((o) => (
          <option key={String(o.value)} value={String(o.value)}>
            {o.label}
          </option>
        ))}
      </select>
    </label>
  );
}
