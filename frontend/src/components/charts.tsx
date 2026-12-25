import type { ReactNode } from "react";

/** Shared chart pieces: one tooltip style, one legend style, the series colours. */

export const SERIES = {
  1: "var(--color-series-1)",
  2: "var(--color-series-2)",
  3: "var(--color-series-3)",
  4: "var(--color-series-4)",
} as const;

export const AXIS = {
  stroke: "var(--color-line)",
  tickLine: false,
  tick: { fill: "var(--color-ink-2)", fontSize: 11 },
} as const;

export const GRID = { strokeDasharray: "0", vertical: false } as const;

interface TooltipEntry {
  name?: string | number;
  value?: number | string | (number | string)[];
  color?: string;
  dataKey?: string | number;
  payload?: Record<string, unknown>;
}

/** Recharts tooltip content: values in text ink, a colour key carries identity. */
export function ChartTooltip({
  active,
  payload,
  label,
  labelFormatter,
  valueFormatter = (v) => (typeof v === "number" ? Math.round(v).toLocaleString("en-US") : String(v)),
  extra,
}: {
  active?: boolean;
  payload?: TooltipEntry[];
  label?: string | number;
  labelFormatter?: (l: string | number, payload?: Record<string, unknown>) => ReactNode;
  valueFormatter?: (v: number | string, name?: string | number) => ReactNode;
  extra?: (payload: Record<string, unknown>) => ReactNode;
}) {
  if (!active || !payload?.length) return null;
  const row = payload[0]?.payload ?? {};
  return (
    <div className="rounded-md border border-line bg-surface-2 px-3 py-2 text-xs shadow-lg">
      {label !== undefined && (
        <div className="mb-1 font-medium text-ink">{labelFormatter ? labelFormatter(label, row) : label}</div>
      )}
      <ul className="space-y-0.5">
        {payload
          .filter((p) => p.value !== undefined && p.value !== null && !Array.isArray(p.value))
          .map((p) => (
            <li key={String(p.dataKey ?? p.name)} className="flex items-center gap-2">
              <span className="inline-block h-2 w-2 rounded-full" style={{ background: p.color }} aria-hidden="true" />
              <span className="text-ink-2">{p.name}</span>
              <span className="ml-auto pl-3 font-medium tabular-nums text-ink">
                {valueFormatter(p.value as number | string, p.name)}
              </span>
            </li>
          ))}
      </ul>
      {extra && <div className="mt-1 border-t border-line pt-1 text-ink-2">{extra(row)}</div>}
    </div>
  );
}

export function Legend({ items }: { items: { label: string; color: string; dashed?: boolean; band?: boolean }[] }) {
  return (
    <ul className="mb-2 flex flex-wrap gap-x-4 gap-y-1 text-xs text-ink-2">
      {items.map((i) => (
        <li key={i.label} className="flex items-center gap-1.5">
          {i.band ? (
            <span className="inline-block h-2.5 w-4 rounded-sm" style={{ background: i.color, opacity: 0.25 }} />
          ) : (
            <svg width="16" height="8" aria-hidden="true">
              <line x1="0" y1="4" x2="16" y2="4" stroke={i.color} strokeWidth="2" strokeDasharray={i.dashed ? "4 3" : undefined} />
            </svg>
          )}
          {i.label}
        </li>
      ))}
    </ul>
  );
}

/** Sequential colour for heatmap cells: one hue (blue), dark steps recede toward the surface. */
const RAMP = ["#0e3d7e", "#0f4a96", "#1757ac", "#1b64be", "#2370cd", "#257de0", "#338ced", "#519ced", "#6aabf1", "#84b9f3", "#9dc8f7"];

export function rampColor(value: number, min: number, max: number): string {
  if (max <= min) return RAMP[0];
  const t = Math.min(1, Math.max(0, (value - min) / (max - min)));
  return RAMP[Math.round(t * (RAMP.length - 1))];
}

export function RampLegend({ min, max, unit }: { min: number; max: number; unit: string }) {
  return (
    <div className="mt-2 flex items-center gap-2 text-xs text-ink-2">
      <span className="tabular-nums">{Math.round(min).toLocaleString("en-US")}</span>
      <span className="flex h-2 w-40 overflow-hidden rounded-sm">
        {RAMP.map((c) => (
          <span key={c} className="h-full flex-1" style={{ background: c }} />
        ))}
      </span>
      <span className="tabular-nums">
        {Math.round(max).toLocaleString("en-US")} {unit}
      </span>
    </div>
  );
}
