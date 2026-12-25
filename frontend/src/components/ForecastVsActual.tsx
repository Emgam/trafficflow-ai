import { Area, CartesianGrid, ComposedChart, Line, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { usePredictions } from "../api/hooks";
import type { PredictionRow } from "../api/types";
import { fmtInt, fmtShortTs, fmtTs } from "../lib/format";
import { AXIS, ChartTooltip, GRID, Legend, SERIES } from "./charts";
import { ChartOrTable, DataTable, EmptyState, QueryView } from "./ui";

interface Point {
  ts: string;
  actual: number | null;
  predicted: number;
  band: [number, number] | null;
}

export function toPoints(rows: PredictionRow[]): Point[] {
  return rows.map((r) => ({
    ts: r.target_ts,
    actual: r.actual_volume,
    predicted: r.predicted_volume,
    band: r.pi_low !== null && r.pi_high !== null ? [r.pi_low, r.pi_high] : null,
  }));
}

/** Stored backtest forecasts of one model against the observed volume. */
export function ForecastVsActual({
  model,
  start,
  end,
  height = 280,
}: {
  model: string;
  start: string;
  end: string;
  height?: number;
}) {
  const q = usePredictions({ model_name: model, source: "test_backtest", start, end, limit: 2000 });
  return (
    <QueryView query={q} skeleton="h-64">
      {({ data }) => {
        if (!data.length)
          return (
            <EmptyState title="No stored forecasts for this period">
              Backtest forecasts cover the test year (Oct 2017 – Sep 2018). Run the batch scoring step and the loader to
              fill them.
            </EmptyState>
          );
        const pts = toPoints(data);
        const hasBand = pts.some((p) => p.band);
        const tickEvery = Math.max(1, Math.round(pts.length / 7));
        return (
          <ChartOrTable
            label={`${model} forecasts`}
            chart={
              <>
                <Legend
                  items={[
                    { label: "Observed", color: SERIES[1] },
                    { label: "Forecast", color: SERIES[2], dashed: true },
                    ...(hasBand ? [{ label: "90 % interval", color: SERIES[2], band: true }] : []),
                  ]}
                />
                <ResponsiveContainer width="100%" height={height}>
                  <ComposedChart data={pts} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
                    <CartesianGrid {...GRID} />
                    <XAxis
                      dataKey="ts"
                      {...AXIS}
                      interval={tickEvery - 1}
                      tickFormatter={(t: string) => fmtShortTs(t).replace(/ \d\d:\d\d$/, "")}
                      minTickGap={16}
                    />
                    <YAxis {...AXIS} width={48} tickFormatter={(v: number) => fmtInt(v)} />
                    <Tooltip
                      cursor={{ stroke: "var(--color-ink-3)", strokeWidth: 1 }}
                      content={
                        <ChartTooltip
                          labelFormatter={(l) => fmtTs(String(l))}
                          extra={(p) => {
                            const band = p.band as [number, number] | null;
                            return band ? `90 % interval ${fmtInt(band[0])} – ${fmtInt(band[1])}` : null;
                          }}
                        />
                      }
                    />
                    {hasBand && (
                      <Area dataKey="band" stroke="none" fill={SERIES[2]} fillOpacity={0.18} isAnimationActive={false} name="90 % interval" />
                    )}
                    <Line dataKey="actual" name="Observed" stroke={SERIES[1]} strokeWidth={2} dot={false} isAnimationActive={false} connectNulls={false} />
                    <Line dataKey="predicted" name="Forecast" stroke={SERIES[2]} strokeWidth={2} strokeDasharray="5 3" dot={false} isAnimationActive={false} />
                  </ComposedChart>
                </ResponsiveContainer>
              </>
            }
            table={
              <DataTable
                caption={`${model} forecasts and observed volume`}
                rows={pts}
                columns={[
                  { key: "ts", header: "Target hour", render: (p) => fmtTs(p.ts) },
                  { key: "a", header: "Observed", align: "right", render: (p) => fmtInt(p.actual) },
                  { key: "p", header: "Forecast", align: "right", render: (p) => fmtInt(p.predicted) },
                  { key: "lo", header: "Low (90 %)", align: "right", render: (p) => fmtInt(p.band?.[0]) },
                  { key: "hi", header: "High (90 %)", align: "right", render: (p) => fmtInt(p.band?.[1]) },
                ]}
              />
            }
          />
        );
      }}
    </QueryView>
  );
}
