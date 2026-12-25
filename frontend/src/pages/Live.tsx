import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { AXIS, ChartTooltip, GRID, SERIES } from "../components/charts";
import { Card, ChartOrTable, DataTable, EmptyState, Notice, PageHeader, SourceBadge, StatTile, StatusBadge } from "../components/ui";
import { fmt1, fmtInstant, fmtInt, fmtShortTs, fmtTs } from "../lib/format";
import { LEVEL_COLORS, levelLabel } from "../lib/levels";
import { useLiveSocket } from "../lib/useLiveSocket";

export function LivePage() {
  const { state, status, rows } = useLiveSocket();
  const latest = rows[rows.length - 1];
  const mode = latest?.source ?? status?.mode ?? null;

  return (
    <>
      <PageHeader
        title="Live monitoring"
        subtitle="Observations pushed by the API as a streaming job writes them. No streaming source is simulated in the browser."
        actions={
          <span className="flex items-center gap-2 text-xs text-ink-2">
            Socket
            <StatusBadge state={state === "open" ? "ok" : state === "connecting" ? "not_configured" : "down"} />
            <span>{state === "open" ? "connected" : state === "connecting" ? "connecting…" : "reconnecting…"}</span>
          </span>
        }
      />

      {mode === "stream_replay" && (
        <div className="mb-4">
          <Notice tone="warning">
            <strong>Replay of historical data.</strong> These hours come from the 2017–2018 test year, replayed through
            Spark Structured Streaming. They are not live sensor readings.
          </Notice>
        </div>
      )}

      {rows.length === 0 ? (
        <Card>
          <EmptyState title={state === "open" ? "No live source is writing data" : "Waiting for the API…"}>
            {state === "open" ? (
              <>
                The connection works, but no streaming job has written observations to the database yet
                {status?.detail ? ` (${status.detail.split(":")[0]})` : ""}. The streaming integration (replay and Kafka
                modes) arrives in Phase 6. Until then this page stays empty rather than showing invented data.
              </>
            ) : (
              "The page reconnects automatically."
            )}
          </EmptyState>
          {status && (
            <p className="mt-3 text-center text-xs text-ink-3">Last server heartbeat: {fmtInstant(status.server_time)}</p>
          )}
        </Card>
      ) : (
        <>
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <StatTile
              label="Latest hour received"
              value={fmtInt(latest.data.traffic_volume)}
              unit="veh/h"
              hint={
                <span className="flex flex-wrap items-center gap-1.5">
                  {fmtTs(latest.data.ts)} <SourceBadge source={latest.source} />
                </span>
              }
            />
            <StatTile
              label="Relative intensity"
              value={
                <span className="flex items-center gap-2">
                  {latest.data.level !== null && (
                    <span className="inline-block h-3 w-3 rounded-sm" style={{ background: LEVEL_COLORS[latest.data.level] }} aria-hidden="true" />
                  )}
                  {levelLabel(latest.data.level)}
                </span>
              }
            />
            <StatTile label="Ingestion age" value={fmt1(latest.ingest_age_s)} unit="s" hint={`Written ${fmtInstant(latest.ingested_at)}`} />
            <StatTile label="Hours received" value={fmtInt(rows.length)} hint={`Events sent by the server: ${fmtInt(status?.events_sent)}`} />
          </div>

          <Card className="mt-4" title="Received observations" subtitle="Most recent 200 hours">
            <ChartOrTable
              label="Live observations"
              chart={
                <ResponsiveContainer width="100%" height={260}>
                  <LineChart data={rows.map((r) => ({ ts: r.data.ts, volume: r.data.traffic_volume }))} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
                    <CartesianGrid {...GRID} />
                    <XAxis dataKey="ts" {...AXIS} tickFormatter={(t: string) => fmtShortTs(t)} minTickGap={40} />
                    <YAxis {...AXIS} width={48} tickFormatter={(v: number) => fmtInt(v)} />
                    <Tooltip content={<ChartTooltip labelFormatter={(l) => fmtTs(String(l))} valueFormatter={(v) => `${fmtInt(Number(v))} veh/h`} />} />
                    <Line dataKey="volume" name="Volume" stroke={SERIES[1]} strokeWidth={2} dot={false} isAnimationActive={false} />
                  </LineChart>
                </ResponsiveContainer>
              }
              table={
                <DataTable
                  caption="Received observations"
                  rows={[...rows].reverse()}
                  columns={[
                    { key: "ts", header: "Hour", render: (r) => fmtTs(r.data.ts) },
                    { key: "v", header: "Volume", align: "right", render: (r) => fmtInt(r.data.traffic_volume) },
                    { key: "l", header: "Intensity", render: (r) => levelLabel(r.data.level) },
                    { key: "w", header: "Weather", render: (r) => r.data.weather_main ?? "—" },
                    { key: "s", header: "Source", render: (r) => <SourceBadge source={r.source} /> },
                    { key: "i", header: "Ingested", render: (r) => fmtInstant(r.ingested_at) },
                  ]}
                />
              }
            />
          </Card>
        </>
      )}
    </>
  );
}
