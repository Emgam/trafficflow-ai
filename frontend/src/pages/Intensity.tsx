import { useState } from "react";
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { useAnomalies, useAnomalyStatistics, useCongestionCurrent, useCongestionHistory } from "../api/hooks";
import type { CongestionHistory } from "../api/types";
import { AXIS, ChartTooltip, GRID } from "../components/charts";
import {
  Card,
  ChartOrTable,
  DataTable,
  EmptyState,
  Notice,
  PageHeader,
  QueryView,
  Select,
  SourceBadge,
  StatTile,
} from "../components/ui";
import { fmt1, fmtInt, fmtPct, fmtSigned, fmtTs, hourLabel } from "../lib/format";
import { LEVEL_COLORS, LEVEL_DEFINITION, LEVEL_LABELS, levelLabel, thresholdText } from "../lib/levels";

const TEST_YEAR = { start: "2017-10-01", end: "2018-09-30" };
const BACKEND_LEVEL_NAMES = ["Fluide", "Modéré", "Dense", "Congestionné"];

function LevelKey({ thresholds }: { thresholds: number[] | null }) {
  const ranges = thresholdText(thresholds);
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-ink-2">
      {LEVEL_LABELS.map((l, i) => (
        <li key={l} className="flex items-center gap-1.5">
          <span className="inline-block h-2.5 w-2.5 rounded-sm" style={{ background: LEVEL_COLORS[i] }} aria-hidden="true" />
          <span className="text-ink">{l}</span>
          {ranges[i] && <span>{ranges[i]}</span>}
        </li>
      ))}
    </ul>
  );
}

function LevelsByHour({ d }: { d: CongestionHistory }) {
  const rows = Array.from({ length: 24 }, (_, hour) => {
    const cells = d.distribution.by_hour.filter((x) => x.hour === hour);
    const total = cells.reduce((s, x) => s + x.n, 0) || 1;
    const row: Record<string, number> = { hour };
    for (let l = 0; l < 4; l++) row[`l${l}`] = (cells.find((x) => x.level === l)?.n ?? 0) / total;
    return row;
  });
  return (
    <ChartOrTable
      label="Intensity by hour"
      chart={
        <ResponsiveContainer width="100%" height={240}>
          <BarChart data={rows} margin={{ top: 4, right: 8, bottom: 0, left: 0 }} barCategoryGap={2}>
            <CartesianGrid {...GRID} />
            <XAxis dataKey="hour" {...AXIS} tickFormatter={(h: number) => String(h).padStart(2, "0")} interval={2} />
            <YAxis {...AXIS} width={40} tickFormatter={(v: number) => `${Math.round(v * 100)}%`} domain={[0, 1]} />
            <Tooltip
              cursor={{ fill: "var(--color-surface-2)" }}
              content={<ChartTooltip labelFormatter={(l) => hourLabel(Number(l))} valueFormatter={(v) => fmtPct(Number(v), 0)} />}
            />
            {[0, 1, 2, 3].map((l) => (
              <Bar
                key={l}
                dataKey={`l${l}`}
                name={LEVEL_LABELS[l]}
                stackId="a"
                fill={LEVEL_COLORS[l]}
                stroke="var(--color-surface)"
                strokeWidth={1}
                isAnimationActive={false}
              />
            ))}
          </BarChart>
        </ResponsiveContainer>
      }
      table={
        <DataTable
          caption="Share of hours per intensity level, by hour of day"
          rows={rows}
          columns={[
            { key: "h", header: "Hour", render: (r) => hourLabel(r.hour) },
            ...LEVEL_LABELS.map((l, i) => ({ key: l, header: l, align: "right" as const, render: (r: Record<string, number>) => fmtPct(r[`l${i}`], 0) })),
          ]}
        />
      }
    />
  );
}

function ConfusionMatrix({ m }: { m: number[][] }) {
  const max = Math.max(...m.flat());
  return (
    <div className="overflow-x-auto">
      <table className="text-xs">
        <caption className="mb-1 text-left text-ink-2">Rows: observed level · Columns: predicted level (hours)</caption>
        <thead>
          <tr>
            <th />
            {LEVEL_LABELS.map((l) => (
              <th key={l} scope="col" className="px-2 py-1 font-medium text-ink-2">
                {l}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {m.map((row, i) => (
            <tr key={i}>
              <th scope="row" className="px-2 py-1 text-left font-medium text-ink-2">
                {LEVEL_LABELS[i]}
              </th>
              {row.map((v, j) => (
                <td
                  key={j}
                  className="h-9 min-w-16 border-2 border-surface px-2 text-center tabular-nums"
                  style={{
                    background: i === j ? `rgba(51,140,237,${0.15 + 0.6 * (v / max)})` : v ? `rgba(231,102,36,${0.1 + 0.6 * (v / max) ** 0.5})` : "transparent",
                  }}
                >
                  {fmtInt(v)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Anomalies() {
  const [type, setType] = useState<"" | "drop" | "spike">("");
  const [page, setPage] = useState(0);
  const limit = 25;
  const q = useAnomalies({ type: type || undefined, limit, offset: page * limit });
  const stats = useAnomalyStatistics();
  return (
    <Card
      title="Anomalies"
      subtitle="Hours whose volume is far from the usual profile for the same weekday, hour and holiday status (|z| ≥ threshold). Test year."
      actions={
        <Select
          label="Type"
          value={type}
          options={[
            { value: "", label: "All" },
            { value: "drop", label: "Drops" },
            { value: "spike", label: "Spikes" },
          ]}
          onChange={(v) => {
            setType(v);
            setPage(0);
          }}
        />
      }
    >
      <QueryView query={stats} skeleton="h-16">
        {({ data: s }) => (
          <div className="mb-3 space-y-2">
            <div className="flex flex-wrap gap-x-6 gap-y-1 text-xs text-ink-2">
              <span>
                Total <b className="text-ink">{fmtInt(s.total)}</b>
              </span>
              {s.by_type.map((t) => (
                <span key={t.type}>
                  {t.type === "drop" ? "Drops" : "Spikes"} <b className="text-ink">{fmtInt(t.n)}</b> (mean |z| {fmt1(t.mean_abs_z)})
                </span>
              ))}
              <span>
                Threshold |z| ≥ <b className="text-ink">{s.z_threshold ?? "—"}</b>
              </span>
              {s.by_weather[0] && (
                <span>
                  Most frequent: <b className="text-ink">{s.by_weather[0].type}s during {s.by_weather[0].weather_main}</b> ({fmtInt(s.by_weather[0].n)})
                </span>
              )}
            </div>
            <Notice>
              No incident labels exist, so precision and recall are unknown. A drop can be an incident, a closure or a
              sensor failure. The profile is a five-year mean, without trend or annual seasonality.
            </Notice>
          </div>
        )}
      </QueryView>
      <QueryView query={q}>
        {({ data, meta }) =>
          data.length === 0 ? (
            <EmptyState title="No anomalies stored">Run batch scoring and the loader.</EmptyState>
          ) : (
            <>
              <div className="max-h-[420px] overflow-auto">
                <DataTable
                  caption="Detected anomalies"
                  rows={data}
                  columns={[
                    { key: "ts", header: "Hour", render: (a) => fmtTs(a.ts) },
                    { key: "t", header: "Type", render: (a) => (a.anomaly_type === "drop" ? "▼ Drop" : "▲ Spike") },
                    { key: "v", header: "Observed", align: "right", render: (a) => fmtInt(a.traffic_volume) },
                    { key: "e", header: "Usual", align: "right", render: (a) => fmtInt(a.expected_volume) },
                    { key: "z", header: "z", align: "right", render: (a) => fmtSigned(a.z_score, 1) },
                    { key: "w", header: "Weather", render: (a) => a.weather_main ?? "—" },
                    { key: "h", header: "Holiday", render: (a) => a.holiday_name ?? "" },
                  ]}
                />
              </div>
              <div className="mt-2 flex items-center justify-between text-xs text-ink-2">
                <span>
                  {fmtInt(page * limit + 1)}–{fmtInt(page * limit + data.length)} of {fmtInt(meta.total)}
                </span>
                <div className="flex gap-2">
                  <button
                    disabled={page === 0}
                    onClick={() => setPage((p) => p - 1)}
                    className="rounded border border-line px-2 py-0.5 disabled:opacity-40"
                  >
                    Previous
                  </button>
                  <button
                    disabled={(page + 1) * limit >= (meta.total ?? 0)}
                    onClick={() => setPage((p) => p + 1)}
                    className="rounded border border-line px-2 py-0.5 disabled:opacity-40"
                  >
                    Next
                  </button>
                </div>
              </div>
            </>
          )
        }
      </QueryView>
    </Card>
  );
}

export function IntensityPage() {
  const current = useCongestionCurrent();
  const history = useCongestionHistory(TEST_YEAR, 1);

  return (
    <>
      <PageHeader title="Intensity & anomalies" subtitle={LEVEL_DEFINITION} />

      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <QueryView query={current} skeleton="h-28">
          {({ data: c, meta }) => (
            <StatTile
              label="Latest hour"
              value={
                <span className="flex items-center gap-2">
                  <span className="inline-block h-3 w-3 rounded-sm" style={{ background: LEVEL_COLORS[c.level?.level ?? 0] }} aria-hidden="true" />
                  {levelLabel(c.level?.level)}
                </span>
              }
              hint={
                <span className="flex flex-wrap items-center gap-1.5">
                  {fmtInt(c.traffic_volume)} veh/h · {fmtTs(c.observation_ts)} <SourceBadge source={meta.source} />
                </span>
              }
            />
          )}
        </QueryView>
        <QueryView query={history} skeleton="h-28">
          {({ data: d }) => (
            <>
              <StatTile
                label="Classifier accuracy (test)"
                value={fmtPct(d.classifier_test_metrics.accuracy)}
                hint="Random forest predicting the level of hour t from calendar, weather and lags"
              />
              <StatTile label="Macro F1 (test)" value={fmtPct(d.classifier_test_metrics.f1_macro)} hint="Unweighted mean over the 4 levels" />
              <StatTile
                label="Weakest level (F1)"
                value={(() => {
                  const f = d.classifier_test_metrics.f1_par_niveau ?? {};
                  const worst = Object.entries(f).sort((a, b) => a[1] - b[1])[0];
                  return worst ? `${LEVEL_LABELS[BACKEND_LEVEL_NAMES.indexOf(worst[0])] ?? worst[0]} · ${fmtPct(worst[1])}` : "—";
                })()}
                hint="Adjacent levels are the usual confusion"
              />
            </>
          )}
        </QueryView>
      </div>

      <div className="mt-4 grid grid-cols-1 gap-4 lg:grid-cols-5">
        <QueryView query={history} skeleton="h-72">
          {({ data: d }) => (
            <>
              <Card className="lg:col-span-3" title="Intensity level by hour of day" subtitle="Share of test-year hours in each level">
                <div className="mb-2">
                  <LevelKey thresholds={d.thresholds} />
                </div>
                <LevelsByHour d={d} />
              </Card>
              <Card className="lg:col-span-2" title="Classifier confusion matrix (test year)">
                {d.classifier_test_metrics.matrice_confusion ? (
                  <ConfusionMatrix m={d.classifier_test_metrics.matrice_confusion} />
                ) : (
                  <EmptyState title="No classifier metrics" />
                )}
                <p className="mt-3 text-xs text-ink-2">
                  Errors of more than one level are rare. Most confusions are between neighbouring bands, where the volume
                  sits close to a quantile threshold.
                </p>
              </Card>
            </>
          )}
        </QueryView>
      </div>

      <div className="mt-4">
        <Anomalies />
      </div>
    </>
  );
}
