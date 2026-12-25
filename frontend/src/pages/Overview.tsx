import { Link } from "react-router-dom";

import { useAnomalyStatistics, useCurrentTraffic, useForecastModels, useSystem, useTrafficStatistics } from "../api/hooks";
import { ForecastVsActual } from "../components/ForecastVsActual";
import { Card, PageHeader, QueryView, SourceBadge, StatTile, StatusBadge } from "../components/ui";
import { addDays, fmt1, fmtInt, fmtPct, fmtSigned, fmtTs, hourLabel, parseNaive } from "../lib/format";
import { LEVEL_COLORS, LEVEL_DEFINITION, levelLabel } from "../lib/levels";

export function OverviewPage() {
  const current = useCurrentTraffic();
  const stats = useTrafficStatistics();
  const models = useForecastModels();
  const anomalies = useAnomalyStatistics();
  const system = useSystem();

  const latestDate = current.data ? parseNaive(current.data.data.observation.ts).date : undefined;

  return (
    <>
      <PageHeader
        title="Overview"
        subtitle="Latest stored hour of the I-94 westbound counter, its relative intensity, and how the production forecast models performed on the held-out test year."
      />

      <QueryView query={current} skeleton="h-28">
        {({ data: c, meta }) => (
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
            <StatTile
              label="Latest observation"
              value={fmtInt(c.observation.traffic_volume)}
              unit="veh/h"
              hint={
                <span className="flex flex-wrap items-center gap-1.5">
                  {fmtTs(c.observation.ts)} <SourceBadge source={meta.source} />
                </span>
              }
            />
            <StatTile
              label="Relative intensity"
              value={
                <span className="flex items-center gap-2">
                  <span
                    className="inline-block h-3 w-3 rounded-sm"
                    style={{ background: LEVEL_COLORS[c.level?.level ?? 0] }}
                    aria-hidden="true"
                  />
                  {levelLabel(c.level?.level)}
                </span>
              }
              hint={<span title={LEVEL_DEFINITION}>Volume quantile band, not measured congestion ⓘ</span>}
            />
            <StatTile
              label="Usual for this hour"
              value={fmtInt(c.usual_volume)}
              unit="veh/h"
              hint={`Same weekday, hour and holiday status in training data · z = ${fmtSigned(c.z_score)}`}
            />
            <StatTile
              label="Previous 24 h average"
              value={fmtInt(c.previous_24h_avg)}
              unit="veh/h"
              hint={
                c.observation.weather_description
                  ? `Weather: ${c.observation.weather_description}, ${fmt1(c.observation.temp_c)} °C`
                  : undefined
              }
            />
          </div>
        )}
      </QueryView>

      <div className="mt-4 grid grid-cols-1 gap-4 lg:grid-cols-3">
        <Card
          className="lg:col-span-2"
          title="Last 7 days: observed volume and 1-hour-ahead forecast"
          subtitle="forecast_h1 backtest on the test year: each forecast uses only data available one hour earlier. The band is the 90 % split-conformal interval."
        >
          {latestDate ? (
            <ForecastVsActual model="forecast_h1" start={addDays(latestDate, -6)} end={latestDate} height={260} />
          ) : (
            <QueryView query={current}>{() => null}</QueryView>
          )}
        </Card>

        <Card title="Forecast models (test year)" subtitle="Production model per horizon">
          <QueryView query={models}>
            {({ data }) => (
              <table className="w-full text-sm">
                <thead>
                  <tr className="text-left text-xs text-ink-2">
                    <th scope="col" className="pb-1 font-medium">Horizon</th>
                    <th scope="col" className="pb-1 text-right font-medium">RMSE</th>
                    <th scope="col" className="pb-1 text-right font-medium">MAE</th>
                    <th scope="col" className="pb-1 text-right font-medium">90 % cover</th>
                  </tr>
                </thead>
                <tbody>
                  {data
                    .filter((m) => m.horizon_h !== null && m.name.startsWith("forecast_h"))
                    .sort((a, b) => (a.horizon_h ?? 0) - (b.horizon_h ?? 0))
                    .map((m) => (
                      <tr key={m.name} className="border-t border-line/60">
                        <td className="py-1.5">+{m.horizon_h} h</td>
                        <td className="py-1.5 text-right tabular-nums">{fmtInt(m.test_metrics?.rmse)}</td>
                        <td className="py-1.5 text-right tabular-nums">{fmtInt(m.test_metrics?.mae)}</td>
                        <td className="py-1.5 text-right tabular-nums">{fmtPct(m.interval_coverage_test)}</td>
                      </tr>
                    ))}
                </tbody>
              </table>
            )}
          </QueryView>
          <Link to="/models" className="mt-3 inline-block text-xs text-series-1 hover:underline">
            Model details →
          </Link>
        </Card>
      </div>

      <div className="mt-4 grid grid-cols-1 gap-4 lg:grid-cols-3">
        <Card title="Dataset" subtitle="Hours stored in the database">
          <QueryView query={stats} skeleton="h-24">
            {({ data: s }) => (
              <dl className="grid grid-cols-2 gap-y-2 text-sm">
                <dt className="text-ink-2">Hours</dt>
                <dd className="text-right tabular-nums">{fmtInt(s.overall.n)}</dd>
                <dt className="text-ink-2">Mean volume</dt>
                <dd className="text-right tabular-nums">{fmtInt(s.overall.mean)} veh/h</dd>
                <dt className="text-ink-2">Weekday peak hour</dt>
                <dd className="text-right tabular-nums">
                  {s.peak_hour_weekday !== null ? hourLabel(s.peak_hour_weekday) : "—"}
                </dd>
                <dt className="text-ink-2">Period</dt>
                <dd className="text-right text-xs">
                  {s.start ? parseNaive(s.start).date : "—"} → {s.end ? parseNaive(s.end).date : "—"}
                </dd>
              </dl>
            )}
          </QueryView>
        </Card>

        <Card title="Anomalies (test year)" subtitle="|z| above threshold vs the usual weekday/hour profile">
          <QueryView query={anomalies} skeleton="h-24">
            {({ data: a }) => (
              <div className="text-sm">
                <div className="text-2xl font-semibold">{fmtInt(a.total)}</div>
                <div className="mt-1 text-ink-2">
                  {a.by_type.map((t) => `${fmtInt(t.n)} ${t.type === "drop" ? "drops" : "spikes"}`).join(" · ")}
                </div>
                <Link to="/intensity" className="mt-3 inline-block text-xs text-series-1 hover:underline">
                  Review anomalies →
                </Link>
              </div>
            )}
          </QueryView>
        </Card>

        <Card title="System" subtitle="Refreshed every 15 s">
          <QueryView query={system} skeleton="h-24">
            {({ data: s }) => (
              <ul className="space-y-1.5 text-sm">
                {s.components
                  .filter((c) => ["database", "data", "model_serving", "streaming"].includes(c.name))
                  .map((c) => (
                    <li key={c.name} className="flex items-center justify-between gap-2">
                      <span className="text-ink-2">{c.name.replace("_", " ")}</span>
                      <StatusBadge state={c.status} />
                    </li>
                  ))}
              </ul>
            )}
          </QueryView>
          <Link to="/system" className="mt-3 inline-block text-xs text-series-1 hover:underline">
            All components →
          </Link>
        </Card>
      </div>
    </>
  );
}
