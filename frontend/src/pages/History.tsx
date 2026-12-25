import { useState } from "react";
import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { type DateRange, useHourly, usePatterns, useWeather } from "../api/hooks";
import type { DayType, HourlyAnalytics, TrafficPatterns, WeatherAnalytics } from "../api/types";
import { AXIS, ChartTooltip, GRID, Legend, RampLegend, SERIES, rampColor } from "../components/charts";
import { Card, ChartOrTable, DataTable, PageHeader, QueryView, Select } from "../components/ui";
import { DOW_LABELS, fmtInt, hourLabel, monthLabel } from "../lib/format";

const PERIODS: { value: string; label: string; range: DateRange }[] = [
  { value: "all", label: "All data (Oct 2012 – Sep 2018)", range: {} },
  { value: "train", label: "Training period (to Sep 2017)", range: { end: "2017-09-30" } },
  { value: "test", label: "Test year (Oct 2017 – Sep 2018)", range: { start: "2017-10-01", end: "2018-09-30" } },
  ...[2013, 2014, 2015, 2016, 2017, 2018].map((y) => ({
    value: String(y),
    label: String(y),
    range: { start: `${y}-01-01`, end: `${y}-12-31` },
  })),
];

const DAY_TYPES: { key: DayType; label: string; color: string }[] = [
  { key: "weekday", label: "Weekday", color: SERIES[1] },
  { key: "weekend", label: "Weekend", color: SERIES[2] },
  { key: "holiday", label: "Public holiday", color: SERIES[3] },
];

function HourlyProfile({ d }: { d: HourlyAnalytics }) {
  const rows = Array.from({ length: 24 }, (_, hour) => {
    const r: Record<string, number | null> = { hour };
    for (const t of DAY_TYPES) r[t.key] = d.hourly_profile.find((x) => x.hour === hour && x.day_type === t.key)?.avg_volume ?? null;
    return r;
  });
  return (
    <ChartOrTable
      label="Hourly profile"
      chart={
        <>
          <Legend items={DAY_TYPES.map((t) => ({ label: t.label, color: t.color }))} />
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={rows} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
              <CartesianGrid {...GRID} />
              <XAxis dataKey="hour" {...AXIS} tickFormatter={(h: number) => String(h).padStart(2, "0")} interval={2} />
              <YAxis {...AXIS} width={48} tickFormatter={(v: number) => fmtInt(v)} />
              <Tooltip
                cursor={{ stroke: "var(--color-ink-3)" }}
                content={<ChartTooltip labelFormatter={(l) => hourLabel(Number(l))} valueFormatter={(v) => `${fmtInt(Number(v))} veh/h`} />}
              />
              {DAY_TYPES.map((t) => (
                <Line key={t.key} dataKey={t.key} name={t.label} stroke={t.color} strokeWidth={2} dot={false} isAnimationActive={false} />
              ))}
            </LineChart>
          </ResponsiveContainer>
        </>
      }
      table={
        <DataTable
          caption="Average volume by hour and day type"
          rows={rows}
          columns={[
            { key: "h", header: "Hour", render: (r) => hourLabel(Number(r.hour)) },
            ...DAY_TYPES.map((t) => ({ key: t.key, header: t.label, align: "right" as const, render: (r: Record<string, number | null>) => fmtInt(r[t.key]) })),
          ]}
        />
      }
    />
  );
}

function Heatmap({ d }: { d: TrafficPatterns }) {
  const vals = d.heatmap_dow_hour.map((c) => c.avg_volume);
  const min = Math.min(...vals);
  const max = Math.max(...vals);
  // Display Monday first; the API uses 1 = Sunday ... 7 = Saturday
  const order = [2, 3, 4, 5, 6, 7, 1];
  const [hover, setHover] = useState<{ dow: number; hour: number; v: number } | null>(null);
  return (
    <div>
      <div className="overflow-x-auto">
        <div className="grid min-w-[560px] gap-[2px]" style={{ gridTemplateColumns: "36px repeat(24, minmax(0, 1fr))" }} role="img" aria-label="Average volume by weekday and hour; use the table view for values">
          <div />
          {Array.from({ length: 24 }, (_, h) => (
            <div key={h} className="text-center text-[10px] text-ink-3">
              {h % 3 === 0 ? String(h).padStart(2, "0") : ""}
            </div>
          ))}
          {order.map((dow) => (
            <div key={dow} className="contents">
              <div className="pr-1 text-right text-[11px] leading-6 text-ink-2">{DOW_LABELS[dow - 1]}</div>
              {Array.from({ length: 24 }, (_, hour) => {
                const v = d.heatmap_dow_hour.find((c) => c.dayofweek === dow && c.hour === hour)?.avg_volume ?? 0;
                return (
                  <div
                    key={hour}
                    className="h-6 rounded-[2px] outline-offset-1 hover:outline hover:outline-2 hover:outline-ink"
                    style={{ background: rampColor(v, min, max) }}
                    onMouseEnter={() => setHover({ dow, hour, v })}
                    onMouseLeave={() => setHover(null)}
                  />
                );
              })}
            </div>
          ))}
        </div>
      </div>
      <div className="mt-2 flex flex-wrap items-center justify-between gap-2">
        <RampLegend min={min} max={max} unit="veh/h" />
        <div className="text-xs text-ink-2" aria-live="polite">
          {hover ? (
            <>
              {DOW_LABELS[hover.dow - 1]} {hourLabel(hover.hour)}: <b className="text-ink">{fmtInt(hover.v)} veh/h</b>
            </>
          ) : (
            "Hover a cell for its value"
          )}
        </div>
      </div>
    </div>
  );
}

function Monthly({ d }: { d: TrafficPatterns }) {
  const rows = d.monthly.map((m) => ({ ...m, label: monthLabel(m.year, m.month) }));
  return (
    <ChartOrTable
      label="Monthly average"
      chart={
        <ResponsiveContainer width="100%" height={220}>
          <LineChart data={rows} margin={{ top: 4, right: 8, bottom: 0, left: 0 }}>
            <CartesianGrid {...GRID} />
            <XAxis dataKey="label" {...AXIS} minTickGap={24} />
            <YAxis {...AXIS} width={48} tickFormatter={(v: number) => fmtInt(v)} domain={["auto", "auto"]} />
            <Tooltip
              cursor={{ stroke: "var(--color-ink-3)" }}
              content={
                <ChartTooltip
                  valueFormatter={(v) => `${fmtInt(Number(v))} veh/h`}
                  extra={(p) => `${fmtInt(Number(p.hours))} hours observed`}
                />
              }
            />
            <Line dataKey="avg_volume" name="Average volume" stroke={SERIES[1]} strokeWidth={2} dot={{ r: 2 }} activeDot={{ r: 4 }} isAnimationActive={false} />
          </LineChart>
        </ResponsiveContainer>
      }
      table={
        <DataTable
          caption="Monthly average volume"
          rows={rows}
          columns={[
            { key: "m", header: "Month", render: (r) => r.label },
            { key: "v", header: "Average (veh/h)", align: "right", render: (r) => fmtInt(r.avg_volume) },
            { key: "n", header: "Hours", align: "right", render: (r) => fmtInt(r.hours) },
          ]}
        />
      }
    />
  );
}

function HBar({ rows, label }: { rows: { name: string; avg_volume: number; hours: number }[]; label: string }) {
  return (
    <ChartOrTable
      label={label}
      chart={
        <ResponsiveContainer width="100%" height={Math.max(140, rows.length * 26)}>
          <BarChart data={rows} layout="vertical" margin={{ top: 0, right: 16, bottom: 0, left: 0 }} barCategoryGap={4}>
            <CartesianGrid {...GRID} horizontal={false} vertical />
            <XAxis type="number" {...AXIS} tickFormatter={(v: number) => fmtInt(v)} />
            <YAxis type="category" dataKey="name" {...AXIS} width={96} />
            <Tooltip
              cursor={{ fill: "var(--color-surface-2)" }}
              content={<ChartTooltip valueFormatter={(v) => `${fmtInt(Number(v))} veh/h`} extra={(p) => `${fmtInt(Number(p.hours))} hours`} />}
            />
            <Bar dataKey="avg_volume" name="Average volume" fill={SERIES[1]} radius={[0, 4, 4, 0]} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      }
      table={
        <DataTable
          caption={label}
          rows={rows}
          columns={[
            { key: "n", header: "Category", render: (r) => r.name },
            { key: "v", header: "Average (veh/h)", align: "right", render: (r) => fmtInt(r.avg_volume) },
            { key: "h", header: "Hours", align: "right", render: (r) => fmtInt(r.hours) },
          ]}
        />
      }
    />
  );
}

function Weather({ d }: { d: WeatherAnalytics }) {
  return (
    <div className="grid grid-cols-1 gap-6 md:grid-cols-2">
      <div>
        <h3 className="mb-2 text-xs font-medium text-ink-2">By weather condition</h3>
        <HBar label="Average volume by weather condition" rows={[...d.by_condition].sort((a, b) => b.avg_volume - a.avg_volume).map((c) => ({ ...c, name: c.weather_main }))} />
      </div>
      <div>
        <h3 className="mb-2 text-xs font-medium text-ink-2">By temperature (°C)</h3>
        <HBar label="Average volume by temperature band" rows={d.by_temperature.map((t) => ({ ...t, name: `${t.temp_from_c} to ${t.temp_to_c}` }))} />
      </div>
    </div>
  );
}

function Distribution({ d }: { d: TrafficPatterns }) {
  const rows = d.distribution.map((b) => ({ ...b, label: `${fmtInt(b.from)}–${fmtInt(b.to)}` }));
  return (
    <ChartOrTable
      label="Volume distribution"
      chart={
        <ResponsiveContainer width="100%" height={200}>
          <BarChart data={rows} margin={{ top: 4, right: 8, bottom: 0, left: 0 }} barCategoryGap={2}>
            <CartesianGrid {...GRID} />
            <XAxis dataKey="from" {...AXIS} tickFormatter={(v: number) => fmtInt(v)} minTickGap={20} />
            <YAxis {...AXIS} width={44} tickFormatter={(v: number) => fmtInt(v)} />
            <Tooltip
              cursor={{ fill: "var(--color-surface-2)" }}
              content={<ChartTooltip labelFormatter={(_, p) => `${p?.label as string} veh/h`} valueFormatter={(v) => `${fmtInt(Number(v))} hours`} />}
            />
            <Bar dataKey="hours" name="Hours" fill={SERIES[1]} radius={[4, 4, 0, 0]} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      }
      table={
        <DataTable
          caption="Distribution of hourly volumes"
          rows={rows}
          columns={[
            { key: "b", header: "Volume (veh/h)", render: (r) => r.label },
            { key: "h", header: "Hours", align: "right", render: (r) => fmtInt(r.hours) },
          ]}
        />
      }
    />
  );
}

export function HistoryPage() {
  const [period, setPeriod] = useState("all");
  const range = PERIODS.find((p) => p.value === period)!.range;
  const hourly = useHourly(range);
  const patterns = usePatterns(range);
  const weather = useWeather(range);

  return (
    <>
      <PageHeader
        title="Historical analytics"
        subtitle="Patterns in the six years of hourly counts. Weather comparisons are correlations, not causal effects."
        actions={<Select label="Period" value={period} options={PERIODS.map((p) => ({ value: p.value, label: p.label }))} onChange={setPeriod} />}
      />
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <Card title="Average volume by hour of day">
          <QueryView query={hourly}>{({ data }) => <HourlyProfile d={data} />}</QueryView>
        </Card>
        <Card title="Average volume by weekday and hour">
          <QueryView query={patterns}>{({ data }) => <Heatmap d={data} />}</QueryView>
        </Card>
        <Card title="Monthly average volume" subtitle="Months with partial coverage have fewer observed hours (see table)">
          <QueryView query={patterns}>{({ data }) => <Monthly d={data} />}</QueryView>
        </Card>
        <Card title="Distribution of hourly volumes" subtitle="Two modes: night-time hours and daytime traffic">
          <QueryView query={patterns}>{({ data }) => <Distribution d={data} />}</QueryView>
        </Card>
        <Card
          className="lg:col-span-2"
          title="Weather and temperature"
          subtitle="Weekdays 06:00–19:59 only, so that the time of day does not drive the comparison. Correlation, not causation."
        >
          <QueryView query={weather}>{({ data }) => <Weather d={data} />}</QueryView>
        </Card>
      </div>
    </>
  );
}
