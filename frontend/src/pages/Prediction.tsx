import { type FormEvent, useEffect, useState } from "react";

import { useForecastModels, usePredict } from "../api/hooks";
import type { ForecastModel } from "../api/types";
import { ForecastVsActual } from "../components/ForecastVsActual";
import { Card, ErrorState, Notice, PageHeader, QueryView, Select, SourceBadge, StatTile } from "../components/ui";
import { addDays, fmtInt, fmtPct, fmtTs } from "../lib/format";
import { LEVEL_COLORS, levelFromName, levelLabel } from "../lib/levels";

const TEST_START = "2017-10-01";
const TEST_END = "2018-09-30";

function useElapsed(running: boolean): number {
  const [s, setS] = useState(0);
  useEffect(() => {
    if (!running) return;
    setS(0);
    const id = setInterval(() => setS((x) => x + 1), 1000);
    return () => clearInterval(id);
  }, [running]);
  return s;
}

function OnlineForecast({ models }: { models: ForecastModel[] }) {
  const horizons = models.map((m) => m.horizon_h!).sort((a, b) => a - b);
  const [h, setH] = useState(horizons[0] ?? 1);
  const [origin, setOrigin] = useState("");
  const predict = usePredict();
  const elapsed = useElapsed(predict.isPending);

  const submit = (e: FormEvent) => {
    e.preventDefault();
    // datetime-local gives "YYYY-MM-DDTHH:MM"; forecasts are made from whole hours
    const origin_ts = origin ? `${origin.slice(0, 13)}:00:00` : undefined;
    predict.mutate({ horizon_h: h, origin_ts });
  };

  const r = predict.data?.data;
  const level = levelFromName(r?.predicted_level);

  return (
    <Card
      title="Online forecast"
      subtitle="Runs the production model of the chosen horizon in the API's Spark model server. It uses only observations available at the origin hour."
    >
      <form onSubmit={submit} className="flex flex-wrap items-end gap-3">
        <Select
          label="Horizon"
          value={h}
          options={horizons.map((x) => ({ value: x, label: `+${x} h` }))}
          onChange={setH}
        />
        <label className="flex items-center gap-2 text-xs text-ink-2">
          Origin hour
          <input
            type="datetime-local"
            step={3600}
            min="2012-10-10T00:00"
            max="2018-09-30T23:00"
            value={origin}
            onChange={(e) => setOrigin(e.target.value)}
            className="rounded border border-line bg-surface-2 px-2 py-1 text-sm text-ink [color-scheme:dark]"
          />
        </label>
        <span className="text-xs text-ink-3">Empty = latest stored hour (30 Sep 2018, 23:00)</span>
        <button
          type="submit"
          disabled={predict.isPending}
          className="ml-auto rounded-md bg-series-1 px-3 py-1.5 text-sm font-medium text-white hover:brightness-110 disabled:opacity-60"
        >
          {predict.isPending ? `Forecasting… ${elapsed}s` : "Forecast"}
        </button>
      </form>

      {predict.isPending && elapsed > 5 && (
        <p className="mt-3 text-xs text-ink-2" role="status">
          The first request starts Spark and loads the models (about a minute). Later requests take a few seconds.
        </p>
      )}

      {predict.error && (
        <div className="mt-4">
          {predict.error.unavailable ? (
            <Notice tone="warning">
              <strong>Online forecasting is unavailable.</strong> {predict.error.message}. The API needs Java 17/21 and
              pyspark to run the models, or it was started with <code>ENABLE_MODEL_SERVING=false</code>. Stored backtest
              forecasts below are not affected.
            </Notice>
          ) : (
            <ErrorState error={predict.error} />
          )}
        </div>
      )}

      {r && !predict.isPending && (
        <div className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-3">
          <StatTile
            label={`Forecast for ${fmtTs(r.target_ts)}`}
            value={fmtInt(r.predicted_volume)}
            unit="veh/h"
            hint={<span className="flex items-center gap-1.5">Origin {fmtTs(r.origin_ts)} <SourceBadge source="online" /></span>}
          />
          <StatTile
            label="90 % prediction interval"
            value={`${fmtInt(r.pi_low)} – ${fmtInt(r.pi_high)}`}
            unit="veh/h"
            hint={`Measured coverage on the test year: ${fmtPct(r.interval_coverage_test)}`}
          />
          <StatTile
            label="Relative intensity of the forecast"
            value={
              <span className="flex items-center gap-2">
                {level !== null && (
                  <span className="inline-block h-3 w-3 rounded-sm" style={{ background: LEVEL_COLORS[level] }} aria-hidden="true" />
                )}
                {levelLabel(level)}
              </span>
            }
            hint={`${r.model_name} · ${r.model_family ?? "model"} · trained ${fmtTs(r.model_version.slice(0, 19))} UTC`}
          />
          <div className="sm:col-span-3">
            <Notice>
              Direct forecast: no observation after the origin is used. Weather is the weather observed at the origin,
              because the dataset contains no weather forecasts.
              {r.target_ts > "2018-09-30T23:00:00" &&
                " The target is after the end of the dataset, so no observed value exists to check it against, and its holiday status is assumed to be non-holiday."}
            </Notice>
            {r.notes.length > 0 && (
              <details className="mt-2 text-xs text-ink-3">
                <summary className="cursor-pointer">Notes returned by the API</summary>
                <ul className="mt-1 list-disc pl-5">
                  {r.notes.map((n) => (
                    <li key={n}>{n}</li>
                  ))}
                </ul>
              </details>
            )}
          </div>
        </div>
      )}
    </Card>
  );
}

function Backtest({ models }: { models: ForecastModel[] }) {
  const sorted = [...models].sort((a, b) => (a.horizon_h ?? 0) - (b.horizon_h ?? 0));
  const [name, setName] = useState(sorted[0]?.name ?? "forecast_h1");
  const [start, setStart] = useState("2018-03-12");
  const m = sorted.find((x) => x.name === name);
  const end = addDays(start, 6) > TEST_END ? TEST_END : addDays(start, 6);

  return (
    <Card
      title="Backtest on the held-out test year"
      subtitle="Stored forecasts from the production models for Oct 2017 – Sep 2018. This year was used neither for training nor for model selection."
      actions={
        <div className="flex flex-wrap items-center gap-3">
          <Select
            label="Model"
            value={name}
            options={sorted.map((x) => ({ value: x.name, label: `+${x.horizon_h} h (${x.name})` }))}
            onChange={setName}
          />
          <label className="flex items-center gap-2 text-xs text-ink-2">
            Week starting
            <input
              type="date"
              min={TEST_START}
              max={addDays(TEST_END, -6)}
              value={start}
              onChange={(e) => e.target.value && setStart(e.target.value)}
              className="rounded border border-line bg-surface-2 px-2 py-1 text-sm text-ink [color-scheme:dark]"
            />
          </label>
        </div>
      }
    >
      {m && (
        <dl className="mb-3 flex flex-wrap gap-x-6 gap-y-1 text-xs text-ink-2">
          <div>
            Test RMSE <dd className="inline font-medium text-ink">{fmtInt(m.test_metrics?.rmse)}</dd>
          </div>
          <div>
            MAE <dd className="inline font-medium text-ink">{fmtInt(m.test_metrics?.mae)}</dd>
          </div>
          <div>
            R² <dd className="inline font-medium text-ink">{m.test_metrics?.r2?.toFixed(3) ?? "—"}</dd>
          </div>
          <div>
            90 % interval coverage <dd className="inline font-medium text-ink">{fmtPct(m.interval_coverage_test)}</dd>
          </div>
          <div>
            Family <dd className="inline font-medium text-ink">{m.family ?? "—"}</dd>
          </div>
        </dl>
      )}
      <ForecastVsActual model={name} start={start} end={end} height={300} />
    </Card>
  );
}

export function PredictionPage() {
  const models = useForecastModels();
  return (
    <>
      <PageHeader
        title="Prediction"
        subtitle="Hourly traffic volume forecasts at +1, +3, +6 and +24 hours. Only horizons with a promoted production model are offered."
      />
      <QueryView query={models} skeleton="h-64">
        {({ data }) => {
          const forecast = data.filter((m) => m.horizon_h !== null && m.name.startsWith("forecast_h"));
          return (
            <div className="space-y-4">
              <OnlineForecast models={forecast} />
              <Backtest models={forecast} />
            </div>
          );
        }}
      </QueryView>
    </>
  );
}
