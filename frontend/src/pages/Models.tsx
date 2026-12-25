import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { useDrift, useForecastModels, useModels } from "../api/hooks";
import type { ForecastModel, ModelInfo } from "../api/types";
import { AXIS, ChartTooltip, GRID, Legend, SERIES } from "../components/charts";
import { Card, ChartOrTable, DataTable, Notice, PageHeader, QueryView, StatusBadge } from "../components/ui";
import { fmtInt, fmtPct, fmtTs } from "../lib/format";

function ErrorByHorizon({ models }: { models: ForecastModel[] }) {
  const rows = models
    .filter((m) => m.name.startsWith("forecast_h"))
    .sort((a, b) => (a.horizon_h ?? 0) - (b.horizon_h ?? 0))
    .map((m) => ({ h: `+${m.horizon_h} h`, validation: m.validation_metrics?.rmse ?? null, test: m.test_metrics?.rmse ?? null }));
  return (
    <ChartOrTable
      label="RMSE by horizon"
      chart={
        <>
          <Legend
            items={[
              { label: "Validation (Apr–Sep 2017)", color: SERIES[1] },
              { label: "Test (Oct 2017 – Sep 2018)", color: SERIES[2] },
            ]}
          />
          <ResponsiveContainer width="100%" height={220}>
            <BarChart data={rows} margin={{ top: 4, right: 8, bottom: 0, left: 0 }} barGap={2} barCategoryGap="30%">
              <CartesianGrid {...GRID} />
              <XAxis dataKey="h" {...AXIS} />
              <YAxis {...AXIS} width={44} tickFormatter={(v: number) => fmtInt(v)} />
              <Tooltip cursor={{ fill: "var(--color-surface-2)" }} content={<ChartTooltip valueFormatter={(v) => `RMSE ${fmtInt(Number(v))}`} />} />
              <Bar dataKey="validation" name="Validation" fill={SERIES[1]} radius={[4, 4, 0, 0]} isAnimationActive={false} />
              <Bar dataKey="test" name="Test" fill={SERIES[2]} radius={[4, 4, 0, 0]} isAnimationActive={false} />
            </BarChart>
          </ResponsiveContainer>
        </>
      }
      table={
        <DataTable
          caption="RMSE by horizon"
          rows={rows}
          columns={[
            { key: "h", header: "Horizon", render: (r) => r.h },
            { key: "v", header: "Validation RMSE", align: "right", render: (r) => fmtInt(r.validation) },
            { key: "t", header: "Test RMSE", align: "right", render: (r) => fmtInt(r.test) },
          ]}
        />
      }
    />
  );
}

function metric(m: ModelInfo, split: "test" | "validation", key: string): unknown {
  return (m.metrics[split] as Record<string, unknown> | undefined)?.[key];
}

function ModelCard({ m }: { m: ModelInfo }) {
  const isClf = m.task?.startsWith("classification");
  const promoted = m.promotion?.promote;
  return (
    <div className="rounded-lg border border-line bg-surface p-4">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div>
          <div className="font-medium">{m.name}</div>
          <div className="text-xs text-ink-2">
            {m.family ?? (isClf ? "RandomForest classifier" : "—")}
            {m.horizon_h !== null && ` · +${m.horizon_h} h`}
          </div>
        </div>
        <span className="rounded border border-line px-1.5 py-0.5 text-[11px] text-ink-2" title={m.status}>
          {m.status.startsWith("production") ? (isClf ? "production (not gated)" : "production") : m.status}
        </span>
      </div>
      <dl className="mt-3 grid grid-cols-3 gap-2 text-xs">
        {isClf ? (
          <>
            <div>
              <dt className="text-ink-2">Accuracy</dt>
              <dd className="tabular-nums">{fmtPct(metric(m, "test", "accuracy") as number)}</dd>
            </div>
            <div>
              <dt className="text-ink-2">Macro F1</dt>
              <dd className="tabular-nums">{fmtPct(metric(m, "test", "f1_macro") as number)}</dd>
            </div>
            <div>
              <dt className="text-ink-2">Split</dt>
              <dd>test</dd>
            </div>
          </>
        ) : (
          <>
            <div>
              <dt className="text-ink-2">Test RMSE</dt>
              <dd className="tabular-nums">{fmtInt(metric(m, "test", "rmse") as number)}</dd>
            </div>
            <div>
              <dt className="text-ink-2">Val. RMSE</dt>
              <dd className="tabular-nums">{fmtInt(metric(m, "validation", "rmse") as number)}</dd>
            </div>
            <div>
              <dt className="text-ink-2">Test R²</dt>
              <dd className="tabular-nums">{(metric(m, "test", "r2") as number | undefined)?.toFixed(3) ?? "—"}</dd>
            </div>
          </>
        )}
      </dl>
      <div className="mt-3 space-y-0.5 text-[11px] text-ink-3">
        <div>Trained {m.trained_at ? fmtTs(m.trained_at.slice(0, 19)) + " UTC" : "—"}</div>
        <div title={m.git_revision ?? undefined}>Code {m.git_revision ? m.git_revision.slice(0, 10) + (m.git_revision.endsWith("-dirty") ? " (uncommitted changes)" : "") : "—"}</div>
        <div title={m.dataset_sha256 ?? undefined}>Dataset SHA-256 {m.dataset_sha256?.slice(0, 12) ?? "—"}…</div>
      </div>
      {m.promotion?.reasons && (
        <details className="mt-3 text-xs">
          <summary className="cursor-pointer text-ink-2">
            Promotion gate: <span className="text-ink">{promoted ? "passed" : "rejected"}</span>
          </summary>
          <ul className="mt-1 list-disc space-y-0.5 pl-5 text-ink-2">
            {m.promotion.reasons.map((r) => (
              <li key={r}>{r}</li>
            ))}
          </ul>
        </details>
      )}
      {!m.promotion && !isClf && <p className="mt-3 text-xs text-ink-3">No promotion record.</p>}
      {isClf && <p className="mt-3 text-xs text-ink-3">Not gated yet: needs a validation split and an F1 policy (Phase 7).</p>}
    </div>
  );
}

export function ModelsPage() {
  const models = useModels();
  const catalogue = useForecastModels();
  const drift = useDrift();
  return (
    <>
      <PageHeader
        title="Model monitoring"
        subtitle="Production models, their provenance and the promotion decisions recorded in their model cards. A model replaces production only if it beats the best naive baseline by at least 5 % on validation and does not regress."
      />
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <Card className="lg:col-span-2" title="Forecast error by horizon" subtitle="Validation chose the model; test is reported once">
          <QueryView query={catalogue}>{({ data }) => <ErrorByHorizon models={data} />}</QueryView>
        </Card>
        <Card title="Data drift">
          <QueryView query={drift} skeleton="h-24">
            {({ data: d }) =>
              d.status === "not_computed" ? (
                <div className="space-y-2 text-sm">
                  <StatusBadge state="not_configured" />
                  <p className="text-ink-2">
                    No drift report has been computed yet. Drift monitoring with Evidently arrives in Phase 7, so no drift
                    score is shown.
                  </p>
                </div>
              ) : (
                <pre className="overflow-auto text-xs">{JSON.stringify(d.report, null, 2)}</pre>
              )
            }
          </QueryView>
          <QueryView query={catalogue} skeleton="h-12">
            {({ data }) => {
              const f = data.filter((m) => m.name.startsWith("forecast_h") && m.interval_coverage_test !== null)
                .sort((a, b) => (a.horizon_h ?? 0) - (b.horizon_h ?? 0));
              if (f.length < 2) return null;
              return (
                <div className="mt-4">
                  <Notice>
                    90 % interval coverage measured on the test year:{" "}
                    {f.map((m) => `+${m.horizon_h} h ${fmtPct(m.interval_coverage_test)}`).join(", ")}. Below 90 %, the
                    validation residuals used for calibration underestimate test errors.
                  </Notice>
                </div>
              );
            }}
          </QueryView>
        </Card>
      </div>
      <h2 className="mb-3 mt-6 text-sm font-medium">Model registry</h2>
      <QueryView query={models}>
        {({ data }) => (
          <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">
            {[...data]
              .sort((a, b) => (a.horizon_h ?? 99) - (b.horizon_h ?? 99) || a.name.localeCompare(b.name))
              .map((m) => (
                <ModelCard key={`${m.name}-${m.version}`} m={m} />
              ))}
          </div>
        )}
      </QueryView>
    </>
  );
}
