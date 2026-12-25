import { useSystem } from "../api/hooks";
import { Card, DataTable, PageHeader, QueryView, StatusBadge, StatusIcon } from "../components/ui";
import { fmtInstant } from "../lib/format";

const COMPONENT_TEXT: Record<string, string> = {
  api: "API",
  database: "Database",
  data: "Stored data",
  streaming: "Streaming",
  model_serving: "Online model serving",
  model_artifacts: "Model artifacts",
  kafka: "Kafka",
  processing_errors: "Processing errors",
};

export function SystemPage() {
  const q = useSystem();
  return (
    <>
      <PageHeader
        title="System health"
        subtitle="Component status reported by the API, refreshed every 15 seconds. Not configured means the feature is not set up yet, not that it failed."
        actions={q.dataUpdatedAt ? <span className="text-xs text-ink-3">Updated {new Date(q.dataUpdatedAt).toLocaleTimeString()}</span> : null}
      />
      <QueryView query={q}>
        {({ data: s }) => (
          <div className="space-y-4">
            <Card>
              <div className="flex items-center gap-3">
                <span className="text-sm text-ink-2">Overall</span>
                <StatusBadge state={s.status} />
              </div>
            </Card>
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-4">
              {s.components.map((c) => (
                <div key={c.name} className="rounded-lg border border-line bg-surface p-4">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-sm font-medium">{COMPONENT_TEXT[c.name] ?? c.name}</span>
                    <StatusBadge state={c.status} />
                  </div>
                  {c.detail && <p className="mt-2 break-words text-xs text-ink-2">{c.detail}</p>}
                  {c.last_seen && <p className="mt-1 text-[11px] text-ink-3">Last seen {fmtInstant(c.last_seen)}</p>}
                </div>
              ))}
            </div>
            <Card title="Recent events" subtitle="Written by the loader and other jobs (system_events table)">
              {s.last_events.length === 0 ? (
                <p className="text-sm text-ink-2">No events recorded.</p>
              ) : (
                <div className="max-h-96 overflow-auto">
                  <DataTable
                    caption="Recent system events"
                    rows={s.last_events}
                    columns={[
                      { key: "ts", header: "Time", render: (e) => <span className="whitespace-nowrap">{fmtInstant(e.ts)}</span> },
                      { key: "c", header: "Component", render: (e) => e.component },
                      {
                        key: "l",
                        header: "Level",
                        render: (e) => (
                          <span className="inline-flex items-center gap-1.5 text-xs">
                            {e.level === "ERROR" && <StatusIcon state="down" />}
                            {e.level === "WARNING" && <StatusIcon state="degraded" />}
                            {e.level === "ERROR" ? "Error" : e.level === "WARNING" ? "Warning" : "Info"}
                          </span>
                        ),
                      },
                      { key: "e", header: "Event", render: (e) => e.event },
                      {
                        key: "d",
                        header: "Details",
                        render: (e) => {
                          const text = e.details ? JSON.stringify(e.details) : "";
                          return (
                            <code className="block max-w-xl truncate text-[11px] text-ink-2" title={text}>
                              {text}
                            </code>
                          );
                        },
                      },
                    ]}
                  />
                </div>
              )}
            </Card>
          </div>
        )}
      </QueryView>
    </>
  );
}
