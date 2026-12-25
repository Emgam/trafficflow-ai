import { ApiError } from "../api/client";
import { useAssistantStatus } from "../api/hooks";
import { Card, ErrorState, Loading, PageHeader, StatusBadge } from "../components/ui";

/** The AI traffic analyst (Phase 8) answers questions through read-only, validated API tools.
 *  Until the backend exposes it, this page reports it as unavailable and never fabricates answers. */
export function AssistantPage() {
  const status = useAssistantStatus();
  const err = status.error instanceof ApiError ? status.error : null;
  const notBuilt = err?.status === 404;
  const noProvider = err?.status === 503 || status.data?.data.available === false;

  return (
    <>
      <PageHeader
        title="AI assistant"
        subtitle="Questions about traffic, forecasts and anomalies, answered from the platform's own data through read-only tools. It cannot run arbitrary SQL."
      />
      <Card>
        {status.isLoading ? (
          <Loading className="h-24" />
        ) : notBuilt || noProvider ? (
          <div className="space-y-3">
            <StatusBadge state="not_configured" />
            <p className="text-sm">
              {notBuilt
                ? "The assistant is not available in this version: the API has no assistant endpoint yet (planned for Phase 8)."
                : `No language model provider is configured${status.data?.data.detail ? `: ${status.data.data.detail}` : ""}.`}
            </p>
            <p className="text-sm text-ink-2">
              The rest of the dashboard works without it. Once enabled, it will use a configurable provider (a local model
              is an option) and only the API's read-only endpoints.
            </p>
            <div aria-disabled="true" className="mt-4 flex gap-2 opacity-50">
              <input
                disabled
                placeholder="Ask about traffic patterns, forecasts or anomalies…"
                className="flex-1 rounded-md border border-line bg-surface-2 px-3 py-2 text-sm"
                aria-label="Question (assistant unavailable)"
              />
              <button disabled className="rounded-md bg-series-1 px-3 py-2 text-sm text-white">
                Ask
              </button>
            </div>
          </div>
        ) : err ? (
          <ErrorState error={err} onRetry={() => status.refetch()} />
        ) : (
          <p className="text-sm text-ink-2">Assistant available ({status.data?.data.provider}). The chat interface is added with Phase 8.</p>
        )}
      </Card>
    </>
  );
}
