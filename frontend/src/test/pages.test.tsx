/** Pages must show honest states: unavailable features say so, and nothing is invented. */
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { AssistantPage } from "../pages/Assistant";
import { LivePage } from "../pages/Live";
import { PredictionPage } from "../pages/Prediction";
import { SystemPage } from "../pages/System";

function wrap(ui: ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <MemoryRouter>{ui}</MemoryRouter>
    </QueryClientProvider>,
  );
}

const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
const meta = { source: null, data_as_of: null, notice: null, total: null, limit: null, offset: null };

/** Routes fetch calls by path; unknown paths answer 404 like the API. */
function stubApi(routes: Record<string, (init?: RequestInit) => Response>) {
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input).split("?")[0];
      const h = routes[path];
      return h ? h(init) : json({ error: { code: "not_found", message: "Not Found" } }, 404);
    }),
  );
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("AssistantPage", () => {
  it("reports the assistant as unavailable when the endpoint does not exist", async () => {
    stubApi({});
    wrap(<AssistantPage />);
    expect(await screen.findByText(/no assistant endpoint yet/i)).toBeInTheDocument();
    expect(screen.getByRole("textbox", { name: /assistant unavailable/i })).toBeDisabled();
  });
});

describe("PredictionPage", () => {
  const model = {
    name: "forecast_h1", version: "v1", horizon_h: 1, family: "RandomForest", status: "production",
    trained_at: null, test_metrics: { rmse: 235.9, mae: 152.5, r2: 0.986 }, validation_metrics: { rmse: 230.1 },
    interval_coverage_test: 0.8994, servable: false,
  };

  it("explains a 503 from the model server instead of failing silently", async () => {
    stubApi({
      "/api/v1/predictions/models": () => json({ data: [model], meta }),
      "/api/v1/predictions": () => json({ data: [], meta: { ...meta, total: 0 } }),
      "/api/v1/predictions/predict": () =>
        json({ error: { code: "service_unavailable", message: "model serving disabled" } }, 503),
    });
    wrap(<PredictionPage />);
    fireEvent.click(await screen.findByRole("button", { name: "Forecast" }));
    expect(await screen.findByText(/online forecasting is unavailable/i)).toBeInTheDocument();
    expect(screen.getByText(/no stored forecasts for this period/i)).toBeInTheDocument();
  });

  it("only offers horizons that have a production model", async () => {
    stubApi({
      "/api/v1/predictions/models": () => json({ data: [model, { ...model, name: "forecast_h24", horizon_h: 24 }], meta }),
      "/api/v1/predictions": () => json({ data: [], meta }),
    });
    wrap(<PredictionPage />);
    const select = await screen.findByLabelText("Horizon");
    const options = Array.from((select as HTMLSelectElement).options).map((o) => o.textContent);
    expect(options).toEqual(["+1 h", "+24 h"]);
  });
});

describe("SystemPage", () => {
  it("shows an error state when the API is unreachable", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new TypeError("Failed to fetch"))));
    wrap(<SystemPage />);
    expect(await screen.findByText("API not reachable")).toBeInTheDocument();
  });
});

describe("LivePage", () => {
  class FakeSocket {
    static last: FakeSocket;
    onopen?: () => void;
    onmessage?: (e: { data: string }) => void;
    onclose?: () => void;
    onerror?: () => void;
    constructor(public url: string) {
      FakeSocket.last = this;
      setTimeout(() => this.onopen?.(), 0);
    }
    close() {}
  }

  it("stays empty and says why when no streaming job writes data", async () => {
    vi.stubGlobal("WebSocket", FakeSocket);
    wrap(<LivePage />);
    await waitFor(() => expect(FakeSocket.last).toBeDefined());
    FakeSocket.last.onmessage?.({
      data: JSON.stringify({ type: "status", live: false, mode: null, events_sent: 0, server_time: "2026-01-01T00:00:00Z", detail: "no_live_source: x" }),
    });
    expect(await screen.findByText("No live source is writing data")).toBeInTheDocument();
    expect(FakeSocket.last.url).toMatch(/^ws:\/\/.*\/api\/v1\/live$/);
  });

  it("labels replayed historical data as a replay", async () => {
    vi.stubGlobal("WebSocket", FakeSocket);
    wrap(<LivePage />);
    await waitFor(() => expect(FakeSocket.last).toBeDefined());
    FakeSocket.last.onmessage?.({
      data: JSON.stringify({
        type: "observation", source: "stream_replay", ingested_at: "2026-01-01T00:00:00Z", ingest_age_s: 1.2,
        data: { ts: "2018-03-14T08:00:00", traffic_volume: 6100, level: 3, temp_c: 1, rain_1h: 0, snow_1h: 0, clouds_all: 1,
          weather_main: "Clear", weather_description: "sky is clear", is_holiday: false, holiday_name: null, source: "stream_replay" },
      }),
    });
    expect(await screen.findByText(/replay of historical data\./i)).toBeInTheDocument();
    expect(screen.getAllByText("Replay of historical data").length).toBeGreaterThan(0);
  });
});
