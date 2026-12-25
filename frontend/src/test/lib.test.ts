import { afterEach, describe, expect, it, vi } from "vitest";

import { ApiError, apiGet, buildUrl } from "../api/client";
import { toPoints } from "../components/ForecastVsActual";
import { addDays, dowLabel, fmtInt, fmtPct, fmtTs, parseNaive } from "../lib/format";
import { levelFromName, levelLabel, levelOf, thresholdText } from "../lib/levels";

describe("format", () => {
  it("never shifts naive timestamps to the browser time zone", () => {
    expect(parseNaive("2018-09-30T23:00:00")).toEqual({ date: "2018-09-30", time: "23:00", hour: 23 });
    expect(fmtTs("2018-09-30T23:00:00")).toBe("30 Sep 2018, 23:00");
  });

  it("formats missing values as a dash", () => {
    expect(fmtInt(null)).toBe("—");
    expect(fmtPct(undefined)).toBe("—");
    expect(fmtPct(0.8994)).toBe("89.9 %");
  });

  it("uses the API's day-of-week convention (1 = Sunday)", () => {
    expect(dowLabel(1)).toBe("Sun");
    expect(dowLabel(7)).toBe("Sat");
  });

  it("does calendar arithmetic across month ends", () => {
    expect(addDays("2018-02-26", 6)).toBe("2018-03-04");
    expect(addDays("2018-03-01", -1)).toBe("2018-02-28");
  });
});

describe("levels", () => {
  const t = [3397, 4943, 5830];

  it("matches trafficflow.levels.level_of boundaries (bisect_right)", () => {
    expect(levelOf(3396, t)).toBe(0);
    expect(levelOf(3397, t)).toBe(1);
    expect(levelOf(5830, t)).toBe(3);
  });

  it("labels levels as intensity, not congestion", () => {
    expect(levelLabel(3)).toBe("Very high");
    expect(levelFromName("Congestionné")).toBe(3);
    expect(levelFromName("unknown")).toBeNull();
    expect(thresholdText(t)[0]).toBe("< 3,397 veh/h");
  });
});

describe("api client", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("drops empty query parameters", () => {
    expect(buildUrl("/api/v1/x", { a: 1, b: undefined, c: "", d: null })).toBe("/api/v1/x?a=1");
  });

  it("turns the error envelope into an ApiError", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ error: { code: "service_unavailable", message: "no spark" } }), { status: 503 })),
    );
    const err = await apiGet("/api/v1/x").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).unavailable).toBe(true);
    expect((err as ApiError).message).toBe("no spark");
  });

  it("reports an unreachable API as a network error", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new TypeError("Failed to fetch"))));
    const err = (await apiGet("/api/v1/x").catch((e: unknown) => e)) as ApiError;
    expect(err.code).toBe("network_error");
    expect(err.status).toBe(0);
  });
});

describe("forecast points", () => {
  it("keeps the band only when both bounds exist", () => {
    const base = {
      model_name: "m", model_version: "v", horizon_h: 1, origin_ts: "2018-01-01T00:00:00",
      target_ts: "2018-01-01T01:00:00", predicted_volume: 100, actual_volume: 90, source: "test_backtest" as const,
      created_at: "",
    };
    const [a, b] = toPoints([
      { ...base, pi_low: 50, pi_high: 150 },
      { ...base, pi_low: null, pi_high: null },
    ]);
    expect(a.band).toEqual([50, 150]);
    expect(b.band).toBeNull();
  });
});
