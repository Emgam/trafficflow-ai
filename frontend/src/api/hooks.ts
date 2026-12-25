import { keepPreviousData, useMutation, useQuery } from "@tanstack/react-query";

import { ApiError, apiGet, apiPost } from "./client";
import type {
  Anomaly,
  AnomalyStatistics,
  CongestionCurrent,
  CongestionHistory,
  CurrentTraffic,
  DriftStatus,
  ForecastModel,
  HourlyAnalytics,
  ModelInfo,
  Observation,
  PredictionRow,
  PredictResponse,
  SystemStatus,
  TrafficPatterns,
  TrafficStatistics,
  WeatherAnalytics,
} from "./types";

export interface DateRange {
  start?: string;
  end?: string;
}

const MIN = 60_000;

// The data is a historical dataset loaded in batches: it changes only when the loader runs,
// so most queries can be cached for minutes. System status is the exception.
function useGet<T>(key: unknown[], path: string, params?: Record<string, unknown>, staleTime = 5 * MIN) {
  return useQuery({
    queryKey: [path, ...key],
    queryFn: ({ signal }) => apiGet<T>(path, params as Record<string, string>, signal),
    staleTime,
    placeholderData: keepPreviousData,
    retry: (count, err) => !(err instanceof ApiError && err.status >= 400 && err.status < 500) && count < 2,
  });
}

export const useCurrentTraffic = () => useGet<CurrentTraffic>([], "/api/v1/traffic/current", undefined, MIN);

export const useTrafficHistory = (r: DateRange, limit = 168) =>
  useGet<Observation[]>([r, limit], "/api/v1/traffic/history", { ...r, limit });

export const useTrafficStatistics = (r: DateRange = {}) =>
  useGet<TrafficStatistics>([r], "/api/v1/traffic/statistics", { ...r });

export const useHourly = (r: DateRange = {}) => useGet<HourlyAnalytics>([r], "/api/v1/analytics/hourly", { ...r });
export const useWeather = (r: DateRange = {}) => useGet<WeatherAnalytics>([r], "/api/v1/analytics/weather", { ...r });
export const usePatterns = (r: DateRange = {}) =>
  useGet<TrafficPatterns>([r], "/api/v1/analytics/traffic-patterns", { ...r });

export const usePredictions = (p: DateRange & { model_name?: string; source?: string; limit?: number }) =>
  useGet<PredictionRow[]>([p], "/api/v1/predictions", { ...p });

export const useForecastModels = () => useGet<ForecastModel[]>([], "/api/v1/predictions/models", undefined, MIN);

export const usePredict = () =>
  useMutation<Awaited<ReturnType<typeof apiPost<PredictResponse>>>, ApiError, { horizon_h: number; origin_ts?: string }>(
    { mutationFn: (body) => apiPost<PredictResponse>("/api/v1/predictions/predict", body) },
  );

export const useCongestionCurrent = () =>
  useGet<CongestionCurrent>([], "/api/v1/congestion/current", undefined, MIN);

export const useCongestionHistory = (r: DateRange, limit = 168) =>
  useGet<CongestionHistory>([r, limit], "/api/v1/congestion/history", { ...r, limit });

export const useAnomalies = (p: DateRange & { type?: string; min_abs_z?: number; limit?: number; offset?: number }) =>
  useGet<Anomaly[]>([p], "/api/v1/anomalies", { ...p });

export const useAnomalyStatistics = (r: DateRange = {}) =>
  useGet<AnomalyStatistics>([r], "/api/v1/anomalies/statistics", { ...r });

export const useModels = () => useGet<ModelInfo[]>([], "/api/v1/monitoring/models");
export const useDrift = () => useGet<DriftStatus>([], "/api/v1/monitoring/drift");

export const useSystem = () =>
  useQuery({
    queryKey: ["/api/v1/monitoring/system"],
    queryFn: ({ signal }) => apiGet<SystemStatus>("/api/v1/monitoring/system", undefined, signal),
    refetchInterval: 15_000,
    retry: false,
  });

export const useHealth = () =>
  useQuery({
    queryKey: ["/ready"],
    queryFn: async ({ signal }) => {
      const res = await fetch("/ready", { signal });
      return { ok: res.ok, body: (await res.json().catch(() => null)) as Record<string, unknown> | null };
    },
    refetchInterval: 15_000,
    retry: false,
  });

/** The assistant arrives in Phase 8. Until its endpoint exists (404) or while no LLM provider is
 *  configured (503), the page shows it as unavailable instead of simulating answers. */
export const useAssistantStatus = () =>
  useQuery({
    queryKey: ["/api/v1/assistant/status"],
    queryFn: ({ signal }) => apiGet<{ available: boolean; provider: string | null; detail: string | null }>(
      "/api/v1/assistant/status", undefined, signal),
    retry: false,
    staleTime: MIN,
  });
