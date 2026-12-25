/** Response types, mirroring backend/app/schemas (pydantic). Timestamps are naive local
 *  Minneapolis wall-clock strings ("2018-09-30T23:00:00"): never convert them to the browser zone. */

export type Source = "historical" | "test_backtest" | "stream_replay" | "kafka" | "online";

export interface Observation {
  ts: string;
  traffic_volume: number;
  temp_c: number | null;
  rain_1h: number | null;
  snow_1h: number | null;
  clouds_all: number | null;
  weather_main: string | null;
  weather_description: string | null;
  is_holiday: boolean;
  holiday_name: string | null;
  source: Source;
}

export interface IntensityLevel {
  level: number;
  name: string;
  thresholds: number[];
  definition: string;
}

export interface CurrentTraffic {
  observation: Observation;
  level: IntensityLevel | null;
  usual_volume: number | null;
  z_score: number | null;
  previous_24h_avg: number | null;
}

export interface StatBlock {
  n: number;
  mean: number | null;
  std: number | null;
  min: number | null;
  max: number | null;
  p50?: number | null;
  p90?: number | null;
}

export interface TrafficStatistics {
  start: string | null;
  end: string | null;
  overall: StatBlock;
  weekday: StatBlock;
  weekend: StatBlock;
  holiday: StatBlock;
  peak_hour_weekday: number | null;
  sources: Record<string, number>;
}

export type DayType = "weekday" | "weekend" | "holiday";

export interface HourlyAnalytics {
  hourly_profile: { hour: number; day_type: DayType; avg_volume: number; n: number }[];
  weekday_vs_weekend: { day_type: DayType; avg_volume: number; hours: number }[];
  holiday_impact: { is_holiday: boolean; hour: number; avg_volume: number; hours: number }[];
}

export interface WeatherAnalytics {
  by_condition: { weather_main: string; avg_volume: number; hours: number }[];
  by_temperature: { temp_from_c: number; temp_to_c: number; avg_volume: number; hours: number }[];
  by_precipitation: { precipitation: string; avg_volume: number; hours: number }[];
  method: string;
}

export interface TrafficPatterns {
  daily: { date: string; avg_volume: number; total_volume: number; hours: number }[];
  monthly: { year: number; month: number; avg_volume: number; hours: number }[];
  heatmap_dow_hour: { dayofweek: number; hour: number; avg_volume: number }[];
  distribution: { from: number; to: number; hours: number }[];
  dayofweek_convention: string;
}

export interface PredictionRow {
  model_name: string;
  model_version: string;
  horizon_h: number;
  origin_ts: string;
  target_ts: string;
  predicted_volume: number;
  pi_low: number | null;
  pi_high: number | null;
  actual_volume: number | null;
  source: Source;
  created_at: string;
}

export interface PredictResponse {
  model_name: string;
  model_version: string;
  model_family: string | null;
  horizon_h: number;
  origin_ts: string;
  target_ts: string;
  predicted_volume: number;
  pi_low: number | null;
  pi_high: number | null;
  interval_coverage_target: number | null;
  interval_coverage_test: number | null;
  predicted_level: string | null;
  generated_at: string;
  notes: string[];
}

export interface Metrics {
  rmse?: number;
  mae?: number;
  r2?: number;
  "mape_pct_vol>500"?: number;
  [k: string]: unknown;
}

export interface ForecastModel {
  name: string;
  version: string;
  horizon_h: number | null;
  family: string | null;
  status: string;
  trained_at: string | null;
  test_metrics: Metrics | null;
  validation_metrics: Metrics | null;
  interval_coverage_test: number | null;
  servable: boolean;
}

export interface CongestionRow {
  ts: string;
  traffic_volume: number;
  observed_level: number;
  predicted_level: number | null;
  model_version: string;
  source: Source;
}

export interface CongestionCurrent {
  observation_ts: string;
  traffic_volume: number;
  level: IntensityLevel | null;
  level_names: string[] | null;
  latest_classification: CongestionRow | null;
}

export interface ClassifierMetrics {
  accuracy: number | null;
  f1: number | null;
  f1_macro: number | null;
  f1_par_niveau: Record<string, number> | null;
  recall_par_niveau: Record<string, number> | null;
  precision_par_niveau: Record<string, number> | null;
  matrice_confusion: number[][] | null;
}

export interface CongestionHistory {
  items: CongestionRow[];
  distribution: {
    observed: Record<string, number>;
    confusion: { observed: number; predicted: number; n: number }[];
    by_hour: { hour: number; level: number; n: number }[];
  };
  classifier_test_metrics: ClassifierMetrics;
  thresholds: number[] | null;
}

export interface Anomaly {
  ts: string;
  traffic_volume: number;
  expected_volume: number;
  expected_std: number;
  z_score: number;
  anomaly_type: "drop" | "spike";
  method: string;
  threshold: number;
  weather_main: string | null;
  holiday_name: string | null;
  source: Source;
}

export interface AnomalyStatistics {
  total: number;
  first: string | null;
  last: string | null;
  by_type: { type: "drop" | "spike"; n: number; mean_abs_z: number; max_abs_z: number }[];
  by_weather: { type: "drop" | "spike"; weather_main: string; n: number }[];
  on_holidays: Record<string, number>;
  z_threshold: number | null;
  limitations: string[];
}

export interface ModelInfo {
  name: string;
  version: string;
  task: string | null;
  status: string;
  family: string | null;
  horizon_h: number | null;
  trained_at: string | null;
  git_revision: string | null;
  dataset_sha256: string | null;
  metrics: { test?: Metrics; validation?: Metrics; [k: string]: unknown };
  promotion: { promote?: boolean; reasons?: string[] } | null;
  notes: string[];
}

export interface DriftStatus {
  status: "not_computed" | string;
  detail: string | null;
  report: unknown;
}

export type ComponentState = "ok" | "degraded" | "down" | "not_configured";

export interface ComponentStatus {
  name: string;
  status: ComponentState;
  detail: string | null;
  last_seen: string | null;
}

export interface SystemEvent {
  ts: string;
  component: string;
  level: string;
  event: string;
  details: Record<string, unknown> | null;
}

export interface SystemStatus {
  status: ComponentState;
  components: ComponentStatus[];
  last_events: SystemEvent[];
}

export interface LiveObservationMessage {
  type: "observation";
  source: Source;
  data: Observation & { level: number | null };
  ingested_at: string;
  ingest_age_s: number;
}

export interface LiveStatusMessage {
  type: "status";
  live: boolean;
  mode: Source | null;
  events_sent: number;
  server_time: string;
  detail: string | null;
}

export type LiveMessage = LiveObservationMessage | LiveStatusMessage;
