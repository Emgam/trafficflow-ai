/** Relative traffic-intensity levels.
 *
 * The backend names them Fluide / Modéré / Dense / Congestionné, but they are only volume quantiles
 * (P50 / P75 / P90 of the training period). The dashboard labels them as intensity, not as verified
 * congestion: the dataset has no speed, occupancy or incident data. */

export const LEVEL_LABELS = ["Low", "Moderate", "High", "Very high"] as const;

/** Ordinal blue ramp (dataviz reference steps 600/450/300/150), validated with
 *  validate_palette.js --ordinal --mode dark --surface #15181d: low intensity recedes toward the surface. */
export const LEVEL_COLORS = ["#1757ac", "#257de0", "#6aabf1", "#b6d5f8"] as const;

export const LEVEL_DEFINITION =
  "Relative intensity: hourly volume compared with the P50 / P75 / P90 quantiles of the training " +
  "period (Oct 2012 – Sep 2017). It is not a measured congestion state: the dataset has no speed, " +
  "occupancy or incident data.";

export function levelLabel(level: number | null | undefined): string {
  if (level === null || level === undefined) return "—";
  return LEVEL_LABELS[level] ?? String(level);
}

/** Same rule as trafficflow.levels.level_of: count of thresholds the volume reaches. */
export function levelOf(volume: number, thresholds: number[]): number {
  let lvl = 0;
  for (const t of thresholds) if (volume >= t) lvl += 1;
  return lvl;
}

export function thresholdText(thresholds: number[] | null | undefined): string[] {
  if (!thresholds || thresholds.length !== 3) return [];
  const [a, b, c] = thresholds.map((t) => Math.round(t).toLocaleString("en-US"));
  return [`< ${a} veh/h`, `${a} – ${b}`, `${b} – ${c}`, `≥ ${c} veh/h`];
}

/** Backend level names (trafficflow.config.LEVEL_NAMES), in order. */
const BACKEND_NAMES = ["Fluide", "Modéré", "Dense", "Congestionné"];

export function levelFromName(name: string | null | undefined): number | null {
  if (!name) return null;
  const i = BACKEND_NAMES.indexOf(name);
  return i >= 0 ? i : null;
}
