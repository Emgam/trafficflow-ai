/** Formatting helpers. Timestamps from the API are naive local times of Minneapolis: they are
 *  parsed as text and never shifted to the browser's time zone. */

const nf0 = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const nf1 = new Intl.NumberFormat("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 1 });

export function fmtInt(v: number | null | undefined): string {
  return v === null || v === undefined || Number.isNaN(v) ? "—" : nf0.format(v);
}

export function fmt1(v: number | null | undefined): string {
  return v === null || v === undefined || Number.isNaN(v) ? "—" : nf1.format(v);
}

export function fmtPct(v: number | null | undefined, digits = 1): string {
  return v === null || v === undefined || Number.isNaN(v) ? "—" : `${(v * 100).toFixed(digits)} %`;
}

export function fmtSigned(v: number | null | undefined, digits = 2): string {
  if (v === null || v === undefined || Number.isNaN(v)) return "—";
  return `${v > 0 ? "+" : v < 0 ? "−" : ""}${Math.abs(v).toFixed(digits)}`;
}

/** Split a naive ISO timestamp ("2018-09-30T23:00:00") without any time-zone conversion. */
export function parseNaive(ts: string): { date: string; time: string; hour: number } {
  const [date, rest = "00:00:00"] = ts.split("T");
  const time = rest.slice(0, 5);
  return { date, time, hour: Number(time.slice(0, 2)) };
}

const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function fmtDate(date: string): string {
  const [y, m, d] = date.split("-").map(Number);
  return `${d} ${MONTHS[m - 1]} ${y}`;
}

export function fmtTs(ts: string | null | undefined): string {
  if (!ts) return "—";
  const { date, time } = parseNaive(ts);
  return `${fmtDate(date)}, ${time}`;
}

export function fmtShortTs(ts: string): string {
  const { date, time } = parseNaive(ts);
  const [, m, d] = date.split("-").map(Number);
  return `${d} ${MONTHS[m - 1]} ${time}`;
}

export function monthLabel(year: number, month: number): string {
  return `${MONTHS[month - 1]} ${year}`;
}

/** Real UTC instants (ingested_at, created_at, server_time) shown in the viewer's zone. */
export function fmtInstant(iso: string | null | undefined): string {
  if (!iso) return "—";
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString("en-GB", { dateStyle: "medium", timeStyle: "short" });
}

export function hourLabel(h: number): string {
  return `${String(h).padStart(2, "0")}:00`;
}

/** Day-of-week convention of the API: 1 = Sunday ... 7 = Saturday (Spark's dayofweek). */
export const DOW_LABELS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

export function dowLabel(dayofweek: number): string {
  return DOW_LABELS[dayofweek - 1] ?? String(dayofweek);
}

/** Add whole days to a YYYY-MM-DD string (calendar arithmetic, no time zone). */
export function addDays(date: string, days: number): string {
  const [y, m, d] = date.split("-").map(Number);
  const t = new Date(Date.UTC(y, m - 1, d + days));
  return t.toISOString().slice(0, 10);
}
