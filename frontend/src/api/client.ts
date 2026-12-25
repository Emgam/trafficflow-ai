/** Thin fetch wrapper around the API's {data, meta} / {error} envelopes. */

export interface Meta {
  source: string | null;
  data_as_of: string | null;
  notice: string | null;
  total: number | null;
  limit: number | null;
  offset: number | null;
}

export interface Envelope<T> {
  data: T;
  meta: Meta;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
    public details?: unknown,
  ) {
    super(message);
    this.name = "ApiError";
  }

  /** 503: the feature exists but its backing service (Spark, LLM, ...) is not running. */
  get unavailable(): boolean {
    return this.status === 503;
  }
}

const BASE = (import.meta.env.VITE_API_BASE as string | undefined) ?? "";

type Params = Record<string, string | number | boolean | null | undefined>;

export function buildUrl(path: string, params?: Params): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params ?? {})) {
    if (v !== undefined && v !== null && v !== "") qs.set(k, String(v));
  }
  const q = qs.toString();
  return `${BASE}${path}${q ? `?${q}` : ""}`;
}

async function parse<T>(res: Response): Promise<Envelope<T>> {
  let body: unknown = null;
  try {
    body = await res.json();
  } catch {
    /* non-JSON body (proxy error page, empty response) */
  }
  if (!res.ok) {
    const err = (body as { error?: { code?: string; message?: string; details?: unknown } } | null)?.error;
    throw new ApiError(
      res.status,
      err?.code ?? `http_${res.status}`,
      err?.message ?? (res.status >= 500 ? "The API is not reachable" : res.statusText),
      err?.details,
    );
  }
  return body as Envelope<T>;
}

export async function apiGet<T>(path: string, params?: Params, signal?: AbortSignal): Promise<Envelope<T>> {
  let res: Response;
  try {
    res = await fetch(buildUrl(path, params), { signal, headers: { Accept: "application/json" } });
  } catch (e) {
    if ((e as Error).name === "AbortError") throw e;
    throw new ApiError(0, "network_error", "The API is not reachable");
  }
  return parse<T>(res);
}

export async function apiPost<T>(path: string, body: unknown): Promise<Envelope<T>> {
  let res: Response;
  try {
    res = await fetch(buildUrl(path), {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json" },
      body: JSON.stringify(body),
    });
  } catch {
    throw new ApiError(0, "network_error", "The API is not reachable");
  }
  return parse<T>(res);
}

export function liveSocketUrl(): string {
  const base = BASE || window.location.origin;
  return `${base.replace(/^http/, "ws")}/api/v1/live`;
}
