import { useEffect, useRef, useState } from "react";

import { liveSocketUrl } from "../api/client";
import type { LiveMessage, LiveObservationMessage, LiveStatusMessage } from "../api/types";

export type SocketState = "connecting" | "open" | "closed";

const MAX_ROWS = 200;

/** WS /api/v1/live with exponential-backoff reconnection (1 s → 30 s). */
export function useLiveSocket() {
  const [state, setState] = useState<SocketState>("connecting");
  const [status, setStatus] = useState<LiveStatusMessage | null>(null);
  const [rows, setRows] = useState<LiveObservationMessage[]>([]);
  const retry = useRef(0);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let stopped = false;

    const connect = () => {
      setState("connecting");
      ws = new WebSocket(liveSocketUrl());
      ws.onopen = () => {
        retry.current = 0;
        setState("open");
      };
      ws.onmessage = (ev) => {
        let msg: LiveMessage;
        try {
          msg = JSON.parse(ev.data as string) as LiveMessage;
        } catch {
          return;
        }
        if (msg.type === "status") setStatus(msg);
        else if (msg.type === "observation") {
          setRows((prev) => {
            // one row per (hour, source): a replayed hour may be re-sent after a reconnect
            const next = prev.filter((r) => !(r.data.ts === msg.data.ts && r.source === msg.source));
            next.push(msg);
            next.sort((a, b) => (a.data.ts < b.data.ts ? -1 : 1));
            return next.slice(-MAX_ROWS);
          });
        }
      };
      ws.onclose = () => {
        setState("closed");
        if (stopped) return;
        const delay = Math.min(30_000, 1000 * 2 ** retry.current);
        retry.current += 1;
        timer = setTimeout(connect, delay);
      };
      ws.onerror = () => ws?.close();
    };

    connect();
    return () => {
      stopped = true;
      clearTimeout(timer);
      ws?.close();
    };
  }, []);

  return { state, status, rows };
}
