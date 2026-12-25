import { NavLink, Outlet } from "react-router-dom";

import { useHealth } from "../api/hooks";
import { StatusIcon } from "./ui";

const NAV = [
  { to: "/", label: "Overview", end: true },
  { to: "/live", label: "Live monitoring" },
  { to: "/prediction", label: "Prediction" },
  { to: "/intensity", label: "Intensity & anomalies" },
  { to: "/history", label: "Historical analytics" },
  { to: "/assistant", label: "AI assistant" },
  { to: "/models", label: "Model monitoring" },
  { to: "/system", label: "System health" },
];

function ApiIndicator() {
  const health = useHealth();
  const state = health.isLoading ? "not_configured" : health.data?.ok ? "ok" : "down";
  const text = health.isLoading ? "Checking API…" : health.data?.ok ? "API ready" : "API not ready";
  return (
    <div className="flex items-center gap-2 text-xs text-ink-2" role="status">
      <StatusIcon state={state} />
      {text}
    </div>
  );
}

export function Layout() {
  return (
    <div className="flex min-h-full">
      <a href="#main" className="sr-only focus:not-sr-only focus:absolute focus:left-2 focus:top-2 focus:z-50 focus:rounded focus:bg-surface-2 focus:px-3 focus:py-2">
        Skip to content
      </a>
      <aside className="sticky top-0 hidden h-screen w-60 shrink-0 flex-col border-r border-line bg-surface px-3 py-5 md:flex">
        <div className="px-2">
          <div className="text-sm font-semibold tracking-tight">TrafficFlow Analytics</div>
          <div className="mt-0.5 text-xs text-ink-3">I-94 Minneapolis – St Paul</div>
        </div>
        <nav aria-label="Main" className="mt-6 flex flex-col gap-0.5">
          {NAV.map((n) => (
            <NavLink
              key={n.to}
              to={n.to}
              end={n.end}
              className={({ isActive }) =>
                `rounded-md px-2 py-1.5 text-sm ${
                  isActive ? "bg-surface-2 font-medium text-ink" : "text-ink-2 hover:bg-surface-2/60 hover:text-ink"
                }`
              }
            >
              {n.label}
            </NavLink>
          ))}
        </nav>
        <div className="mt-auto space-y-3 px-2">
          <ApiIndicator />
          <p className="text-[11px] leading-relaxed text-ink-3">
            Data: UCI Metro Interstate Traffic Volume (ID 492), hourly counts, Oct 2012 – Sep 2018. Times are local
            Minneapolis time.
          </p>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        {/* Mobile navigation */}
        <nav aria-label="Main" className="flex gap-1 overflow-x-auto border-b border-line bg-surface px-3 py-2 md:hidden">
          {NAV.map((n) => (
            <NavLink
              key={n.to}
              to={n.to}
              end={n.end}
              className={({ isActive }) =>
                `whitespace-nowrap rounded px-2 py-1 text-xs ${isActive ? "bg-surface-2 text-ink" : "text-ink-2"}`
              }
            >
              {n.label}
            </NavLink>
          ))}
        </nav>
        <div className="border-b border-line bg-surface-2/50 px-6 py-1.5 text-[11px] text-ink-2">
          Historical dataset: the latest observation is 30 Sep 2018. “Current” means the latest stored hour, and
          live views show only data written by a streaming job, labelled with its source.
        </div>
        <main id="main" className="mx-auto w-full max-w-7xl flex-1 px-6 py-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
