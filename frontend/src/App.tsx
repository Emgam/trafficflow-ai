import { lazy, Suspense } from "react";
import { Route, Routes } from "react-router-dom";

import { Layout } from "./components/Layout";
import { EmptyState, Loading } from "./components/ui";

// One chunk per page: the charting library is only loaded by pages that need it
const OverviewPage = lazy(() => import("./pages/Overview").then((m) => ({ default: m.OverviewPage })));
const LivePage = lazy(() => import("./pages/Live").then((m) => ({ default: m.LivePage })));
const PredictionPage = lazy(() => import("./pages/Prediction").then((m) => ({ default: m.PredictionPage })));
const IntensityPage = lazy(() => import("./pages/Intensity").then((m) => ({ default: m.IntensityPage })));
const HistoryPage = lazy(() => import("./pages/History").then((m) => ({ default: m.HistoryPage })));
const AssistantPage = lazy(() => import("./pages/Assistant").then((m) => ({ default: m.AssistantPage })));
const ModelsPage = lazy(() => import("./pages/Models").then((m) => ({ default: m.ModelsPage })));
const SystemPage = lazy(() => import("./pages/System").then((m) => ({ default: m.SystemPage })));

const page = (el: React.ReactNode) => <Suspense fallback={<Loading className="h-64" />}>{el}</Suspense>;

export function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route index element={page(<OverviewPage />)} />
        <Route path="live" element={page(<LivePage />)} />
        <Route path="prediction" element={page(<PredictionPage />)} />
        <Route path="intensity" element={page(<IntensityPage />)} />
        <Route path="history" element={page(<HistoryPage />)} />
        <Route path="assistant" element={page(<AssistantPage />)} />
        <Route path="models" element={page(<ModelsPage />)} />
        <Route path="system" element={page(<SystemPage />)} />
        <Route path="*" element={<EmptyState title="Page not found" />} />
      </Route>
    </Routes>
  );
}
