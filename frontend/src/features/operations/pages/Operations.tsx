import { useEffect, useState } from "react";
import { ApiError } from "../../../api";
import { useAuth } from "../../../auth/AuthContext";
import { ErrorState, LoadingState } from "../../../components/common/States";
import { PageHeader } from "../../../components/layout/PageHeader";
import { Alert } from "../../../components/ui/Alert";
import { Button } from "../../../components/ui/Button";
import { ServiceHealthGrid } from "../components/health/ServiceHealthGrid";
import { SummaryCards } from "../components/health/SummaryCards";
import { MetricCharts } from "../components/metrics/MetricCharts";
import { loadOperationsBoard } from "../services/operationsApi";
import type { OperationsBoard } from "../types";
import "../operations.css";

/** Platform operations dashboard at /operations. */
export function OperationsPage() {
  const { session, demo } = useAuth();
  const [attempt, setAttempt] = useState(0);
  const [forcedDemo, setForcedDemo] = useState(false);
  const [phase, setPhase] = useState<"loading" | "error" | "ready">("loading");
  const [board, setBoard] = useState<OperationsBoard | null>(null);
  const [error, setError] = useState("");

  useEffect(() => {
    let cancelled = false;
    setPhase("loading");
    loadOperationsBoard(demo || forcedDemo, session?.token ?? "")
      .then((next) => {
        if (cancelled) return;
        setBoard(next);
        setPhase("ready");
      })
      .catch((reason: unknown) => {
        if (cancelled) return;
        const denied = reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
        setError(denied
          ? "This account cannot read operations data. Sign in as an agent or an admin, or continue with sample data."
          : reason instanceof Error ? reason.message : "Operations data could not be loaded.");
        setPhase("error");
      });
    return () => {
      cancelled = true;
    };
  }, [demo, forcedDemo, session?.token, attempt]);

  return (
    <>
      <PageHeader />
      {phase === "loading" && <LoadingState label="Loading operations…" lines={4} />}
      {phase === "error" && (
        <>
          <ErrorState title="Operations data is unavailable" onRetry={() => setAttempt((value) => value + 1)}>
            {error}
          </ErrorState>
          <Button size="sm" variant="secondary" onClick={() => setForcedDemo(true)}>Continue in demo mode</Button>
        </>
      )}
      {phase === "ready" && board && (
        <div className="eh-stack">
          <Alert tone="demo" title={board.mode === "demo" ? "Demo Mode" : "Live reads"}>
            {board.detail}
          </Alert>
          <SummaryCards metrics={board.summary} />
          <MetricCharts charts={board.charts} />
          <ServiceHealthGrid services={board.services} />
        </div>
      )}
    </>
  );
}
