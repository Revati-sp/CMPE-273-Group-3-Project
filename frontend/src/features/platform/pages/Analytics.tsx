import { useEffect, useState } from "react";
import { ApiError } from "../../../api";
import { DEMO_TENANTS, useAuth } from "../../../auth/AuthContext";
import { EmptyState, ErrorState, LoadingState } from "../../../components/common/States";
import { PageHeader } from "../../../components/layout/PageHeader";
import { Alert } from "../../../components/ui/Alert";
import { Button } from "../../../components/ui/Button";
import { AnalyticsCharts } from "../components/analytics/AnalyticsCharts";
import { AnalyticsFilters } from "../components/analytics/AnalyticsFilters";
import { loadAnalytics, panelsFor, viewIsEmpty } from "../services/analyticsApi";
import type { AnalyticsFilter, AnalyticsSnapshot } from "../types";
import "../platform.css";

/** Metrics at /analytics. Daily API totals stay labelled; missing series are not invented. */
export function AnalyticsPage() {
  const { session, demo, tenant } = useAuth();
  const tenantId = tenant?.id ?? session?.user.tenant_id ?? "acme";
  const [attempt, setAttempt] = useState(0);
  const [forcedDemo, setForcedDemo] = useState(false);
  const [phase, setPhase] = useState<"loading" | "error" | "ready">("loading");
  const [snapshot, setSnapshot] = useState<AnalyticsSnapshot | null>(null);
  const [error, setError] = useState("");
  const [filter, setFilter] = useState<AnalyticsFilter>({
    range: "24h",
    tenant: tenantId,
    agent: "all",
    event: "all",
    service: "all",
  });

  useEffect(() => {
    setFilter((current) => ({ ...current, tenant: tenantId }));
  }, [tenantId]);

  useEffect(() => {
    let cancelled = false;
    setPhase((current) => (current === "ready" ? current : "loading"));
    loadAnalytics(demo || forcedDemo, session?.token ?? "", tenantId, filter.range)
      .then((next) => {
        if (cancelled) return;
        setSnapshot(next);
        setPhase("ready");
      })
      .catch((reason: unknown) => {
        if (cancelled) return;
        const denied = reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
        setError(denied
          ? "This account cannot read analytics. Sign in as an admin, or continue with demo data."
          : reason instanceof Error ? reason.message : "Analytics could not be loaded.");
        setPhase("error");
      });
    return () => {
      cancelled = true;
    };
  }, [demo, forcedDemo, session?.token, tenantId, filter.range, attempt]);

  const tenants = demo || forcedDemo
    ? DEMO_TENANTS.map((item) => ({ id: item.id, name: item.name }))
    : [{ id: tenantId, name: tenant?.name ?? tenantId }];
  const panels = snapshot ? panelsFor(snapshot, filter) : [];
  const empty = snapshot ? viewIsEmpty(snapshot, filter) : false;

  return (
    <>
      <PageHeader />
      {phase === "loading" && <LoadingState label="Loading analytics…" lines={3} />}
      {phase === "error" && (
        <>
          <ErrorState title="Analytics are unavailable" onRetry={() => setAttempt((value) => value + 1)}>{error}</ErrorState>
          <Button size="sm" variant="secondary" onClick={() => setForcedDemo(true)}>Continue in demo mode</Button>
        </>
      )}
      {phase === "ready" && snapshot && (
        <div className="eh-stack">
          <Alert tone="demo" title={snapshot.mode === "demo" ? "Demo Mode" : "Live backend data"}>{snapshot.detail}</Alert>
          <AnalyticsFilters filter={filter} tenants={tenants} onChange={setFilter} />
          {empty ? (
            <EmptyState title="Nothing matches these filters">Try another tenant, service, or agent. Audit events are not in the analytics overview.</EmptyState>
          ) : (
            <AnalyticsCharts panels={panels} />
          )}
        </div>
      )}
    </>
  );
}
