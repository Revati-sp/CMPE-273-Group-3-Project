import { useEffect, useState } from "react";
import { ApiError } from "../../../api";
import { useAuth } from "../../../auth/AuthContext";
import { ErrorState, LoadingState } from "../../../components/common/States";
import { PageHeader } from "../../../components/layout/PageHeader";
import { Alert } from "../../../components/ui/Alert";
import { Button } from "../../../components/ui/Button";
import { Card } from "../../../components/ui/Card";
import { LiveSessionCard, RecoveryFactsPanel } from "../components/recovery/RecoveryFacts";
import { RecoveryLog } from "../components/recovery/RecoveryLog";
import { RecoveryTimeline } from "../components/recovery/RecoveryTimeline";
import { loadRecoveryContext } from "../services/recoveryApi";
import { eventsFor, factsFor } from "../services/recoverySimulation";
import type { RecoveryContext, RecoveryPhase } from "../types";
import "../operations.css";

/** Zero-loss handover walkthrough at /session-recovery. */
export function SessionRecoveryPage() {
  const { session, demo, tenant } = useAuth();
  const tenantId = tenant?.id ?? session?.user.tenant_id ?? "acme";
  const [attempt, setAttempt] = useState(0);
  const [forcedDemo, setForcedDemo] = useState(false);
  const [phase, setPhase] = useState<"loading" | "error" | "ready">("loading");
  const [context, setContext] = useState<RecoveryContext | null>(null);
  const [error, setError] = useState("");
  const [story, setStory] = useState<RecoveryPhase>("idle");

  useEffect(() => {
    let cancelled = false;
    setPhase("loading");
    loadRecoveryContext(demo || forcedDemo, session?.token ?? "")
      .then((next) => {
        if (cancelled) return;
        setContext(next);
        setPhase("ready");
      })
      .catch((reason: unknown) => {
        if (cancelled) return;
        const denied = reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
        setError(denied
          ? "This account cannot read session recovery status. You can still run the browser simulation."
          : reason instanceof Error ? reason.message : "Session recovery status could not be loaded.");
        setPhase("error");
      });
    return () => {
      cancelled = true;
    };
  }, [demo, forcedDemo, session?.token, attempt]);

  const demoTitle = context?.mode === "live" ? "Simulation Mode" : "Demo Mode";

  return (
    <>
      <PageHeader
        title="Zero-Loss Live-Chat Migration"
        description="What the customer sees when the Chat Service pod that owns the session stops, and another pod claims it."
        crumbs={[
          { label: "EngageHub", to: "/overview" },
          { label: "Platform" },
          { label: "Session recovery" },
        ]}
      />
      {phase === "loading" && <LoadingState label="Loading session recovery…" lines={3} />}
      {phase === "error" && (
        <>
          <ErrorState title="Session status is unavailable" onRetry={() => setAttempt((value) => value + 1)}>
            {error}
          </ErrorState>
          <Button size="sm" variant="secondary" onClick={() => setForcedDemo(true)}>Continue in simulation mode</Button>
        </>
      )}
      {phase === "ready" && context && (
        <div className="eh-stack">
          <Alert tone="demo" title={demoTitle}>{context.detail}</Alert>
          <Card title="Recovery controls" id="recovery-controls">
            <div className="eh-ops-actions">
              <Button variant="primary" icon="plug" disabled={story !== "idle"} onClick={() => setStory("connected")}>Start recovery demo</Button>
              <Button variant="danger" icon="unplug" disabled={story !== "connected"} onClick={() => setStory("failed")}>Simulate Chat Service Failure</Button>
              <Button icon="refresh" disabled={story !== "failed"} onClick={() => setStory("handover")}>Reconnect customer</Button>
              <Button icon="checks" disabled={story !== "handover"} onClick={() => setStory("completed")}>Replay messages</Button>
              <Button variant="ghost" disabled={story === "idle"} onClick={() => setStory("idle")}>Reset recovery demo</Button>
            </div>
          </Card>
          <div className="eh-grid">
            <Card title="Handover timeline" id="recovery-timeline">
              <RecoveryTimeline phase={story} />
            </Card>
            <div className="eh-stack">
              <RecoveryFactsPanel facts={factsFor(story, tenantId)} />
              <Card title="Activity" id="recovery-activity">
                <RecoveryLog events={eventsFor(story)} />
              </Card>
            </div>
          </div>
          {context.live && <LiveSessionCard live={context.live} />}
        </div>
      )}
    </>
  );
}
