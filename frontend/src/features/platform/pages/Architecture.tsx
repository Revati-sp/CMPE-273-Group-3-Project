import { useEffect, useState } from "react";
import { ApiError } from "../../../api";
import { useAuth } from "../../../auth/AuthContext";
import { ErrorState, LoadingState } from "../../../components/common/States";
import { PageHeader } from "../../../components/layout/PageHeader";
import { useIsMobile } from "../../../hooks/useMediaQuery";
import { Alert } from "../../../components/ui/Alert";
import { Button } from "../../../components/ui/Button";
import { ArchitectureEdges, ArchitectureLegend } from "../components/architecture/ArchitectureLegend";
import { ArchitectureMap } from "../components/architecture/ArchitectureMap";
import { ComponentDetail, MessageFlow } from "../components/architecture/ComponentDetail";
import { loadArchitecture } from "../services/architectureApi";
import type { ArchitectureBoard } from "../types";
import "../platform.css";

/** Interactive system map at /architecture. */
export function ArchitecturePage() {
  const { session, demo } = useAuth();
  const stacked = useIsMobile();
  const [attempt, setAttempt] = useState(0);
  const [forcedDemo, setForcedDemo] = useState(false);
  const [phase, setPhase] = useState<"loading" | "error" | "ready">("loading");
  const [board, setBoard] = useState<ArchitectureBoard | null>(null);
  const [error, setError] = useState("");
  const [selectedId, setSelectedId] = useState("chat");

  useEffect(() => {
    let cancelled = false;
    setPhase("loading");
    loadArchitecture(demo || forcedDemo, session?.token ?? "")
      .then((next) => {
        if (cancelled) return;
        setBoard(next);
        setPhase("ready");
      })
      .catch((reason: unknown) => {
        if (cancelled) return;
        const denied = reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
        setError(denied
          ? "This account cannot read architecture status. You can still open the simulated map."
          : reason instanceof Error ? reason.message : "The architecture map could not be loaded.");
        setPhase("error");
      });
    return () => {
      cancelled = true;
    };
  }, [demo, forcedDemo, session?.token, attempt]);

  const selected = board?.components.find((component) => component.id === selectedId) ?? board?.components[0];

  return (
    <>
      <PageHeader />
      {phase === "loading" && <LoadingState label="Loading architecture…" lines={3} />}
      {phase === "error" && (
        <>
          <ErrorState title="Architecture status is unavailable" onRetry={() => setAttempt((value) => value + 1)}>{error}</ErrorState>
          <Button size="sm" variant="secondary" onClick={() => setForcedDemo(true)}>Continue in demo mode</Button>
        </>
      )}
      {phase === "ready" && board && selected && (
        <div className="eh-stack">
          <Alert tone="demo" title={board.mode === "demo" ? "Demo Mode" : "Live reads"}>{board.detail}</Alert>
          <ArchitectureLegend />
          <ArchitectureMap components={board.components} selectedId={selected.id} onSelect={setSelectedId} layout={stacked ? "stacked" : "wide"} />
          <div className="eh-grid">
            <ComponentDetail component={selected} />
            <section aria-labelledby="connections-title">
              <h2 id="connections-title">How they connect</h2>
              <ArchitectureEdges edges={board.edges} />
            </section>
          </div>
          <MessageFlow />
        </div>
      )}
    </>
  );
}
