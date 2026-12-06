import { useEffect, useRef, useState } from "react";
import { ApiError } from "../../../api";
import { useAuth } from "../../../auth/AuthContext";
import { ErrorState, LoadingState } from "../../../components/common/States";
import { PageHeader } from "../../../components/layout/PageHeader";
import { Alert } from "../../../components/ui/Alert";
import { Button } from "../../../components/ui/Button";
import { Card } from "../../../components/ui/Card";
import { TextField } from "../../../components/ui/Field";
import { AgentCard } from "../components/agents/AgentCard";
import { AgentFilters } from "../components/agents/AgentFilters";
import { RoutingFlow } from "../components/agents/RoutingFlow";
import { filterAgents } from "../services/agentCatalog";
import { loadAgentBoard } from "../services/agentApi";
import { simulateRoute } from "../services/routingSimulation";
import type { AgentBoard, AgentFilter, AgentId, RouteSimulation, RoutingState } from "../types";
import "../agent-console.css";

const PROMPTS = [
  "Where is my order ORD-1042?",
  "I want a refund for ORD-1001",
  "Recommend a tent under $200",
  "I want to speak to a human",
  "poison message",
];

function pause(ms: number) {
  return new Promise((resolve) => window.setTimeout(resolve, ms));
}

/** Virtual-agent routing dashboard at /agent-routing. */
export function AgentRoutingPage({ stepMs = 220 }: { stepMs?: number }) {
  const { session, demo } = useAuth();
  const [attempt, setAttempt] = useState(0);
  const [forcedDemo, setForcedDemo] = useState(false);
  const [phase, setPhase] = useState<"loading" | "error" | "ready">("loading");
  const [message, setMessage] = useState("");
  const [board, setBoard] = useState<AgentBoard | null>(null);
  const [error, setError] = useState("");
  const [filter, setFilter] = useState<AgentFilter>("all");
  const [draft, setDraft] = useState("");
  const [state, setState] = useState<RoutingState>("waiting");
  const [simulation, setSimulation] = useState<RouteSimulation | null>(null);
  const [selectedId, setSelectedId] = useState<AgentId | null>(null);
  const [routing, setRouting] = useState(false);
  const mounted = useRef(true);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);

  useEffect(() => {
    let cancelled = false;
    setPhase("loading");
    loadAgentBoard(demo || forcedDemo, session?.token ?? "")
      .then((next) => {
        if (cancelled) return;
        setBoard(next);
        setPhase("ready");
      })
      .catch((reason: unknown) => {
        if (cancelled) return;
        const denied = reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
        setError(denied
          ? "This account cannot open agent routing. Sign in as an agent or an admin."
          : reason instanceof Error ? reason.message : "Agent routing could not be loaded.");
        setPhase("error");
      });
    return () => {
      cancelled = true;
    };
  }, [demo, forcedDemo, session?.token, attempt]);

  async function route(text: string) {
    const trimmed = text.trim();
    if (!trimmed || !board || routing) return;
    setRouting(true);
    setDraft(trimmed);
    setMessage(trimmed);
    setSimulation(null);
    setState("waiting");
    const outcome = simulateRoute(trimmed, board.agents);
    const sequence: RoutingState[] = ["classifying", "routed", "processing", outcome.state];
    for (const step of sequence) {
      await pause(stepMs);
      if (!mounted.current) return;
      if (step === "routed" || step === "processing" || step === outcome.state) {
        setSimulation(outcome);
        setSelectedId(outcome.agentId);
      }
      setState(step);
    }
    if (mounted.current) setRouting(false);
  }

  const agents = board?.agents ?? [];
  const visible = filterAgents(agents, filter);
  const counts: Record<AgentFilter, number> = {
    all: agents.length,
    available: filterAgents(agents, "available").length,
    busy: filterAgents(agents, "busy").length,
    unhealthy: filterAgents(agents, "unhealthy").length,
    highest_workload: filterAgents(agents, "highest_workload").length,
  };

  return (
    <>
      <PageHeader />
      <div className="eh-stack">
        {phase === "loading" && <LoadingState label="Loading virtual agents" lines={4} />}
        {phase === "error" && (
          <ErrorState title="Agent routing is unavailable" onRetry={() => setAttempt((value) => value + 1)}>
            {error}
            <span className="eh-row" style={{ marginTop: "var(--eh-space-3)" }}>
              <Button size="sm" onClick={() => setForcedDemo(true)}>Continue in demo mode</Button>
            </span>
          </ErrorState>
        )}
        {phase === "ready" && board && (
          <>
            <Alert tone={board.mode === "demo" ? "demo" : "info"} title={board.mode === "demo" ? "Demo Mode" : "Orchestrator connected"}>
              {board.detail}
            </Alert>
            <Card title="Routing path" subtitle="Customer Message → Agent Orchestrator → Selected Virtual Agent → Agent Response">
              <div className="eh-stack">
                <RoutingFlow message={message} state={state} simulation={simulation} />
                <form
                  className="eh-stack-sm"
                  onSubmit={(event) => {
                    event.preventDefault();
                    void route(draft);
                  }}
                >
                  <TextField label="Customer message" value={draft} onChange={(event) => setDraft(event.target.value)} placeholder="Where is my order ORD-1042?" />
                  <div className="eh-row">
                    <Button type="submit" variant="primary" loading={routing} disabled={!draft.trim()}>Route message</Button>
                  </div>
                </form>
                <div className="eh-row" aria-label="Sample messages">
                  {PROMPTS.map((prompt) => (
                    <Button key={prompt} size="sm" disabled={routing} onClick={() => void route(prompt)}>{prompt}</Button>
                  ))}
                </div>
              </div>
            </Card>
            <AgentFilters value={filter} counts={counts} onChange={setFilter} />
            {visible.length === 0 ? (
              <Card title="Agents">
                <p className="eh-muted">No agents match this filter.</p>
              </Card>
            ) : (
              <div className="eh-agent-grid">
                {visible.map((agent) => (
                  <AgentCard key={agent.id} agent={agent} selected={agent.id === selectedId} markSamples={board.mode === "live"} onSelect={setSelectedId} />
                ))}
              </div>
            )}
          </>
        )}
      </div>
    </>
  );
}
