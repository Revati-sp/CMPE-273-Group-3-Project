import { agentName, sentenceCase } from "../../format";
import { ROUTING_STATES, type RouteSimulation, type RoutingState } from "../../types";

const STEPS = ["Customer Message", "Agent Orchestrator", "Selected Virtual Agent", "Agent Response"] as const;

/** Customer Message → Agent Orchestrator → Selected Virtual Agent → Agent Response. */
export function RoutingFlow({ message, state, simulation }: {
  message: string;
  state: RoutingState;
  simulation: RouteSimulation | null;
}) {
  const revealed = state !== "waiting" && state !== "classifying";
  const finished = state === "responded" || state === "escalated" || state === "failed";
  const activeIndex = state === "waiting" ? 0 : state === "classifying" ? 1 : state === "routed" || state === "processing" ? 2 : 3;
  const boxes = [
    message || "Waiting for a customer message",
    simulation && revealed
      ? `Intent ${simulation.intent} · confidence ${simulation.confidence.toFixed(2)} · sentiment ${simulation.sentiment.toFixed(2)}`
      : "Classification has not run",
    simulation && revealed ? `${agentName(simulation.agentId)} · ${sentenceCase(simulation.reason)}` : "No agent selected yet",
    simulation && finished ? simulation.response : "No response yet",
  ];
  return (
    <div className="eh-stack">
      <ol className="eh-route-flow" aria-label="Routing path">
        {STEPS.map((title, index) => (
          <li key={title} className={`eh-route-step ${index <= activeIndex ? "eh-route-step--on" : ""}`}>
            <span className="eh-route-step__index" aria-hidden="true">{index + 1}</span>
            <span className="eh-route-step__title">{title}</span>
            <span className="eh-route-step__body">{boxes[index]}</span>
            {index < STEPS.length - 1 && <span className="eh-route-step__arrow" aria-hidden="true">→</span>}
          </li>
        ))}
      </ol>
      <ol className="eh-state-list" aria-label="Routing state">
        {ROUTING_STATES.map(([id, label]) => (
          <li key={id} className={id === state ? "eh-state-list__item eh-state-list__item--current" : "eh-state-list__item"} aria-current={id === state ? "step" : undefined}>
            {label}
          </li>
        ))}
      </ol>
      {finished && (
        <p className="eh-small eh-muted">Browser simulation only. No request was sent to the agent orchestrator or to Kafka.</p>
      )}
    </div>
  );
}
