import { Button } from "../../../../components/ui/Button";
import { DEMO_ACTIONS } from "../../services/demoControl";
import type { DemoAction, DemoEvent } from "../../types";

/** The twelve presentation buttons. */
export function DemoControls({ pending, onRun }: { pending: DemoAction | null; onRun: (action: DemoAction) => void }) {
  return (
    <div className="eh-platform-actions">
      {DEMO_ACTIONS.map((action) => (
        <Button
          key={action.id}
          variant={action.id === "fail" ? "danger" : action.id === "reset" ? "ghost" : action.id === "start" ? "primary" : "secondary"}
          loading={pending === action.id}
          onClick={() => onRun(action.id)}
        >
          {action.label}
        </Button>
      ))}
    </div>
  );
}

export function DemoTimeline({ events }: { events: DemoEvent[] }) {
  return (
    <div>
      <h3 className="eh-chart__title">Demo timeline</h3>
      {events.length === 0 ? (
        <p className="eh-muted">No demo actions yet.</p>
      ) : (
        <ol className="eh-arch-flow" aria-label="Demo timeline">
          {events.map((event) => (
            <li key={event.id}>
              <strong>{event.title}</strong>
              <span> · {event.service} · Simulated</span>
              <div>{event.detail}</div>
            </li>
          ))}
        </ol>
      )}
    </div>
  );
}

export function DemoResult({ event }: { event: DemoEvent | null }) {
  if (!event) return <p className="eh-muted">Run an action to see the result, the service it touches, and that the result is simulated.</p>;
  return (
    <div id="demo-result">
      <h3 className="eh-chart__title">{event.title}</h3>
      <p>{event.detail}</p>
      <p><span className="eh-source eh-source--sample">Simulated</span> Related service: {event.service}</p>
    </div>
  );
}
