import { TIMELINE, stepVisual } from "../../services/recoverySimulation";
import type { RecoveryPhase } from "../../types";

/** The nine-step handover, with the active step marked. */
export function RecoveryTimeline({ phase }: { phase: RecoveryPhase }) {
  return (
    <ol className="eh-timeline" aria-label="Recovery timeline">
      {TIMELINE.map((step, index) => {
        const visual = stepVisual(phase, index);
        return (
          <li
            key={step.title}
            className={`eh-timeline__item eh-timeline__item--${visual}`}
            aria-current={visual === "current" || visual === "failed" ? "step" : undefined}
          >
            <span className="eh-timeline__marker" aria-hidden="true">{index + 1}</span>
            <div>
              <p className="eh-timeline__title">{step.title}</p>
              <p className="eh-timeline__detail">{step.detail}</p>
            </div>
          </li>
        );
      })}
    </ol>
  );
}
