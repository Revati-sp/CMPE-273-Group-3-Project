import { CONNECTION_STATES, type ConnectionState } from "../../types/connection";
import { StatusBadge } from "./StatusBadge";

/** Live-connection state as a badge, for example "Connected · chat-service-7c9f". */
export function ConnectionIndicator({ state, pod, demo, compact = false }: {
  state: ConnectionState;
  pod?: string;
  demo?: boolean;
  compact?: boolean;
}) {
  const info = CONNECTION_STATES[state];
  return (
    <span className="eh-row" style={{ gap: 6 }} aria-live="polite">
      <StatusBadge tone={info.tone} pulse={info.pulse} title={info.description}>
        {info.label}
        {!compact && pod ? <span className="eh-mono" style={{ fontWeight: 500 }}>· {pod}</span> : null}
      </StatusBadge>
      {demo && <StatusBadge tone="demo" dot={false}>Demo mode</StatusBadge>}
    </span>
  );
}
