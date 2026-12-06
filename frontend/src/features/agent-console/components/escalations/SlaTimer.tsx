import { useEffect, useState } from "react";
import { formatDuration, slaTargetSeconds } from "../../format";

/** Countdown against a browser-side target derived from priority and enqueue time. */
export function SlaTimer({ enqueuedAt, priority }: { enqueuedAt?: string | null; priority: number }) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);
  if (!enqueuedAt) return <span>Enqueue time unavailable</span>;
  const elapsed = Math.max(0, Math.floor((now - new Date(enqueuedAt).getTime()) / 1000));
  const target = slaTargetSeconds(priority);
  const over = elapsed - target;
  return (
    <span className={over >= 0 ? "eh-sla eh-sla--over" : "eh-sla"} role="timer" aria-label="SLA timer">
      {over >= 0 ? `Over SLA by ${formatDuration(over)}` : `${formatDuration(target - elapsed)} remaining`}
      <span className="eh-muted"> · target {formatDuration(target)}, calculated in the browser</span>
    </span>
  );
}
