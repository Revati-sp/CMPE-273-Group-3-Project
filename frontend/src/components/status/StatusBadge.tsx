import type { ReactNode } from "react";
import type { Tone } from "../../types/connection";

/** Pill-shaped status label. The text carries the meaning; colour only reinforces it. */
export function StatusBadge({ tone = "neutral", dot = true, pulse = false, children, title }: {
  tone?: Tone;
  dot?: boolean;
  pulse?: boolean;
  children: ReactNode;
  title?: string;
}) {
  return (
    <span className={`eh-badge eh-badge--${tone} ${pulse ? "eh-badge--pulse" : ""}`} title={title}>
      {dot && <span className="eh-badge__dot" aria-hidden="true" />}
      {children}
    </span>
  );
}
