import type { HealthStatus } from "./types";

export const HEALTH_LABEL: Record<HealthStatus, string> = {
  healthy: "Healthy",
  warning: "Warning",
  down: "Down",
  unavailable: "Unavailable",
};

export function formatSeconds(seconds: number): string {
  const rounded = Math.round(seconds * 10) / 10;
  return `${rounded} s`;
}

export function sourceMark(source: "live" | "sample" | "unavailable"): string {
  if (source === "live") return "Live";
  if (source === "unavailable") return "Not exposed";
  return "Sample";
}
