import type { AgentHealth, AgentId, AgentStatus, HumanStatus, VirtualAgent } from "./types";

const NAMES: Record<AgentId, string> = {
  product_advisor: "Product Advisor",
  order_tracking: "Order Tracking",
  returns_refunds: "Returns and Refunds",
  billing: "Billing",
  technical_support: "Technical Support",
  faq: "FAQ",
  complaint_management: "Complaint Management",
  supervisor: "Supervisor",
};

export function agentName(id: AgentId): string {
  return NAMES[id];
}

export function topicFor(id: AgentId): string {
  return `chat.agent-tasks.${id}`;
}

export function sentenceCase(value: string): string {
  const text = value.replaceAll("_", " ").trim();
  if (!text) return "";
  return text.charAt(0).toUpperCase() + text.slice(1);
}

export function statusLabel(status: AgentStatus | HumanStatus): string {
  if (status === "offline") return "Unavailable";
  if (status === "busy") return "Busy";
  return "Available";
}

export function healthLabel(health: AgentHealth): string {
  if (health === "unhealthy") return "Unhealthy";
  if (health === "degraded") return "Degraded";
  return "Healthy";
}

export function sourceMark(source: "sample" | "live"): string {
  return source === "live" ? "live" : "sample";
}

/** Relative time for a last-activity timestamp. */
export function formatAgo(iso: string, now = Date.now()): string {
  const delta = Math.max(0, now - new Date(iso).getTime());
  const minutes = Math.round(delta / 60000);
  if (minutes < 1) return "just now";
  if (minutes < 60) return `${minutes} minute${minutes === 1 ? "" : "s"} ago`;
  const hours = Math.round(minutes / 60);
  return `${hours} hour${hours === 1 ? "" : "s"} ago`;
}

export function formatDuration(totalSeconds: number): string {
  const seconds = Math.max(0, Math.floor(totalSeconds));
  const minutes = Math.floor(seconds / 60);
  const rest = seconds % 60;
  if (minutes <= 0) return `${rest}s`;
  return `${minutes}m ${rest.toString().padStart(2, "0")}s`;
}

/** SLA target used only in the browser. The queue API has no deadline field. */
export function slaTargetSeconds(priority: number): number {
  if (priority >= 3) return 2 * 60;
  if (priority === 2) return 5 * 60;
  return 8 * 60;
}

export function formatCount(value: number): string {
  return new Intl.NumberFormat("en-US").format(value);
}

export function formatResponseTime(ms: number): string {
  if (ms <= 0) return "—";
  if (ms < 1000) return `${ms} ms`;
  return `${(ms / 1000).toFixed(1)} s`;
}

export function findAgent(agents: VirtualAgent[], id: AgentId): VirtualAgent | undefined {
  return agents.find((agent) => agent.id === id);
}
