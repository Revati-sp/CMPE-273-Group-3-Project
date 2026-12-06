/**
 * Live-connection states shown across the app (top bar indicator, customer chat, and later
 * Ramya's agent and operations pages). Each maps to one label, tone and description.
 */
export type ConnectionState =
  | "idle"
  | "connecting"
  | "connected"
  | "disconnected"
  | "reconnecting"
  | "recovering"
  | "replaying"
  | "recovered"
  | "recovery_failed";

export type Tone = "success" | "warning" | "danger" | "info" | "neutral" | "demo";

export const CONNECTION_STATES: Record<ConnectionState, { label: string; tone: Tone; pulse?: boolean; description: string }> = {
  idle: { label: "Not connected", tone: "neutral", description: "No live connection has been opened yet." },
  connecting: { label: "Connecting", tone: "info", pulse: true, description: "Opening a live connection to Chat Service." },
  connected: { label: "Connected", tone: "success", description: "Live: messages arrive as they are sent." },
  disconnected: { label: "Disconnected", tone: "neutral", description: "The live connection is closed." },
  reconnecting: { label: "Reconnecting", tone: "warning", pulse: true, description: "The connection dropped; trying again." },
  recovering: { label: "Recovering session", tone: "warning", pulse: true, description: "A Chat Service pod is claiming the session." },
  replaying: { label: "Replay in progress", tone: "info", pulse: true, description: "Missed messages are being replayed in order." },
  recovered: { label: "Session recovered", tone: "success", description: "Reconnected; every missed message was replayed." },
  recovery_failed: { label: "Recovery failed", tone: "danger", description: "The session could not be recovered automatically." },
};

/** Shared connection summary published by whichever page owns the live connection. */
export interface ConnectionSummary {
  state: ConnectionState;
  /** What is connected, for example "Customer chat". */
  source: string;
  pod?: string;
  demo?: boolean;
}
