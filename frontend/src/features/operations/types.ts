/** Operations dashboard and the session-recovery walkthrough. */

export type HealthStatus = "healthy" | "warning" | "down" | "unavailable";

export type DataSource = "live" | "sample";

export interface SummaryMetric {
  id: string;
  label: string;
  value: string;
  hint: string;
  source: DataSource;
}

export interface ServiceHealth {
  id: string;
  name: string;
  status: HealthStatus;
  replicas: string;
  lastHeartbeat: string;
  requestCount: string;
  errorCount: string;
  activity: string;
  restarts: string;
  source: DataSource | "unavailable";
}

export interface ChartPoint {
  label: string;
  value: number;
  tone?: HealthStatus;
}

export interface MetricChart {
  id: string;
  label: string;
  unit: string;
  source: DataSource;
  points: ChartPoint[];
}

export interface OperationsBoard {
  mode: "demo" | "live";
  detail: string;
  summary: SummaryMetric[];
  services: ServiceHealth[];
  charts: MetricChart[];
}

export type RecoveryPhase = "idle" | "connected" | "failed" | "handover" | "completed";

export interface TimelineStep {
  title: string;
  detail: string;
}

export interface RecoveryFacts {
  oldPodId: string;
  newPodId: string;
  conversationId: string;
  tenantId: string;
  sessionVersion: string;
  lastAcknowledged: string;
  currentSequence: string;
  replayCount: string;
  duplicateCount: string;
  recoveryDuration: string;
  owner: string;
  leaseStatus: string;
  connectionStatus: string;
}

/** A Chat Service recovery-status payload, shown beside the simulation when the call succeeds. */
export interface LiveSessionView {
  conversationId: string;
  tenantId: string;
  servedBy: string;
  ownerPod: string;
  previousPod: string;
  generation: string;
  leaseStatus: string;
  lastAcknowledged: string;
  headSequence: string;
  replayEvents: string;
  redis: string;
  handoverCount: string;
}

export interface RecoveryContext {
  mode: "demo" | "live" | "simulated";
  detail: string;
  live: LiveSessionView | null;
}
