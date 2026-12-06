/** Architecture map, analytics panels, and the demo control center. */

export type ArchKind = "ui" | "application" | "infrastructure";
export type ArchStatus = "healthy" | "failed" | "unknown";
export type ArchRuntime = "simulated" | "local" | "not-exposed";
export type EdgeVia = "WebSocket" | "REST" | "gRPC" | "Kafka event" | "Redis session state" | "PostgreSQL durable storage";

export interface ArchComponent {
  id: string;
  name: string;
  kind: ArchKind;
  technology: string;
  summary: string;
  talksTo: string[];
  example: string;
  failure: string;
  status: ArchStatus;
  runtime: ArchRuntime;
  runtimeNote: string;
}

export interface ArchEdge {
  from: string;
  to: string;
  via: EdgeVia;
  /** Dotted on the map. Only Kafka is asynchronous. */
  async: boolean;
}

export interface ArchitectureBoard {
  mode: "demo" | "live";
  detail: string;
  components: ArchComponent[];
  edges: ArchEdge[];
}

export type DataLabel = "live" | "demo" | "simulated" | "unavailable";

export interface AnalyticsPoint {
  label: string;
  value: number;
}

export interface AnalyticsPanel {
  id: string;
  title: string;
  service: string;
  label: DataLabel;
  hint: string;
  value?: string;
  points?: AnalyticsPoint[];
  rows?: { label: string; value: string }[];
  empty?: boolean;
}

export interface AnalyticsSnapshot {
  mode: "demo" | "live";
  detail: string;
  tenantId: string;
  days: number;
  messagesProcessed: number;
  byAgent: Record<string, number>;
  byEvent: Record<string, number>;
  escalations: number;
  humanWaitSeconds: number | null;
  kafkaByDay: Record<string, number>;
  handovers: number;
  replayed: number;
  perMinute: AnalyticsPoint[] | null;
  p95Seconds: number | null;
  duplicates: number | null;
  failedEvents: number | null;
  deadLetters: number | null;
  workers: { label: string; value: number }[] | null;
  errorRate: string | null;
  satisfaction: string | null;
  fieldLabels: Record<string, DataLabel>;
}

export interface AnalyticsFilter {
  range: "15m" | "1h" | "24h" | "7d";
  tenant: string;
  agent: string;
  event: string;
  service: string;
}

export type DemoAction =
  | "start"
  | "order"
  | "product"
  | "return"
  | "escalate"
  | "fail"
  | "reconnect"
  | "replay"
  | "kafka"
  | "redis"
  | "postgres"
  | "reset";

export interface DemoEvent {
  id: string;
  title: string;
  detail: string;
  service: string;
  source: "simulated";
}

export interface DemoState {
  failed: boolean;
  events: DemoEvent[];
  latest: DemoEvent | null;
}
