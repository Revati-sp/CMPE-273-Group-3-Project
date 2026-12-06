/**
 * Analytics snapshot.
 *
 * GET /api/analytics/analytics/overview is the only metrics document, and it is daily.
 * GET /api/orchestrator/agents/availability supplies worker heartbeats.
 * Per-minute rates, P95, duplicate counts, failed events, dead letters, and error rate
 * are not in either API. Live mode leaves those unavailable instead of inventing them.
 */
import { ApiError, api } from "../../../api";
import type { AnalyticsFilter, AnalyticsPanel, AnalyticsSnapshot, DataLabel } from "../types";

interface Overview {
  tenant_id?: string;
  messages_total?: number;
  messages_by_type?: Record<string, number>;
  routed_to_agent?: Record<string, number>;
  escalations?: number;
  average_human_wait_seconds?: number;
  messages_per_day?: Record<string, number>;
  session_migrations?: number;
  messages_replayed?: number;
  average_rating?: number | null;
  ratings_count?: number;
}

const AGENTS = [
  "product_advisor",
  "order_tracking",
  "returns_refunds",
  "billing",
  "technical_support",
  "faq",
  "complaint_management",
  "supervisor",
];

const AGENT_LABEL: Record<string, string> = {
  product_advisor: "Product Advisor",
  order_tracking: "Order Tracking",
  returns_refunds: "Returns and Refunds",
  billing: "Billing",
  technical_support: "Technical Support",
  faq: "FAQ",
  complaint_management: "Complaint Management",
  supervisor: "Supervisor",
};

export const RANGE_DAYS: Record<AnalyticsFilter["range"], number> = {
  "15m": 1,
  "1h": 1,
  "24h": 1,
  "7d": 7,
};

const DEMO_DETAIL = "Demo Mode. The analytics API was not called. Figures marked Demo data stand in for that API. Figures marked Simulated data are not returned by any EngageHub endpoint.";
const UNREACHABLE_DETAIL = "Demo Mode. The analytics API was not reachable, so these figures are demo and simulated data.";
const LIVE_DETAIL = "Live backend data comes from the analytics overview and worker heartbeats. The API is daily, so 15 minutes and 1 hour still use today's totals. Per-minute rate, P95, duplicates, failed events, dead letters, and error rate are not in the API.";

function demoSnapshot(tenantId: string): AnalyticsSnapshot {
  const acme = tenantId === "acme";
  return {
    mode: "demo",
    detail: DEMO_DETAIL,
    tenantId,
    days: 1,
    messagesProcessed: acme ? 1482 : 0,
    byAgent: acme
      ? { product_advisor: 22, order_tracking: 40, returns_refunds: 11, billing: 6, technical_support: 9, faq: 18, complaint_management: 4, supervisor: 0 }
      : {},
    byEvent: acme ? { customer_message: 620, agent_message: 700, human_message: 40, system_message: 0 } : {},
    escalations: acme ? 6 : 0,
    humanWaitSeconds: acme ? 42 : null,
    kafkaByDay: acme ? { "2026-12-04": 180, "2026-12-05": 240, "2026-12-06": 210 } : {},
    handovers: acme ? 3 : 0,
    replayed: acme ? 26 : 0,
    perMinute: acme ? [{ label: "12:40", value: 4 }, { label: "12:41", value: 6 }, { label: "12:42", value: 3 }, { label: "12:43", value: 5 }] : null,
    p95Seconds: acme ? 4.8 : null,
    duplicates: acme ? 4 : null,
    failedEvents: acme ? 2 : null,
    deadLetters: acme ? 1 : null,
    workers: acme
      ? AGENTS.map((id) => ({ label: AGENT_LABEL[id], value: id === "billing" ? 0 : 2 }))
      : [],
    errorRate: acme ? "0.4%" : null,
    satisfaction: acme ? "4.6 / 5 from 12 ratings" : null,
    fieldLabels: {
      messages: "demo",
      agents: "demo",
      events: "demo",
      escalations: "demo",
      wait: "demo",
      kafka: "demo",
      handovers: "demo",
      replayed: "demo",
      workers: "demo",
      satisfaction: acme ? "demo" : "unavailable",
      perMinute: "simulated",
      p95: "simulated",
      duplicates: "simulated",
      failed: "simulated",
      deadLetters: "simulated",
      errorRate: "simulated",
    },
  };
}

function numbers(record: Record<string, number> | undefined): Record<string, number> {
  if (!record) return {};
  return Object.fromEntries(Object.entries(record).filter((entry): entry is [string, number] => typeof entry[1] === "number"));
}

export function snapshotFromOverview(overview: Overview, workers: { label: string; value: number }[] | null, days: number): AnalyticsSnapshot {
  const rating = typeof overview.average_rating === "number" ? `${overview.average_rating} / 5 from ${overview.ratings_count ?? 0} ratings` : null;
  return {
    mode: "live",
    detail: LIVE_DETAIL,
    tenantId: overview.tenant_id ?? "",
    days,
    messagesProcessed: overview.messages_total ?? 0,
    byAgent: numbers(overview.routed_to_agent),
    byEvent: numbers(overview.messages_by_type),
    escalations: overview.escalations ?? 0,
    humanWaitSeconds: typeof overview.average_human_wait_seconds === "number" ? overview.average_human_wait_seconds : null,
    kafkaByDay: numbers(overview.messages_per_day),
    handovers: overview.session_migrations ?? 0,
    replayed: overview.messages_replayed ?? 0,
    perMinute: null,
    p95Seconds: null,
    duplicates: null,
    failedEvents: null,
    deadLetters: null,
    workers,
    errorRate: null,
    satisfaction: rating,
    fieldLabels: {
      messages: "live",
      agents: "live",
      events: "live",
      escalations: "live",
      wait: "live",
      kafka: "live",
      handovers: "live",
      replayed: "live",
      workers: workers ? "live" : "unavailable",
      satisfaction: rating ? "live" : "unavailable",
      perMinute: "unavailable",
      p95: "unavailable",
      duplicates: "unavailable",
      failed: "unavailable",
      deadLetters: "unavailable",
      errorRate: "unavailable",
    },
  };
}

export async function loadAnalytics(demo: boolean, token: string, tenantId: string, range: AnalyticsFilter["range"]): Promise<AnalyticsSnapshot> {
  if (demo) return { ...demoSnapshot(tenantId), days: RANGE_DAYS[range] };
  try {
    const days = RANGE_DAYS[range];
    const [overview, availability] = await Promise.all([
      api<Overview>(`analytics/analytics/overview?days=${days}`, { token }),
      api<Record<string, { live_workers?: number }>>("orchestrator/agents/availability", { token }).catch((error: unknown) => {
        if (error instanceof ApiError && (error.status === 401 || error.status === 403)) return null;
        return null;
      }),
    ]);
    const workers = availability
      ? Object.entries(availability).map(([id, info]) => ({ label: AGENT_LABEL[id] ?? id, value: info?.live_workers ?? 0 }))
      : null;
    return snapshotFromOverview(overview, workers, days);
  } catch (error) {
    if (error instanceof ApiError && (error.status === 401 || error.status === 403)) throw error;
    return { ...demoSnapshot(tenantId), detail: UNREACHABLE_DETAIL, days: RANGE_DAYS[range] };
  }
}

const LABEL_TEXT: Record<DataLabel, string> = {
  live: "Live backend data",
  demo: "Demo data",
  simulated: "Simulated data",
  unavailable: "Not available",
};

export function dataLabel(label: DataLabel): string {
  return LABEL_TEXT[label];
}

function rowsFrom(record: Record<string, number>, names?: Record<string, string>): { label: string; value: string }[] {
  return Object.entries(record).map(([key, value]) => ({ label: names?.[key] ?? key.replaceAll("_", " "), value: String(value) }));
}

export function panelsFor(snapshot: AnalyticsSnapshot, filter: AnalyticsFilter): AnalyticsPanel[] {
  if (filter.tenant !== snapshot.tenantId) return [];
  const agentRows = rowsFrom(snapshot.byAgent, AGENT_LABEL).filter((row) => filter.agent === "all" || AGENT_LABEL[filter.agent] === row.label || filter.agent === row.label);
  const eventRows = rowsFrom(snapshot.byEvent).filter((row) => filter.event === "all" || row.label.replaceAll(" ", "_") === filter.event || row.label === filter.event);
  const agentEmpty = filter.agent !== "all" && agentRows.every((row) => row.value === "0");
  const eventEmpty = filter.event !== "all" && eventRows.length === 0;

  const panels: AnalyticsPanel[] = [
    {
      id: "per-minute",
      title: "Conversations per minute",
      service: "analytics",
      label: snapshot.fieldLabels.perMinute,
      hint: snapshot.perMinute ? "A sample minute-by-minute series. The analytics API does not report this." : "The analytics API reports daily totals, not a per-minute rate.",
      points: snapshot.perMinute ?? undefined,
      empty: !snapshot.perMinute,
      value: snapshot.perMinute ? undefined : "Not available",
    },
    {
      id: "messages",
      title: "Messages processed",
      service: "analytics",
      label: snapshot.fieldLabels.messages,
      hint: "Messages the analytics service counted.",
      value: String(snapshot.messagesProcessed),
      empty: snapshot.messagesProcessed === 0 && snapshot.mode === "demo" && Object.keys(snapshot.byAgent).length === 0,
    },
    {
      id: "by-agent",
      title: "Messages by virtual-agent type",
      service: "orchestrator",
      label: snapshot.fieldLabels.agents,
      hint: "From routed_to_agent.",
      rows: agentEmpty ? [] : agentRows,
      empty: agentEmpty || agentRows.length === 0,
    },
    {
      id: "escalations",
      title: "Human escalations",
      service: "human-agent",
      label: snapshot.fieldLabels.escalations,
      hint: "Escalations counted by analytics.",
      value: String(snapshot.escalations),
    },
    {
      id: "avg-response",
      title: "Average response time",
      service: "analytics",
      label: snapshot.fieldLabels.wait,
      hint: snapshot.humanWaitSeconds == null ? "Not returned." : "This is average human wait from the analytics API, not virtual-agent latency.",
      value: snapshot.humanWaitSeconds == null ? "Not available" : `${snapshot.humanWaitSeconds}s`,
      empty: snapshot.humanWaitSeconds == null,
    },
    {
      id: "p95",
      title: "P95 response time",
      service: "analytics",
      label: snapshot.fieldLabels.p95,
      hint: "The analytics API does not return a percentile.",
      value: snapshot.p95Seconds == null ? "Not available" : `${snapshot.p95Seconds}s`,
      empty: snapshot.p95Seconds == null,
    },
    {
      id: "kafka",
      title: "Kafka event activity",
      service: "kafka",
      label: snapshot.fieldLabels.kafka,
      hint: "Messages per day recorded by analytics. This is not broker throughput.",
      points: Object.entries(snapshot.kafkaByDay).map(([label, value]) => ({ label, value })),
      empty: Object.keys(snapshot.kafkaByDay).length === 0,
    },
    {
      id: "handovers",
      title: "Session handovers",
      service: "chat",
      label: snapshot.fieldLabels.handovers,
      hint: "session_migrations from analytics.",
      value: String(snapshot.handovers),
    },
    {
      id: "replayed",
      title: "Messages replayed",
      service: "chat",
      label: snapshot.fieldLabels.replayed,
      hint: "messages_replayed from analytics.",
      value: String(snapshot.replayed),
    },
    {
      id: "duplicates",
      title: "Duplicate messages prevented",
      service: "chat",
      label: snapshot.fieldLabels.duplicates,
      hint: "Prometheus holds this counter. The gateway does not expose /metrics.",
      value: snapshot.duplicates == null ? "Not available" : String(snapshot.duplicates),
      empty: snapshot.duplicates == null,
    },
    {
      id: "failed",
      title: "Failed events",
      service: "kafka",
      label: snapshot.fieldLabels.failed,
      hint: "No HTTP API lists failed events.",
      value: snapshot.failedEvents == null ? "Not available" : String(snapshot.failedEvents),
      empty: snapshot.failedEvents == null,
    },
    {
      id: "dead-letters",
      title: "Dead-letter messages",
      service: "kafka",
      label: snapshot.fieldLabels.deadLetters,
      hint: "Dead-letter topics are not exposed to the browser.",
      value: snapshot.deadLetters == null ? "Not available" : String(snapshot.deadLetters),
      empty: snapshot.deadLetters == null,
    },
    {
      id: "workers",
      title: "Active virtual-agent workers",
      service: "virtual-agent",
      label: snapshot.fieldLabels.workers,
      hint: "Heartbeats from the agent orchestrator.",
      rows: (snapshot.workers ?? []).map((row) => ({ label: row.label, value: String(row.value) })),
      empty: !snapshot.workers || snapshot.workers.length === 0,
    },
    {
      id: "error-rate",
      title: "Service error rate",
      service: "gateway",
      label: snapshot.fieldLabels.errorRate,
      hint: "Request error totals stay on /metrics, which the gateway hides.",
      value: snapshot.errorRate ?? "Not available",
      empty: snapshot.errorRate == null,
    },
    {
      id: "by-event",
      title: "Messages by event type",
      service: "analytics",
      label: snapshot.fieldLabels.events,
      hint: "messages_by_type from analytics.",
      rows: eventEmpty ? [] : eventRows,
      empty: eventEmpty,
    },
    {
      id: "satisfaction",
      title: "Customer satisfaction",
      service: "analytics",
      label: snapshot.fieldLabels.satisfaction,
      hint: snapshot.satisfaction ? "Average rating from analytics." : "Placeholder until customers submit ratings.",
      value: snapshot.satisfaction ?? "No ratings yet",
      empty: !snapshot.satisfaction,
    },
  ];

  return filter.service === "all" ? panels : panels.filter((panel) => panel.service === filter.service);
}

export function viewIsEmpty(snapshot: AnalyticsSnapshot, filter: AnalyticsFilter): boolean {
  if (filter.tenant !== snapshot.tenantId) return true;
  if (filter.service === "audit") return true;
  const panels = panelsFor(snapshot, filter);
  return panels.length === 0 || (snapshot.messagesProcessed === 0 && Object.keys(snapshot.byAgent).length === 0 && filter.service === "all" && filter.agent === "all");
}
