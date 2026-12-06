/**
 * Operations board.
 *
 * Live reads, where the gateway exposes them:
 *   GET /api/customer/customers                         active customers (agent or admin)
 *   GET /api/session/conversations                      conversations in PostgreSQL
 *   GET /api/orchestrator/agents/availability           virtual-agent heartbeats
 *   GET /api/human/queue                                human queue
 *   GET /api/analytics/analytics/overview               Kafka-derived totals (admin)
 *   GET /api/chat/live/{tenant}/{conversation}/status   owner, lease, Redis, handover timing
 *   GET /api/product/products, /api/order/orders, /api/notification/notifications/unread-count
 *
 * The gateway returns 404 for /health and /metrics, so replica counts, request totals,
 * restart counts, socket gauges, duplicate counters and dead-letter depth are not live.
 */
import { ApiError, api } from "../../../api";
import { formatSeconds } from "../format";
import type { ChartPoint, HealthStatus, MetricChart, OperationsBoard, ServiceHealth, SummaryMetric } from "../types";
import { demoBoard, healthPoints } from "./demoOperations";

interface Probe {
  status: number;
  body: unknown;
}

const PATHS = {
  customers: "customer/customers",
  conversations: "session/conversations?limit=50",
  workers: "orchestrator/agents/availability",
  queue: "human/queue",
  products: "product/products?limit=1",
  orders: "order/orders",
  notifications: "notification/notifications/unread-count",
  analytics: "analytics/analytics/overview?days=1",
} as const;

const LIVE_DETAIL = "Some figures are live API reads. Cards marked Sample or Not exposed have no HTTP source. The gateway hides /health and /metrics, so socket gauges, duplicate counters, dead-letter depth and restart counts stay sample.";
const UNREACHABLE_DETAIL = "Demo Mode. The operations APIs were not reachable, so this board is sample data. Nothing here was read from the cluster.";

async function probe(path: string, token: string): Promise<Probe> {
  try {
    return { status: 200, body: await api(path, { token }) };
  } catch (error) {
    if (error instanceof ApiError) return { status: error.status, body: null };
    return { status: 0, body: null };
  }
}

function list(body: unknown): Record<string, unknown>[] {
  if (!Array.isArray(body)) return [];
  return body.filter((item) => item && typeof item === "object") as Record<string, unknown>[];
}

function statusOf(result: Probe | undefined): HealthStatus {
  if (!result || result.status === 404) return "unavailable";
  if (result.status === 0 || result.status >= 500) return "down";
  if (result.status === 401 || result.status === 403) return "warning";
  if (result.status >= 200 && result.status < 300) return "healthy";
  return "warning";
}

function workerTotal(body: unknown): number | null {
  if (!body || typeof body !== "object" || Array.isArray(body)) return null;
  return Object.values(body as Record<string, { live_workers?: number }>).reduce(
    (sum, item) => sum + (typeof item?.live_workers === "number" ? item.live_workers : 0),
    0,
  );
}

function queueTotal(body: unknown): number | null {
  if (!body || typeof body !== "object") return null;
  const queue = body as { waiting?: unknown; offers?: unknown };
  const waiting = Array.isArray(queue.waiting) ? queue.waiting.length : 0;
  const offers = Array.isArray(queue.offers) ? queue.offers.length : 0;
  return waiting + offers;
}

function numberField(body: unknown, key: string): number | null {
  if (!body || typeof body !== "object") return null;
  const value = (body as Record<string, unknown>)[key];
  return typeof value === "number" ? value : null;
}

function openConversations(rows: Record<string, unknown>[]): number {
  return rows.filter((row) => !["resolved", "closed"].includes(String(row.status ?? "open"))).length;
}

interface HandoverRow {
  started_at?: string;
  completed_at?: string;
}

function latestRecoverySeconds(body: unknown): number | null {
  if (!body || typeof body !== "object") return null;
  const history = (body as { handover_history?: HandoverRow[] }).handover_history;
  if (!Array.isArray(history)) return null;
  const durations = history
    .map((row) => {
      if (!row?.started_at || !row.completed_at) return null;
      const ms = Date.parse(row.completed_at) - Date.parse(row.started_at);
      return Number.isFinite(ms) && ms >= 0 ? ms / 1000 : null;
    })
    .filter((value): value is number => value !== null);
  return durations.length ? durations[durations.length - 1] : null;
}

function dayPoints(body: unknown): ChartPoint[] | null {
  if (!body || typeof body !== "object") return null;
  const daily = (body as { messages_per_day?: Record<string, number> }).messages_per_day;
  if (!daily || typeof daily !== "object") return null;
  const points = Object.entries(daily)
    .filter((entry): entry is [string, number] => typeof entry[1] === "number")
    .map(([label, value]) => ({ label, value }));
  return points.length ? points : null;
}

function liveService(
  id: string,
  name: string,
  status: HealthStatus,
  activity: string,
  extras: Partial<ServiceHealth> = {},
): ServiceHealth {
  const reached = status === "healthy" || status === "warning";
  return {
    id,
    name,
    status,
    replicas: "—",
    lastHeartbeat: reached ? "Responded just now" : "—",
    requestCount: "—",
    errorCount: "—",
    activity,
    restarts: "—",
    source: status === "unavailable" ? "unavailable" : "live",
    ...extras,
  };
}

function summaryItem(base: SummaryMetric, value: string | null, hint: string): SummaryMetric {
  if (value === null) return base;
  return { ...base, value, hint, source: "live" };
}

export function buildLiveBoard(probes: Record<string, Probe>, chat: Probe | null): OperationsBoard {
  const demo = demoBoard();
  const customers = probes.customers?.status === 200 ? list(probes.customers.body) : null;
  const conversations = probes.conversations?.status === 200 ? list(probes.conversations.body) : null;
  const workers = probes.workers?.status === 200 ? workerTotal(probes.workers.body) : null;
  const queue = probes.queue?.status === 200 ? queueTotal(probes.queue.body) : null;
  const messages = numberField(probes.analytics?.body, "messages_total");
  const replayed = numberField(probes.analytics?.body, "messages_replayed");
  const handovers = numberField(probes.analytics?.body, "session_migrations");
  const recovery = chat ? latestRecoverySeconds(chat.body) : null;
  const analyticsLive = probes.analytics?.status === 200;

  const summary = demo.summary.map((item) => {
    switch (item.id) {
      case "active-customers":
        return summaryItem(item, customers ? String(customers.length) : null, "Customers returned by the customer service.");
      case "active-conversations":
        return summaryItem(item, conversations ? String(openConversations(conversations)) : null, "Open conversations in the session service.");
      case "virtual-workers":
        return summaryItem(item, workers === null ? null : String(workers), "Live worker heartbeats from the agent orchestrator.");
      case "human-queue":
        return summaryItem(item, queue === null ? null : String(queue), "Waiting and offered conversations on the human-agent queue.");
      case "kafka-messages":
        return summaryItem(item, analyticsLive && messages !== null ? String(messages) : null, "Messages the analytics service counted from Kafka.");
      case "messages-replayed":
        return summaryItem(item, analyticsLive && replayed !== null ? String(replayed) : null, "Replay totals counted by the analytics service.");
      case "session-handovers":
        return summaryItem(item, analyticsLive && handovers !== null ? String(handovers) : null, "Session migrations counted by the analytics service.");
      case "recovery-duration":
        return summaryItem(item, recovery === null ? null : formatSeconds(recovery), "Latest handover in the Chat Service status response.");
      default:
        return item;
    }
  });

  const chatStatus = chat ? statusOf(chat) : "unavailable";
  const owner = chat?.body && typeof chat.body === "object" ? (chat.body as { owner?: { pod?: string; seconds_since_owner_heartbeat?: number } }).owner : undefined;
  const redisFlag = chat?.body && typeof chat.body === "object" ? (chat.body as { redis_available?: boolean }).redis_available : undefined;
  const workerStatus: HealthStatus = probes.workers?.status === 200 ? (workers && workers > 0 ? "healthy" : "warning") : statusOf(probes.workers);

  const services: ServiceHealth[] = [
    liveService("api-gateway", "API Gateway", "healthy", "Forwarded these API calls, so the gateway is answering."),
    liveService(
      "chat-service",
      "Chat Service",
      chatStatus,
      chatStatus === "healthy"
        ? `Live status answered${owner?.pod ? ` for owner ${owner.pod}` : ""}.`
        : chatStatus === "unavailable"
          ? "No conversation was available to ask for a live-session status."
          : "The live-session status call did not succeed.",
      owner?.seconds_since_owner_heartbeat != null
        ? { lastHeartbeat: `${Math.round(owner.seconds_since_owner_heartbeat)}s since owner heartbeat` }
        : {},
    ),
    liveService("agent-orchestrator", "Agent Orchestrator", statusOf(probes.workers), probes.workers?.status === 200 ? `${workers ?? 0} worker heartbeats reported.` : "Worker heartbeats were not readable."),
    liveService(
      "virtual-agent-service",
      "Virtual-Agent Service",
      workerStatus,
      probes.workers?.status === 200
        ? `${workers ?? 0} live workers. This is inferred from orchestrator heartbeats, not a direct health check.`
        : "No heartbeat read. The virtual-agent service has no public HTTP health route.",
      workers !== null ? { replicas: String(workers) } : {},
    ),
    liveService("human-agent-service", "Human-Agent Service", statusOf(probes.queue), probes.queue?.status === 200 ? `${queue ?? 0} conversations waiting or offered.` : "The queue was not readable for this account."),
    liveService("product-service", "Product Service", statusOf(probes.products), probes.products?.status === 200 ? "Catalog endpoint answered." : "Catalog endpoint did not answer."),
    liveService("order-service", "Order Service", statusOf(probes.orders), probes.orders?.status === 200 ? "Order list answered." : "Order list did not answer."),
    liveService("notification-service", "Notification Service", statusOf(probes.notifications), probes.notifications?.status === 200 ? "Unread-count endpoint answered." : "Notification endpoint did not answer."),
    liveService("analytics-service", "Analytics Service", statusOf(probes.analytics), analyticsLive ? "Overview totals answered." : "Overview totals were not readable for this account."),
    liveService("kafka", "Kafka", "unavailable", "No broker admin endpoint is exposed through the gateway. Message totals above come from analytics."),
    liveService(
      "redis",
      "Redis",
      redisFlag === true ? "healthy" : redisFlag === false ? "down" : "unavailable",
      redisFlag === true
        ? "Chat Service reported the session store as available."
        : redisFlag === false
          ? "Chat Service reported Redis unavailable."
          : "Redis health is only present on a live-session status response.",
    ),
    liveService(
      "postgresql",
      "PostgreSQL",
      statusOf(probes.conversations),
      probes.conversations?.status === 200
        ? "The session service read conversations from PostgreSQL."
        : "The session service did not return conversations.",
    ),
  ];

  const kafkaPoints = dayPoints(probes.analytics?.body) ?? (analyticsLive && messages !== null ? [{ label: "Window", value: messages }] : null);
  const charts: MetricChart[] = demo.charts.map((item) => {
    if (item.id === "kafka-activity" && kafkaPoints) {
      return { ...item, source: "live", points: kafkaPoints, unit: "messages" };
    }
    if (item.id === "messages-replayed" && analyticsLive && replayed !== null) {
      return { ...item, source: "live", points: [{ label: "Window", value: replayed }] };
    }
    if (item.id === "session-handovers" && analyticsLive && handovers !== null) {
      return { ...item, source: "live", points: [{ label: "Window", value: handovers }] };
    }
    if (item.id === "recovery-duration" && recovery !== null) {
      return { ...item, source: "live", points: [{ label: "Latest", value: Math.round(recovery * 10) / 10 }] };
    }
    if (item.id === "service-health") {
      return { ...item, source: "live", points: healthPoints(services) };
    }
    return item;
  });

  return { mode: "live", detail: LIVE_DETAIL, summary, services, charts };
}

export async function loadOperationsBoard(demo: boolean, token: string): Promise<OperationsBoard> {
  if (demo) return demoBoard();
  const entries = await Promise.all(
    (Object.keys(PATHS) as (keyof typeof PATHS)[]).map(async (key) => [key, await probe(PATHS[key], token)] as const),
  );
  const probes = Object.fromEntries(entries) as Record<string, Probe>;
  const statuses = Object.values(probes).map((item) => item.status);
  const anyOk = statuses.some((status) => status >= 200 && status < 300);
  const anyDenied = statuses.some((status) => status === 401 || status === 403);
  if (!anyOk && anyDenied) {
    throw new ApiError(403, "This account cannot read operations data.");
  }
  if (!anyOk) return { ...demoBoard(), detail: UNREACHABLE_DETAIL };

  let chat: Probe | null = null;
  const rows = probes.conversations?.status === 200 ? list(probes.conversations.body) : [];
  const open = rows.find((row) => !["resolved", "closed"].includes(String(row.status ?? "open")));
  const conversationId = typeof open?.id === "string" ? open.id : "";
  const tenantId = typeof open?.tenant_id === "string" ? open.tenant_id : "";
  if (conversationId && tenantId) {
    chat = await probe(`chat/live/${tenantId}/${conversationId}/status`, token);
  }
  return buildLiveBoard(probes, chat);
}
