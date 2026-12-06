import type { ChartPoint, MetricChart, OperationsBoard, ServiceHealth, SummaryMetric } from "../types";

const SAMPLE = "Sample figure for the walkthrough. No operations API returned this number.";

function metric(id: string, label: string, value: string, hint: string, source: SummaryMetric["source"] = "sample"): SummaryMetric {
  return { id, label, value, hint, source };
}

function points(values: number[]): ChartPoint[] {
  return values.map((value, index) => ({
    label: index === values.length - 1 ? "Now" : `T-${values.length - 1 - index}`,
    value,
  }));
}

function chart(id: string, label: string, unit: string, values: number[], source: MetricChart["source"] = "sample"): MetricChart {
  return { id, label, unit, source, points: points(values) };
}

const SERVICES: ServiceHealth[] = [
  {
    id: "api-gateway",
    name: "API Gateway",
    status: "healthy",
    replicas: "2",
    lastHeartbeat: "4s ago",
    requestCount: "820",
    errorCount: "0",
    activity: "Proxying /api and /ws to the service pods.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "chat-service",
    name: "Chat Service",
    status: "healthy",
    replicas: "2",
    lastHeartbeat: "2s ago",
    requestCount: "410",
    errorCount: "0",
    activity: "conv-1042 is owned by chat-service-7c4b9d8f-pod1.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "agent-orchestrator",
    name: "Agent Orchestrator",
    status: "healthy",
    replicas: "2",
    lastHeartbeat: "6s ago",
    requestCount: "190",
    errorCount: "0",
    activity: "Classifying customer messages onto agent topics.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "virtual-agent-service",
    name: "Virtual-Agent Service",
    status: "warning",
    replicas: "13",
    lastHeartbeat: "8s ago",
    requestCount: "640",
    errorCount: "3",
    activity: "Billing workers have no heartbeat. The other agents are answering.",
    restarts: "1",
    source: "sample",
  },
  {
    id: "human-agent-service",
    name: "Human-Agent Service",
    status: "healthy",
    replicas: "2",
    lastHeartbeat: "5s ago",
    requestCount: "40",
    errorCount: "0",
    activity: "3 conversations are waiting for a person.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "product-service",
    name: "Product Service",
    status: "healthy",
    replicas: "2",
    lastHeartbeat: "12s ago",
    requestCount: "88",
    errorCount: "0",
    activity: "Serving catalog and recommendation reads.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "order-service",
    name: "Order Service",
    status: "warning",
    replicas: "2",
    lastHeartbeat: "20s ago",
    requestCount: "54",
    errorCount: "6",
    activity: "Delivery-date lookups are timing out.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "notification-service",
    name: "Notification Service",
    status: "down",
    replicas: "0 / 1",
    lastHeartbeat: "45s ago",
    requestCount: "12",
    errorCount: "12",
    activity: "No heartbeat. The process is not answering.",
    restarts: "2",
    source: "sample",
  },
  {
    id: "analytics-service",
    name: "Analytics Service",
    status: "healthy",
    replicas: "1",
    lastHeartbeat: "15s ago",
    requestCount: "210",
    errorCount: "0",
    activity: "Aggregating today's Kafka events into daily metrics.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "kafka",
    name: "Kafka",
    status: "unavailable",
    replicas: "—",
    lastHeartbeat: "—",
    requestCount: "—",
    errorCount: "—",
    activity: "No broker admin endpoint is exposed to the browser.",
    restarts: "—",
    source: "unavailable",
  },
  {
    id: "redis",
    name: "Redis",
    status: "healthy",
    replicas: "1",
    lastHeartbeat: "1s ago",
    requestCount: "960",
    errorCount: "0",
    activity: "Holding session leases and dedupe keys.",
    restarts: "0",
    source: "sample",
  },
  {
    id: "postgresql",
    name: "PostgreSQL",
    status: "healthy",
    replicas: "1",
    lastHeartbeat: "3s ago",
    requestCount: "300",
    errorCount: "0",
    activity: "Conversation and message rows are committing.",
    restarts: "0",
    source: "sample",
  },
];

export const DEMO_DETAIL = "Demo Mode. The operations APIs were not called. Every number on this page is sample data for a lab tenant.";

export function demoBoard(): OperationsBoard {
  const services = SERVICES.map((service) => ({ ...service }));
  return {
    mode: "demo",
    detail: DEMO_DETAIL,
    summary: [
      metric("active-customers", "Active customers", "18", SAMPLE),
      metric("websocket-connections", "Active WebSocket connections", "7", SAMPLE),
      metric("active-conversations", "Active conversations", "11", SAMPLE),
      metric("virtual-workers", "Virtual-agent workers", "13", SAMPLE),
      metric("human-queue", "Human-agent queue size", "3", SAMPLE),
      metric("kafka-messages", "Kafka messages processed", "1482", SAMPLE),
      metric("messages-replayed", "Messages replayed", "26", SAMPLE),
      metric("duplicates-prevented", "Duplicate messages prevented", "4", SAMPLE),
      metric("session-handovers", "Session handovers", "3", SAMPLE),
      metric("recovery-duration", "Recovery duration", "1.8 s", SAMPLE),
      metric("failed-events", "Failed events", "2", SAMPLE),
      metric("dead-letters", "Dead-letter messages", "1", SAMPLE),
    ],
    services,
    charts: [
      chart("recovery-duration", "Recovery duration", "s", [2.4, 1.1, 3, 0.8, 1.8, 1.6]),
      chart("websocket-connections", "Active WebSocket connections", "sockets", [4, 6, 5, 8, 7, 7]),
      chart("kafka-activity", "Kafka activity", "messages", [180, 220, 190, 260, 240, 210]),
      chart("messages-replayed", "Messages replayed", "messages", [0, 4, 0, 12, 2, 8]),
      chart("session-handovers", "Session handovers", "handovers", [0, 1, 0, 1, 0, 1]),
      chart("failed-events", "Failed events", "events", [0, 0, 1, 0, 1, 0]),
      {
        id: "service-health",
        label: "Current service health",
        unit: "services",
        source: "sample",
        points: healthPoints(services),
      },
    ],
  };
}

export function healthPoints(services: ServiceHealth[]): ChartPoint[] {
  const order = [
    ["healthy", "Healthy"],
    ["warning", "Warning"],
    ["down", "Down"],
    ["unavailable", "Unavailable"],
  ] as const;
  return order.map(([status, label]) => ({
    label,
    value: services.filter((service) => service.status === status).length,
    tone: status,
  }));
}
