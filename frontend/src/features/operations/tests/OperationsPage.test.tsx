import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import type { Session } from "../../../api";
import { renderWithProviders, signIn, signInDemo, stubFetch, stubFetchOffline } from "../../../test/render";
import { OperationsPage } from "../pages/Operations";

const SUMMARY = [
  "Active customers",
  "Active WebSocket connections",
  "Active conversations",
  "Virtual-agent workers",
  "Human-agent queue size",
  "Kafka messages processed",
  "Messages replayed",
  "Duplicate messages prevented",
  "Session handovers",
  "Recovery duration",
  "Failed events",
  "Dead-letter messages",
];

const SERVICES = [
  "API Gateway",
  "Chat Service",
  "Agent Orchestrator",
  "Virtual-Agent Service",
  "Human-Agent Service",
  "Product Service",
  "Order Service",
  "Notification Service",
  "Analytics Service",
  "Kafka",
  "Redis",
  "PostgreSQL",
];

const ADMIN: Session = {
  token: "jwt-admin",
  user: { id: "admin-acme", tenant_id: "acme", email: "admin@acme.example", name: "Avery Quinn", role: "admin" },
};

function renderOperations() {
  return renderWithProviders(<OperationsPage />, "/operations");
}

describe("operations dashboard", () => {
  beforeEach(() => {
    signInDemo();
  });

  it("renders the summary cards, charts and twelve services", async () => {
    renderOperations();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    for (const label of SUMMARY) {
      expect(screen.getAllByRole("heading", { name: label }).length).toBeGreaterThan(0);
    }
    for (const name of SERVICES) {
      expect(screen.getByRole("region", { name })).toBeInTheDocument();
    }
    expect(screen.getByRole("heading", { name: "Kafka activity" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Current service health" })).toBeInTheDocument();
    expect(screen.getAllByRole("heading", { name: "Recovery duration" }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole("heading", { name: "Messages replayed" }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole("heading", { name: "Session handovers" }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole("heading", { name: "Failed events" }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole("heading", { name: "Active WebSocket connections" }).length).toBeGreaterThan(0);
  });

  it("shows healthy, warning, down and unavailable service states", async () => {
    renderOperations();
    expect(await screen.findByRole("region", { name: "API Gateway" })).toHaveTextContent("Healthy");
    expect(screen.getByRole("region", { name: "Order Service" })).toHaveTextContent("Warning");
    expect(screen.getByRole("region", { name: "Notification Service" })).toHaveTextContent("Down");
    expect(screen.getByRole("region", { name: "Kafka" })).toHaveTextContent("Unavailable");
    expect(screen.getByRole("region", { name: "Notification Service" })).toHaveTextContent("No heartbeat");
  });
});

describe("operations API handling", () => {
  it("shows a loading state while the requests are in flight", () => {
    signIn(ADMIN);
    globalThis.fetch = (() => new Promise(() => undefined)) as typeof fetch;
    renderOperations();
    expect(screen.getByText("Loading operations…")).toBeInTheDocument();
  });

  it("explains an authorization failure and can continue in demo mode", async () => {
    const user = userEvent.setup();
    signIn(ADMIN);
    stubFetch({}, 403);
    renderOperations();
    expect(await screen.findByRole("alert")).toHaveTextContent("cannot read operations data");
    await user.click(screen.getByRole("button", { name: "Continue in demo mode" }));
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Active customers" })).toBeInTheDocument();
  });

  it("falls back to demo mode when the gateway is unreachable", async () => {
    signIn(ADMIN);
    stubFetchOffline();
    renderOperations();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/were not reachable/)).toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Chat Service" })).toBeInTheDocument();
  });

  it("uses live API figures and keeps unexposed metrics marked as sample", async () => {
    signIn(ADMIN);
    stubFetch({
      "customer/customers": [{ id: "c1" }, { id: "c2" }],
      "session/conversations": [{ id: "conv-live-9", tenant_id: "acme", status: "open" }],
      "orchestrator/agents/availability": { product_advisor: { live_workers: 2 }, order_tracking: { live_workers: 3 } },
      "human/queue": { waiting: [{}, {}, {}, {}], offers: [{}] },
      "analytics/analytics/overview": { messages_total: 99, messages_replayed: 7, session_migrations: 2 },
      "product/products": [],
      "order/orders": [],
      "notification/notifications/unread-count": { count: 0 },
      "chat/live/acme/conv-live-9/status": {
        served_by: "chat-service-pod-a",
        redis_available: true,
        owner: { pod: "chat-service-pod-a", seconds_since_owner_heartbeat: 1 },
        handover_history: [{ started_at: "2026-12-06T18:00:00.000Z", completed_at: "2026-12-06T18:00:04.200Z" }],
      },
    });
    renderOperations();
    expect(await screen.findByText("Live reads", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(document.getElementById("metric-active-customers")).toHaveTextContent("2");
    expect(document.getElementById("metric-human-queue")).toHaveTextContent("5");
    expect(document.getElementById("metric-virtual-workers")).toHaveTextContent("5");
    expect(document.getElementById("metric-kafka-messages")).toHaveTextContent("99");
    expect(document.getElementById("metric-messages-replayed")).toHaveTextContent("7");
    expect(document.getElementById("metric-recovery-duration")).toHaveTextContent("4.2 s");
    expect(document.getElementById("metric-websocket-connections")).toHaveTextContent("Sample");
    expect(screen.getByRole("region", { name: "PostgreSQL" })).toHaveTextContent("Healthy");
    expect(screen.getByRole("region", { name: "Redis" })).toHaveTextContent("Healthy");
    expect(screen.getByRole("region", { name: "Kafka" })).toHaveTextContent("Unavailable");
    expect(screen.getByRole("region", { name: "Chat Service" })).toHaveTextContent("chat-service-pod-a");
  });

  it("marks a service down or warning from the probe status", async () => {
    signIn(ADMIN);
    stubFetch({
      "customer/customers": [],
      "session/conversations": [],
      "orchestrator/agents/availability": { product_advisor: { live_workers: 0 } },
      "human/queue": new Response(JSON.stringify({ detail: "forbidden" }), { status: 403 }),
      "analytics/analytics/overview": new Response(JSON.stringify({ detail: "unavailable" }), { status: 503 }),
      "product/products": [],
      "order/orders": [],
      "notification/notifications/unread-count": { count: 1 },
    });
    renderOperations();
    expect(await screen.findByRole("region", { name: "Analytics Service" })).toHaveTextContent("Down");
    expect(screen.getByRole("region", { name: "Human-Agent Service" })).toHaveTextContent("Warning");
    expect(screen.getByRole("region", { name: "Virtual-Agent Service" })).toHaveTextContent("Warning");
    expect(screen.getByRole("region", { name: "Product Service" })).toHaveTextContent("Healthy");
  });
});
