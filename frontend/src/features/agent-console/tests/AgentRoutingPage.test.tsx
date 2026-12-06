import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import type { Session } from "../../../api";
import { renderWithProviders, signIn, signInDemo, stubFetch, stubFetchOffline } from "../../../test/render";
import { AgentRoutingPage } from "../pages/AgentRouting";

const AGENT_NAMES = [
  "Product Advisor",
  "Order Tracking",
  "Returns and Refunds",
  "Billing",
  "Technical Support",
  "FAQ",
  "Complaint Management",
  "Supervisor",
];

const AGENT: Session = {
  token: "jwt-agent",
  user: { id: "agent-acme-alice", tenant_id: "acme", email: "alice@acme.example", name: "Alice Morgan", role: "agent" },
};

function renderRouting(stepMs = 0) {
  return renderWithProviders(<AgentRoutingPage stepMs={stepMs} />, "/agent-routing");
}

describe("virtual-agent routing", () => {
  beforeEach(() => {
    signInDemo();
  });

  it("renders all eight virtual agents", async () => {
    renderRouting();
    for (const name of AGENT_NAMES) {
      expect(await screen.findByRole("heading", { name })).toBeInTheDocument();
    }
    expect(screen.getByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
  });

  it("filters agents by availability, health and workload", async () => {
    const user = userEvent.setup();
    renderRouting();
    await screen.findByRole("heading", { name: "Product Advisor" });

    await user.click(screen.getByRole("button", { name: /Busy agents/ }));
    expect(screen.getByRole("heading", { name: "Order Tracking" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Complaint Management" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Product Advisor" })).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Available agents/ }));
    expect(screen.getByRole("heading", { name: "Product Advisor" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Order Tracking" })).not.toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Billing" })).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Unhealthy agents/ }));
    expect(screen.getByRole("heading", { name: "Billing" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Product Advisor" })).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Highest workload/ }));
    expect(screen.getByRole("heading", { name: "Order Tracking" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Complaint Management" })).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /All agents/ }));
    expect(screen.getAllByRole("article")).toHaveLength(8);
  });

  it("selects a virtual agent", async () => {
    const user = userEvent.setup();
    renderRouting();
    await screen.findByRole("heading", { name: "Product Advisor" });
    await user.click(screen.getByRole("button", { name: "Select Product Advisor" }));
    const card = screen.getByRole("article", { name: "Product Advisor" });
    expect(card).toHaveAttribute("data-selected", "true");
    expect(within(card).getByText("Selected")).toBeInTheDocument();
    expect(screen.getByRole("article", { name: "Order Tracking" })).toHaveAttribute("data-selected", "false");
  });

  it("displays each agent's Kafka topic", async () => {
    renderRouting();
    await screen.findByRole("heading", { name: "Order Tracking" });
    expect(screen.getByText("chat.agent-tasks.product_advisor")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.order_tracking")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.returns_refunds")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.billing")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.technical_support")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.faq")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.complaint_management")).toBeInTheDocument();
    expect(screen.getByText("chat.agent-tasks.supervisor")).toBeInTheDocument();
  });

  it("highlights the agent chosen by the routing walkthrough", async () => {
    const user = userEvent.setup();
    renderRouting();
    await screen.findByRole("heading", { name: "Order Tracking" });
    await user.click(screen.getByRole("button", { name: "Where is my order ORD-1042?" }));
    await waitFor(() => expect(screen.getByRole("listitem", { current: "step" })).toHaveTextContent("Responded"));
    expect(screen.getByRole("article", { name: "Order Tracking" })).toHaveAttribute("data-selected", "true");
    expect(screen.getByText(/Order ORD-1042 is in transit/)).toBeInTheDocument();
    expect(screen.getByText(/No request was sent to the agent orchestrator/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "I want to speak to a human" }));
    await waitFor(() => expect(screen.getByRole("listitem", { current: "step" })).toHaveTextContent("Escalated"));
    expect(screen.getByRole("article", { name: "Supervisor" })).toHaveAttribute("data-selected", "true");

    await user.click(screen.getByRole("button", { name: "poison message" }));
    await waitFor(() => expect(screen.getByRole("listitem", { current: "step" })).toHaveTextContent("Failed"));
  });
});

describe("virtual-agent routing data states", () => {
  it("shows live worker counts from the orchestrator and keeps activity marked as sample", async () => {
    signIn(AGENT);
    const workers = Object.fromEntries([
      "product_advisor", "order_tracking", "returns_refunds", "billing", "technical_support", "faq", "complaint_management", "supervisor",
    ].map((id) => [id, { live_workers: id === "product_advisor" ? 4 : id === "billing" ? 0 : 2 }]));
    stubFetch({ "/api/orchestrator/agents/availability": workers, "/api/tenant/tenants": [] });
    renderRouting();
    const product = await screen.findByRole("article", { name: "Product Advisor" });
    expect(within(product).getByText("4 live")).toBeInTheDocument();
    expect(within(product).getAllByText(/\(sample\)/).length).toBeGreaterThan(0);
    expect(screen.getByText("Orchestrator connected")).toBeInTheDocument();
    expect(screen.queryByText("Demo Mode", { selector: ".eh-alert__title" })).not.toBeInTheDocument();
  });

  it("shows a loading state while the orchestrator is still responding", () => {
    signIn(AGENT);
    globalThis.fetch = (() => new Promise(() => undefined)) as typeof fetch;
    renderRouting();
    expect(screen.getByText("Loading virtual agents")).toBeInTheDocument();
  });

  it("shows an error when the signed-in account cannot read availability", async () => {
    signIn(AGENT);
    stubFetch({
      "/api/orchestrator/agents/availability": new Response(JSON.stringify({ detail: "forbidden" }), { status: 403 }),
      "/api/tenant/tenants": [],
    });
    renderRouting();
    expect(await screen.findByRole("alert")).toHaveTextContent("This account cannot open agent routing");
    expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
  });

  it("falls back to demo mode when the orchestrator cannot be reached", async () => {
    signIn(AGENT);
    stubFetchOffline();
    renderRouting();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/not reachable/)).toBeInTheDocument();
    expect(await screen.findByRole("heading", { name: "Supervisor" })).toBeInTheDocument();
  });
});
