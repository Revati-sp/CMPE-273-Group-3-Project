import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import type { Session } from "../../../api";
import { renderWithProviders, signIn, signInDemo, stubFetch, stubFetchOffline } from "../../../test/render";
import { ACME_HANDOFF_SUMMARY } from "../services/demoHuman";
import { HumanAgentPage } from "../pages/HumanAgent";

const AGENT: Session = {
  token: "jwt-agent",
  user: { id: "agent-acme-alice", tenant_id: "acme", email: "alice@acme.example", name: "Alice Morgan", role: "agent" },
};

const HANDOFF = ACME_HANDOFF_SUMMARY;

function renderConsole() {
  return renderWithProviders(<HumanAgentPage />, "/human-agent");
}

describe("human-agent console", () => {
  beforeEach(() => {
    signInDemo();
  });

  it("shows the escalation queue, queue length and handoff summary", async () => {
    renderConsole();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText("Queue length: 3")).toBeInTheDocument();
    const queue = screen.getByRole("region", { name: "Escalation queue" });
    expect(within(queue).getByText("Priya Shah")).toBeInTheDocument();
    expect(within(queue).getByText("Jordan Lee")).toBeInTheDocument();
    expect(within(queue).getByText("Sam Okonkwo")).toBeInTheDocument();
    expect(within(queue).getByText(HANDOFF)).toBeInTheDocument();
    const active = screen.getByRole("region", { name: "Active human conversations" });
    expect(within(active).getByText("Maya Chen")).toBeInTheDocument();
  });

  it("accepts a conversation and moves it into the active list", async () => {
    const user = userEvent.setup();
    renderConsole();
    await screen.findByRole("button", { name: "Accept conversation with Priya Shah" });
    await user.click(screen.getByRole("button", { name: "Accept conversation with Priya Shah" }));

    expect(screen.getByText("Queue length: 2")).toBeInTheDocument();
    const active = screen.getByRole("region", { name: "Active human conversations" });
    expect(within(active).getByText("Priya Shah")).toBeInTheDocument();
    const offered = screen.getByRole("region", { name: "Offered to you" });
    expect(within(offered).queryByText("Priya Shah")).not.toBeInTheDocument();

    const workspace = screen.getByRole("region", { name: "Conversation workspace" });
    expect(workspace).toHaveTextContent(HANDOFF);
    expect(workspace).toHaveTextContent("Priya Shah");
    expect(workspace).toHaveTextContent("Acme Outdoor");
    expect(workspace).toHaveTextContent("conv-1042");
    expect(workspace).toHaveTextContent("Frustrated (-0.62)");
    expect(workspace).toHaveTextContent("Summit Tent");
    expect(workspace).toHaveTextContent("I want to speak to a human");
    expect(screen.getByText("Conversation accepted")).toBeInTheDocument();
    expect(within(workspace).getByText("Accepted")).toBeInTheDocument();
  });

  it("rejects an offer back onto the escalation queue", async () => {
    const user = userEvent.setup();
    renderConsole();
    await screen.findByRole("button", { name: "Reject conversation with Priya Shah" });
    await user.click(screen.getByRole("button", { name: "Reject conversation with Priya Shah" }));
    const offered = screen.getByRole("region", { name: "Offered to you" });
    expect(within(offered).queryByText("Priya Shah")).not.toBeInTheDocument();
    const waiting = screen.getByRole("region", { name: "Waiting for an agent" });
    expect(within(waiting).getByText("Priya Shah")).toBeInTheDocument();
    expect(screen.getByText(/Returned to the escalation queue/)).toBeInTheDocument();
  });

  it("transfers an active conversation to another agent", async () => {
    const user = userEvent.setup();
    renderConsole();
    await user.click(await screen.findByRole("button", { name: "Open conversation with Maya Chen" }));
    await user.click(screen.getByRole("button", { name: "Transfer conversation" }));
    await user.selectOptions(screen.getByLabelText("Transfer to"), "agent-acme-bob");
    await user.click(screen.getByRole("button", { name: "Confirm transfer" }));
    expect(screen.getByText(/Transferred to Bob Reyes/)).toBeInTheDocument();
    const active = screen.getByRole("region", { name: "Active human conversations" });
    expect(within(active).queryByText("Maya Chen")).not.toBeInTheDocument();
  });

  it("resolves an active conversation", async () => {
    const user = userEvent.setup();
    renderConsole();
    await user.click(await screen.findByRole("button", { name: "Open conversation with Maya Chen" }));
    await user.click(screen.getByRole("button", { name: "Resolve conversation" }));
    const resolved = screen.getByRole("region", { name: "Resolved conversations" });
    expect(within(resolved).getByText("Maya Chen")).toBeInTheDocument();
    const active = screen.getByRole("region", { name: "Active human conversations" });
    expect(within(active).queryByText("Maya Chen")).not.toBeInTheDocument();
    expect(screen.getByText("Conversation resolved")).toBeInTheDocument();
  });

  it("adds an internal note", async () => {
    const user = userEvent.setup();
    renderConsole();
    await user.click(await screen.findByRole("button", { name: "Open conversation with Maya Chen" }));
    await user.type(screen.getByLabelText("Internal note"), "Asked the warehouse to confirm the dock scan.");
    await user.click(screen.getByRole("button", { name: "Add internal note" }));
    expect(screen.getByText("Asked the warehouse to confirm the dock scan.")).toBeInTheDocument();
    expect(screen.getByText("Internal note added")).toBeInTheDocument();
    expect(screen.getByText(/stored in this browser only/)).toBeInTheDocument();
  });

  it("updates agent availability", async () => {
    const user = userEvent.setup();
    renderConsole();
    const panel = await screen.findByRole("region", { name: "Your availability" });
    expect(within(panel).getByText("Available")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Mark unavailable" }));
    expect(within(panel).getByText("Unavailable")).toBeInTheDocument();
    expect(screen.getByText(/You are now unavailable/)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Mark available" }));
    expect(within(panel).getByText("Available")).toBeInTheDocument();
  });
});

describe("human-agent console data states", () => {
  it("shows a loading state while the queue is still responding", () => {
    signIn(AGENT);
    globalThis.fetch = (() => new Promise(() => undefined)) as typeof fetch;
    renderConsole();
    expect(screen.getByText("Loading the human-agent queue")).toBeInTheDocument();
  });

  it("shows an error when the signed-in account cannot open the queue", async () => {
    signIn(AGENT);
    const denied = () => new Response(JSON.stringify({ detail: "forbidden" }), { status: 403, headers: { "Content-Type": "application/json" } });
    stubFetch({
      "/api/human/agents/me": denied,
      "/api/human/queue": denied,
      "/api/human/agents": denied,
      "/api/tenant/tenants": [],
    });
    renderConsole();
    expect(await screen.findByRole("alert")).toHaveTextContent("This account cannot open the human-agent console");
    expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
  });

  it("falls back to demo mode when the human-agent service cannot be reached", async () => {
    signIn(AGENT);
    stubFetchOffline();
    renderConsole();
    expect(await screen.findByText("Demo Mode", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/not reachable/)).toBeInTheDocument();
    expect(await screen.findByText("Priya Shah")).toBeInTheDocument();
  });

  it("accepts through the human-agent service when it responds", async () => {
    const user = userEvent.setup();
    signIn(AGENT);
    const me = { id: "agent-acme-alice", name: "Alice Morgan", status: "available", languages: ["en"], skills: ["orders"], active_conversations: 0 };
    const offer = {
      conversation_id: "conv-live-1",
      customer_id: "cust-1",
      status: "offered",
      priority: 2,
      reason: "customer_request",
      intent: "order",
      language: "en",
      sentiment: -0.4,
      tier: "standard",
      summary: "The customer asked for a person after order tracking.",
      handler: "order_tracking",
      frustrated: true,
      enqueued_at: new Date().toISOString(),
    };
    let accepted = false;
    const calls = stubFetch({
      "/api/tenant/tenants": [{ id: "acme", name: "Acme Outdoor", description: "", brand_color: "" }],
      "/api/human/agents/me": me,
      "/api/human/agents": [me, { id: "agent-acme-bob", name: "Bob Reyes", status: "available", languages: ["en"], skills: [] }],
      "/api/human/queue/conv-live-1/accept": () => {
        accepted = true;
        return { ...offer, status: "assigned" };
      },
      "/api/human/queue": () => (accepted
        ? { waiting: [], offers: [], assigned: [{ ...offer, status: "assigned" }] }
        : { waiting: [], offers: [offer], assigned: [] }),
      "/api/human/conversations/conv-live-1/context": {
        summary: offer.summary,
        customer: { name: "Priya Shah", tier: "standard", language: "en" },
        messages: [{ message_id: "m1", payload: { text: "Please help with ORD-9.", sender: { type: "customer", name: "Priya Shah" } } }],
        orders: [{ id: "ORD-9", status: "in_transit", total: 40, payment_status: "paid", items: [{ name: "Trail Mug", qty: 1 }] }],
      },
      "/api/human/conversations/conv-live-1/notes": [],
    });
    renderConsole();
    await user.click(await screen.findByRole("button", { name: "Accept conversation with cust-1" }));
    const active = await screen.findByRole("region", { name: "Active human conversations" });
    expect(within(active).getByText("cust-1")).toBeInTheDocument();
    expect(screen.getByText(/human-agent service assigned/)).toBeInTheDocument();
    expect(calls.some((call) => call.url.endsWith("/api/human/queue/conv-live-1/accept") && call.init?.method === "POST")).toBe(true);
    expect(await screen.findByText("Trail Mug")).toBeInTheDocument();
  });
});
