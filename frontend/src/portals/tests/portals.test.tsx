import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { Session } from "../../api";
import { renderApp, stubFetch } from "../../test/render";
import { PORTALS, type PortalId } from "../portals";
import type { Conversation, HumanAgent, QueueEntry, VirtualAgentStatus } from "../shared/staffApi";
import { deriveStatus } from "../supervisor/ConversationsTab";

const TENANTS = [{ id: "acme", name: "Acme Outdoors", description: "", brand_color: "" }];

function session(id: string, role: Session["user"]["role"], name: string): Session {
  return { token: `jwt-${id}`, user: { id, tenant_id: "acme", email: `${id}@acme.example`, name, role } };
}

const ALICE = session("agent-acme-alice", "agent", "Alice Morgan");
const SUPERVISOR = session("admin-acme-supervisor", "admin", "Support Supervisor");

function signInTo(portal: PortalId, value: Session) {
  sessionStorage.setItem(PORTALS[portal].storageKey, JSON.stringify({ session: value, demo: false }));
}

/** The live chat is covered by its own tests; here sockets simply never open. */
class SilentSocket {
  onopen = null;
  onmessage = null;
  onclose = null;
  onerror = null;
  send() {}
  close() {}
}

function agent(overrides: Partial<HumanAgent> = {}): HumanAgent {
  return {
    id: "agent-acme-alice", name: "Alice Morgan", status: "available", enabled: true, online: true, skills: ["orders"],
    current_conversation: null, pending_offer: null, handled_count: 0, accepted_count: 0, rejected_count: 0,
    last_active_at: new Date().toISOString(), ...overrides,
  };
}

function entry(overrides: Partial<QueueEntry> = {}): QueueEntry {
  return {
    conversation_id: "conv-1", customer_id: "cust-acme-customer1", status: "offered", priority: 1,
    reason: "unsupported_request", intent: "unknown", sentiment: 0, tier: "standard",
    summary: 'Customer opened with: "What is the weather today?".', handler: "supervisor", frustrated: false,
    offered_to: "agent-acme-alice", assigned_to: null, enqueued_at: new Date(Date.now() - 30_000).toISOString(), assigned_at: null,
    ...overrides,
  };
}

function conversation(overrides: Partial<Conversation> = {}): Conversation {
  return {
    id: "conv-1", customer_id: "cust-acme-customer1", status: "open", workflow_state: "virtual", assigned_agent_type: "virtual",
    assigned_agent_id: "", assigned_agent_name: "", summary: "", message_count: 3,
    started_at: new Date().toISOString(), updated_at: new Date().toISOString(),
    last_message: { text: "Your order is in transit.", sender_type: "virtual_agent", sender_name: "Order Tracking", sequence_number: 3, timestamp: null },
    ...overrides,
  };
}

const CUSTOMERS = [
  { id: "cust-acme-customer1", name: "Customer One", tier: "standard" },
  { id: "cust-acme-customer2", name: "Customer Two", tier: "vip" },
];

describe("site chooser", () => {
  it("links to the three separate sites", () => {
    stubFetch({ "tenant/tenants": TENANTS });
    renderApp("/");
    expect(screen.getByRole("heading", { level: 1, name: "Support that stays up for every business you run." })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "What the desk guarantees" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: /Customer Support/ })).toHaveAttribute("href", "/customer");
    expect(screen.getByRole("link", { name: /Human Agent Workspace/ })).toHaveAttribute("href", "/human-agent/dashboard");
    expect(screen.getByRole("link", { name: /Supervisor Console/ })).toHaveAttribute("href", "/supervisor");
  });
});

describe("separate sign-in per site", () => {
  it("sends a signed-out visitor of the agent dashboard to the agent sign-in, which offers Alice and Bob", async () => {
    stubFetch({ "tenant/tenants": TENANTS });
    renderApp("/human-agent/dashboard");
    expect(await screen.findByRole("heading", { name: "Human Agent Workspace" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "alice@acme.example" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "bob@acme.example" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /customer1/ })).not.toBeInTheDocument();
  });

  it("refuses an account of another kind and points to its own site", async () => {
    const user = userEvent.setup();
    stubFetch({
      "tenant/tenants": TENANTS,
      "auth/login": { access_token: "jwt", user: { id: "cust-acme-customer1", tenant_id: "acme", email: "customer1@acme.example", name: "Customer One", role: "customer" } },
    });
    renderApp("/human-agent/login");
    await waitFor(() => expect(screen.getByRole("combobox", { name: "Business" })).toHaveValue("acme"));
    await user.type(screen.getByLabelText("Email"), "customer1@acme.example");
    await user.type(screen.getByLabelText("Password"), "engagehub-demo");
    await user.click(screen.getByRole("button", { name: "Sign in" }));
    expect(await screen.findByText(/is a customer account and cannot use the Human Agent Workspace/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Customer Support" })).toHaveAttribute("href", "/customer");
    expect(sessionStorage.getItem(PORTALS.agent.storageKey)).toBeNull();
  });

  it("keeps each site's session separate", () => {
    stubFetch({ "tenant/tenants": TENANTS, "orchestrator/agents/status": { agents: [] } });
    signInTo("supervisor", SUPERVISOR);
    renderApp("/human-agent/dashboard");
    expect(screen.getByRole("heading", { name: "Human Agent Workspace" })).toBeInTheDocument(); // the sign-in page
  });
});

describe("human-agent dashboard", () => {
  beforeEach(() => {
    vi.stubGlobal("WebSocket", SilentSocket);
    signInTo("agent", ALICE);
  });

  it("shows the agent, the offer with its reason and summary, and the waiting queue; Accept calls the service", async () => {
    const user = userEvent.setup();
    const calls = stubFetch({
      "human/agents/me": { id: ALICE.user.id, name: "Alice Morgan", status: "available", enabled: true, skills: [] },
      "human/queue": { offers: [entry()], waiting: [entry({ conversation_id: "conv-2", customer_id: "cust-acme-customer2", status: "waiting", position: 1 })], assigned: [] },
      "customer/customers": CUSTOMERS,
      "human/agents": [agent(), agent({ id: "agent-acme-bob", name: "Bob Reyes" })],
      "human/queue/conv-1/accept": { ...entry(), status: "assigned" },
    });
    renderApp("/human-agent/dashboard");
    expect(await screen.findByText("Customer One")).toBeInTheDocument();
    expect(screen.getByText("Reason: Unsupported request")).toBeInTheDocument();
    expect(screen.getByText(/What is the weather today/)).toBeInTheDocument();
    expect(screen.getByLabelText("Position 1")).toBeInTheDocument();
    expect(screen.getByText("Customer Two")).toBeInTheDocument();
    expect(screen.getByText("Available")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Accept" }));
    await waitFor(() => expect(calls.some((c) => c.url.endsWith("human/queue/conv-1/accept") && c.init?.method === "POST")).toBe(true));
  });

  it("does not let a busy agent set themselves Available while chatting", async () => {
    stubFetch({
      "human/agents/me": { id: ALICE.user.id, name: "Alice Morgan", status: "busy", enabled: true, skills: [] },
      "human/queue": { offers: [], waiting: [], assigned: [entry({ status: "assigned", assigned_to: ALICE.user.id, assigned_at: new Date().toISOString() })] },
      "customer/customers": CUSTOMERS,
      "human/agents": [agent({ status: "busy" })],
      "conversations/conv-1/context": { customer: { id: "cust-acme-customer1", name: "Customer One", tier: "standard" }, orders: [] },
      "conversations/conv-1/notes": [{ author: "Alice Morgan", text: "Asked about the weather.", created_at: new Date().toISOString() }],
    });
    renderApp("/human-agent/dashboard");
    expect(await screen.findByRole("button", { name: "Set Available" })).toBeDisabled();
    expect(screen.getByText(/You are Busy while you have a conversation/)).toBeInTheDocument();
    expect(await screen.findByText("Asked about the weather.")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Resolve" })).toBeEnabled();
    expect(screen.getByRole("region", { name: "Live chat with Customer One" })).toBeInTheDocument();
    expect(screen.getByText("Handoff summary")).toBeInTheDocument();
  });

  it("lets an agent under capacity stay Available and take another conversation", async () => {
    stubFetch({
      "human/agents/me": { id: ALICE.user.id, name: "Alice Morgan", status: "available", enabled: true, skills: [] },
      "human/queue": { offers: [], waiting: [], assigned: [entry({ status: "assigned", assigned_to: ALICE.user.id, assigned_at: new Date().toISOString() })] },
      "customer/customers": CUSTOMERS,
      "human/agents": [agent({ status: "available", max_concurrent: 3, active_conversations: 1 })],
      "conversations/conv-1/context": { customer: { id: "cust-acme-customer1", name: "Customer One", tier: "standard" }, orders: [] },
      "conversations/conv-1/notes": [],
    });
    renderApp("/human-agent/dashboard");
    expect(await screen.findByRole("button", { name: "Set Available" })).toBeEnabled();
    expect(screen.getByText(/1 of 3 conversations/)).toBeInTheDocument();
  });
});

const VA: VirtualAgentStatus[] = [
  "product_advisor", "order_tracking", "returns_refunds", "billing", "technical_support", "faq", "complaint_management", "supervisor",
].map((type, index) => ({
  agent_type: type,
  name: ["Product Advisor", "Order Tracking", "Returns and Refunds", "Billing", "Technical Support", "FAQ", "Complaint Management", "Supervisor"][index],
  kafka_topic: `chat.agent-tasks.${type}`, consumer_group: `va-${type}`, live_workers: type === "billing" ? 0 : 1,
  last_heartbeat: Date.now() / 1000 - 3, online: type !== "billing", busy: false,
  health: type === "billing" ? "offline" : "healthy", failure_rate: 0,
  completed: type === "order_tracking" ? 4 : 0, failed: 0, escalations: type === "supervisor" ? 2 : 0,
  active_conversations: type === "order_tracking" ? 1 : 0, in_flight: 0, average_response_ms: type === "order_tracking" ? 85 : null, last_activity: null,
}));

describe("supervisor console", () => {
  beforeEach(() => signInTo("supervisor", SUPERVISOR));

  it("has exactly the three tabs and shows all eight virtual agents with live data", async () => {
    stubFetch({ "orchestrator/agents/status": { agents: VA, generated_at: Date.now() / 1000 } });
    renderApp("/supervisor");
    const nav = screen.getByRole("navigation", { name: "Supervisor Console navigation" });
    expect(within(nav).getAllByRole("link").map((l) => l.textContent)).toEqual(["Virtual Agents", "Human Agents", "Customer Queue / Conversations"]);
    const list = await screen.findByRole("list", { name: "Virtual agents" });
    expect(within(list).getAllByRole("listitem")).toHaveLength(8);
    const tracking = screen.getByRole("listitem", { name: "Order Tracking virtual agent" });
    expect(within(tracking).getByText("chat.agent-tasks.order_tracking")).toBeInTheDocument();
    expect(within(tracking).getByText("85 ms")).toBeInTheDocument();
    const billing = screen.getByRole("listitem", { name: "Billing virtual agent" });
    expect(within(billing).getAllByText("Offline").length).toBeGreaterThan(0);
    expect(screen.getByText("7 of 8")).toBeInTheDocument();
    expect(screen.queryByText(/Demo Data/)).not.toBeInTheDocument();
  });

  it("shows Alice and Bob, cannot change their status, and adds an agent through auth and the agent service", async () => {
    const user = userEvent.setup();
    const calls = stubFetch({
      "human/agents": (init?: RequestInit) =>
        init?.method === "POST" ? agent({ id: "agent-acme-casey", name: "Casey" }) : [
          agent({ status: "busy", current_conversation: { conversation_id: "conv-1", customer_id: "cust-acme-customer1", status: "assigned", reason: "unsupported_request" } }),
          agent({ id: "agent-acme-bob", name: "Bob Reyes", pending_offer: { conversation_id: "conv-2", customer_id: "cust-acme-customer2", status: "offered", reason: "customer_request" } }),
        ],
      "customer/customers": CUSTOMERS,
      "auth/agents": { id: "agent-acme-casey" },
    });
    renderApp("/supervisor/human-agents");
    const alice = await screen.findByRole("listitem", { name: "Alice Morgan human agent" });
    expect(within(alice).getByText("Busy")).toBeInTheDocument();
    expect(within(alice).getByText(/Customer One/)).toBeInTheDocument();
    expect(within(alice).getByRole("button", { name: "Disable" })).toBeDisabled();
    const bob = screen.getByRole("listitem", { name: "Bob Reyes human agent" });
    expect(within(bob).getByText("awaiting acceptance")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Set Available/ })).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Add human agent" }));
    const dialog = screen.getByRole("dialog");
    await user.type(within(dialog).getByLabelText("Name"), "Casey");
    await user.type(within(dialog).getByLabelText(/Email/), "casey@acme.example");
    await user.type(within(dialog).getByLabelText(/Initial password/), "casey-password");
    await user.click(within(dialog).getByRole("button", { name: "Add agent" }));
    await waitFor(() => expect(calls.some((c) => c.url.endsWith("human/agents") && c.init?.method === "POST")).toBe(true));
    const created = calls.find((c) => c.url.endsWith("human/agents") && c.init?.method === "POST");
    expect(JSON.parse(String(created?.init?.body))).toMatchObject({ max_concurrent: 3, name: "Casey" });
    const order = calls.filter((c) => c.init?.method === "POST").map((c) => c.url.replace(/.*\/api\//, ""));
    expect(order).toEqual(["auth/agents", "human/agents"]);
  });

  it("answers the queue questions at a glance and lists each conversation's state", async () => {
    stubFetch({
      "session/conversations?limit=100": [
        conversation(),
        conversation({ id: "conv-2", customer_id: "cust-acme-customer2", workflow_state: "waiting_human", last_message: { text: "I’m transferring your conversation to a human support agent.", sender_type: "virtual_agent", sender_name: "Supervisor", sequence_number: 4, timestamp: null } }),
      ],
      "human/queue/overview": { entries: [entry({ conversation_id: "conv-2", customer_id: "cust-acme-customer2", status: "waiting", frustrated: true, enqueued_at: new Date(Date.now() - 200_000).toISOString() })] },
      "human/agents": [agent({ status: "busy" }), agent({ id: "agent-acme-bob", name: "Bob Reyes", status: "busy" })],
      "orchestrator/agents/status": { agents: VA },
      "customer/customers": CUSTOMERS,
      "/status": { state: "active" },
    });
    renderApp("/supervisor/conversations");
    expect(await screen.findByText("Waiting for human agent")).toBeInTheDocument();
    const kpis = screen.getByRole("list", { name: "Queue summary" });
    expect(within(kpis).getByText("Not empty")).toBeInTheDocument();
    expect(within(kpis).getAllByText("Busy")).toHaveLength(2);
    expect(within(kpis).getByText("Alice is")).toBeInTheDocument();
    expect(screen.getByText("Customers are waiting too long")).toBeInTheDocument();
    expect(screen.getByText("Being handled by virtual agent")).toBeInTheDocument();
    expect(screen.getByText("Frustrated")).toBeInTheDocument();
    expect(screen.getByText("Unsupported request")).toBeInTheDocument();
  });

  it("transfers a conversation from a virtual agent to the human queue", async () => {
    const user = userEvent.setup();
    const calls = stubFetch({
      "session/conversations?limit=100": [conversation()],
      "human/queue/overview": { entries: [] },
      "human/agents": [agent()],
      "orchestrator/agents/status": { agents: VA },
      "customer/customers": CUSTOMERS,
      "/status": { state: "active" },
      "conversations/conv-1/messages": [],
      "human/conversations/conv-1/takeover": { status: "transfer_requested" },
    });
    renderApp("/supervisor/conversations");
    await user.click(await screen.findByRole("button", { name: "View conversation with Customer One" }));
    await user.click(screen.getByRole("button", { name: "Transfer to a human agent" }));
    await waitFor(() => expect(calls.some((c) => c.url.endsWith("human/conversations/conv-1/takeover"))).toBe(true));
  });

  it("reassigns only to an agent who still has capacity", async () => {
    const user = userEvent.setup();
    const owned = { conversation_id: "conv-1", customer_id: "cust-acme-customer1", status: "assigned", reason: "unsupported_request" };
    stubFetch({
      "session/conversations?limit=100": [conversation({
        workflow_state: "human_active", assigned_agent_type: "human",
        assigned_agent_id: "agent-acme-bob", assigned_agent_name: "Bob Reyes",
      })],
      "human/queue/overview": { entries: [entry({ status: "assigned", assigned_to: "agent-acme-bob", assigned_to_name: "Bob Reyes", offered_to: null })] },
      "human/agents": [
        agent({ status: "available", online: true, tenant_id: "acme", max_concurrent: 3, active_conversations: 1, current_conversation: { ...owned, conversation_id: "conv-9" } }),
        agent({ id: "agent-acme-full", name: "Full Agent", status: "available", online: true, tenant_id: "acme", max_concurrent: 3, active_conversations: 3 }),
        agent({ id: "agent-acme-busy", name: "Busy Agent", status: "busy", online: true, tenant_id: "acme", max_concurrent: 3, active_conversations: 1 }),
        agent({ id: "agent-acme-away", name: "Away Agent", status: "unavailable", online: true, tenant_id: "acme", max_concurrent: 3, active_conversations: 0 }),
        agent({ id: "agent-acme-off", name: "Disabled Agent", status: "available", online: true, enabled: false, tenant_id: "acme", max_concurrent: 3, active_conversations: 0 }),
        agent({ id: "agent-globex-carol", name: "Carol Chen", status: "available", online: true, tenant_id: "globex", max_concurrent: 3, active_conversations: 0 }),
        agent({ id: "agent-acme-bob", name: "Bob Reyes", status: "available", online: true, tenant_id: "acme", max_concurrent: 3, active_conversations: 1, current_conversation: owned }),
        agent({ id: "agent-acme-offered", name: "Offered Agent", status: "available", online: true, tenant_id: "acme", max_concurrent: 3, active_conversations: 0, pending_offer: { conversation_id: "conv-1", customer_id: "cust-acme-customer1", status: "offered", reason: "unsupported_request" } }),
      ],
      "orchestrator/agents/status": { agents: VA },
      "customer/customers": CUSTOMERS,
      "/status": { state: "active" },
      "conversations/conv-1/messages": [],
    });
    renderApp("/supervisor/conversations");
    await user.click(await screen.findByRole("button", { name: "View conversation with Customer One" }));
    const options = within(screen.getByLabelText("Reassign to")).getAllByRole("option").map((option) => option.textContent);
    expect(options).toContain("Alice Morgan");
    expect(options).not.toContain("Full Agent");
    expect(options).not.toContain("Busy Agent");
    expect(options).not.toContain("Away Agent");
    expect(options).not.toContain("Disabled Agent");
    expect(options).not.toContain("Carol Chen");
    expect(options).not.toContain("Bob Reyes");
    expect(options).not.toContain("Offered Agent");
    expect(options.filter((name) => name !== "Choose an Available agent…")).toEqual(["Alice Morgan"]);
  });
});

describe("conversation status", () => {
  const offered = entry({ status: "offered", offered_to_name: "Alice Morgan" });
  it.each([
    ["Being handled by virtual agent", conversation(), undefined, undefined],
    ["Waiting for virtual agent", conversation({ last_message: { text: "Hi", sender_type: "customer", sender_name: "C", sequence_number: 2, timestamp: null } }), undefined, undefined],
    ["Waiting for human agent", conversation({ workflow_state: "waiting_human" }), entry({ status: "waiting" }), undefined],
    ["Waiting for Alice to accept", conversation({ workflow_state: "waiting_human" }), offered, undefined],
    ["Assigned to Bob · Active", conversation({ workflow_state: "human_active", assigned_agent_name: "Bob Reyes" }), undefined, undefined],
    ["Resolved", conversation({ workflow_state: "resolved" }), undefined, undefined],
    ["Reconnecting", conversation(), undefined, { state: "reconnecting" }],
    ["Recovering", conversation(), undefined, { state: "handover_started" }],
    ["Failed", conversation(), undefined, { state: "recovery_failed" }],
    ["Failed: not in the human queue", conversation({ workflow_state: "waiting_human", updated_at: new Date(Date.now() - 120_000).toISOString() }), undefined, undefined],
    ["Waiting for human agent", conversation({ workflow_state: "waiting_human" }), undefined, undefined],
  ])("%s", (label, c, e, live) => {
    expect(deriveStatus(c, e, live).label).toBe(label);
  });
});
