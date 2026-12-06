import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import { FakeLiveServer, flush, serverMessage } from "../../test/fakeLiveServer";
import { CUSTOMER, renderWithProviders, signIn, signInDemo, stubFetch } from "../../test/render";
import { CustomerChatPage } from "./CustomerChatPage";
import { QUICK_PHRASES } from "./QuickPhrases";

const ORDERS = [{ id: "ORD-1002", status: "in_transit", total: 149, estimated_delivery: "2026-12-08", items: [{ name: "Summit Hiking Boots", qty: 1 }] }];

function backend(overrides: Record<string, unknown> = {}) {
  return stubFetch({
    "/api/tenant/tenants": [{ id: "acme", name: "Acme Outdoor", description: "", brand_color: "" }],
    "/api/chat/conversations": { conversation_id: "conv-1", created: true },
    "/api/order/orders": ORDERS,
    "/api/product/products/recommendations": [{ id: "p1", name: "Trail Vest", price: 79 }],
    "/api/chat/live/acme/conv-1/status": { owner: { pod: "chat-pod-1", generation: 1 } },
    "/api/notification/notifications": [],
    ...overrides,
  });
}

/** Render the page against a scripted server and complete the opening handshake. */
async function openChat(server: FakeLiveServer, welcome: Parameters<FakeLiveServer["welcome"]>[1] = {}) {
  renderWithProviders(<CustomerChatPage transport={{ socketFactory: server.factory }} />, "/customer-chat");
  await waitFor(() => expect(server.sockets).toHaveLength(1));
  await act(flush);
  act(() => server.welcome(server.last, { pod: "chat-pod-1", head: 1, replay: [serverMessage(1, "Hi! How can we help?", { sender_type: "system", sender_name: "EngageHub", sender_id: "engagehub" })], ...welcome }));
}

function messageWithSequence(sequence: number): HTMLElement {
  return document.querySelector<HTMLElement>(`[data-sequence="${sequence}"]`)!;
}

describe("customer chat (real backend protocol)", () => {
  let server: FakeLiveServer;
  beforeEach(() => {
    server = new FakeLiveServer();
    signIn(CUSTOMER);
    backend();
  });

  it("shows who, where and what: customer, tenant, conversation, agent, status and connection", async () => {
    await openChat(server);
    const header = screen.getByRole("group", { name: "Conversation actions" }).closest("header")!;
    expect(within(header).getByText("Dana Whitfield")).toBeInTheDocument();
    expect(within(header).getByText("conv-1")).toBeInTheDocument();
    expect(await within(header).findByText("Acme Outdoor")).toBeInTheDocument();
    expect(within(header).getByText("Virtual assistant")).toBeInTheDocument();
    expect(within(header).getByText("With the virtual assistant")).toBeInTheDocument();
    expect(within(header).getByText("Connected")).toBeInTheDocument();
    expect(within(header).getByText(/chat-pod-1/)).toBeInTheDocument();
    expect(server.last.url).toMatch(/\/ws\/customer\/acme\/conv-1$/);
    for (const phrase of QUICK_PHRASES) expect(screen.getByRole("button", { name: phrase })).toBeInTheDocument();
    expect(await screen.findByText("ORD-1002")).toBeInTheDocument();
    expect(screen.queryByText("Simulated")).not.toBeInTheDocument();
  });

  it("displays each message's sequence number and timestamp", async () => {
    await openChat(server);
    const greeting = messageWithSequence(1);
    expect(within(greeting).getByText("#1")).toBeInTheDocument();
    expect(within(greeting).getByText("Hi! How can we help?")).toBeInTheDocument();
    expect(greeting.querySelector("time")).toHaveAttribute("datetime", "2026-12-06T12:00:00Z");
    expect(within(greeting).getByText("Replayed")).toBeInTheDocument();
  });

  it("sends a message and shows it sent, then delivered with its sequence number, then acknowledged", async () => {
    const user = userEvent.setup();
    await openChat(server);
    await user.type(screen.getByLabelText("Message"), "Where is my order?");
    await user.click(screen.getByRole("button", { name: "Send" }));

    const sent = server.last.framesOf("message")[0];
    expect(sent).toMatchObject({ type: "message", tenant_id: "acme", conversation_id: "conv-1", text: "Where is my order?" });
    const log = screen.getByRole("log", { name: "Conversation messages" });
    expect(within(log).getByText("Where is my order?")).toBeInTheDocument();
    expect(within(log).getByText("Sent")).toBeInTheDocument();
    expect(within(log).getByText("#—")).toBeInTheDocument();

    act(() => server.last.push({ type: "delivered", client_message_id: sent.client_message_id, message_id: "msg-2", sequence_number: 2, duplicate: false }));
    expect(within(messageWithSequence(2)).getByText("#2")).toBeInTheDocument();
    expect(within(messageWithSequence(2)).getByText("Delivered")).toBeInTheDocument();

    act(() => server.last.push({ type: "acknowledged", status: "recorded", sequence_number: 2 }));
    expect(within(messageWithSequence(2)).getByText("Acknowledged")).toBeInTheDocument();
    expect(screen.getByLabelText("Message")).toHaveValue("");
  });

  it("sends quick phrases and the escalation request as messages", async () => {
    const user = userEvent.setup();
    await openChat(server);
    await user.click(screen.getByRole("button", { name: "Why was I charged twice?" }));
    await user.click(screen.getByRole("button", { name: "Escalate to a human" }));
    expect(server.last.framesOf("message").map((frame) => frame.text)).toEqual(["Why was I charged twice?", "I want to speak to a human."]);
  });

  it("shows a typing indicator from the agent side", async () => {
    await openChat(server);
    act(() => server.last.push({ type: "typing", sender_id: "va-1", sender_type: "virtual_agent", sender_name: "Assistant", is_typing: true }));
    expect(screen.getByText("Assistant is typing…")).toBeInTheDocument();
  });

  it("reconnects on request, replays what was missed and reports the recovery", async () => {
    const user = userEvent.setup();
    await openChat(server);
    await user.click(screen.getByRole("button", { name: "Reconnect" }));
    await waitFor(() => expect(server.sockets).toHaveLength(2));
    await act(flush);
    expect(server.last.sent[0]).toMatchObject({ type: "reconnect", last_seen_sequence: 1 });
    expect(screen.getByText("Recovering session", { selector: ".eh-alert__title" })).toBeInTheDocument();

    act(() =>
      server.welcome(server.last, {
        lifecycle: "reconnect",
        pod: "chat-pod-2",
        resume: 1,
        ack: 1,
        head: 3,
        replay: [serverMessage(2, "While you were away"), serverMessage(3, "Anything else?")],
      }),
    );
    expect(screen.getByText("Session recovered", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/Resumed on chat-pod-2 \(was chat-pod-1\)\. 2 messages replayed · 0 duplicates prevented/)).toBeInTheDocument();
    expect(within(messageWithSequence(3)).getByText("Replayed")).toBeInTheDocument();
    const panel = screen.getByRole("region", { name: "Session state" });
    expect(within(panel).getByText("chat-pod-2")).toBeInTheDocument();
    expect(within(panel).getByText("chat-pod-1")).toBeInTheDocument();
    expect(within(panel).getByText("2 last time · 3 total")).toBeInTheDocument();
    expect(await screen.findByText("Session moved to another pod")).toBeInTheDocument();
  });

  it("shows each recovery state while the connection is lost and restored", async () => {
    await openChat(server);
    act(() => server.last.drop());
    expect(screen.getByText("Connection lost: reconnecting", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getAllByText("Reconnecting").length).toBeGreaterThan(0);
    await waitFor(() => expect(server.sockets).toHaveLength(2), { timeout: 3000 });
    await act(flush);
    act(() => server.last.push({ type: "reconnect", status: "accepted", pod: "chat-pod-1", resume_after_sequence: 1, head_sequence: 2 }));
    expect(screen.getByText("Replay in progress", { selector: ".eh-alert__title" })).toBeInTheDocument();
    act(() => server.last.push(serverMessage(2, "Missed", { replayed: true })));
    act(() => server.last.push({ type: "reconnect", status: "synchronized", replayed_count: 1, through_sequence: 2 }));
    expect(screen.getByText("Session recovered", { selector: ".eh-alert__title" })).toBeInTheDocument();
  });

  it("tells the user when a duplicate message was prevented", async () => {
    await openChat(server);
    act(() => server.last.push(serverMessage(1, "Hi! How can we help?", { sender_type: "system", sender_name: "EngageHub", sender_id: "engagehub" })));
    expect(document.querySelectorAll('[data-sequence="1"]')).toHaveLength(1);
    expect(await screen.findByText("Duplicate prevented")).toBeInTheDocument();
    expect(screen.getByText("Message #1 arrived again and was shown once.", { selector: ".eh-toast *" })).toBeInTheDocument();
    const panel = screen.getByRole("region", { name: "Session state" });
    expect(within(panel).getByText("Duplicates prevented").nextElementSibling).toHaveTextContent("1");
  });

  it("reports the server recognising a resend as a duplicate", async () => {
    const user = userEvent.setup();
    await openChat(server);
    await user.click(screen.getByRole("button", { name: "Where is my order?" }));
    const sent = server.last.framesOf("message")[0];
    act(() => server.last.push({ type: "delivered", client_message_id: sent.client_message_id, message_id: "msg-2", sequence_number: 2, duplicate: true }));
    const panel = screen.getByRole("region", { name: "Session state" });
    expect(within(panel).getByText("(1 by the server)")).toBeInTheDocument();
  });

  it("shows an error the user can act on when the conversation is gone", async () => {
    await openChat(server);
    act(() => server.last.drop(4404));
    expect(screen.getByText("Recovery failed", { selector: ".eh-alert__title" })).toBeInTheDocument();
    expect(screen.getByText(/This conversation could not be found\./)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
  });

  it("explains a refused message next to it", async () => {
    const user = userEvent.setup();
    await openChat(server);
    await user.click(screen.getByRole("button", { name: "I want to file a complaint." }));
    const sent = server.last.framesOf("message")[0];
    act(() => server.last.push({ type: "error", code: "conversation_resolved", message: "This conversation is resolved; the message was not sent.", retryable: false, client_message_id: sent.client_message_id }));
    expect(screen.getByText("Not sent: This conversation is resolved; the message was not sent.")).toBeInTheDocument();
  });

  it("disconnects and connects again on request", async () => {
    const user = userEvent.setup();
    await openChat(server);
    await user.click(screen.getByRole("button", { name: "Disconnect" }));
    expect(screen.getByText("You are disconnected")).toBeInTheDocument();
    await user.click(screen.getAllByRole("button", { name: "Connect" })[0]);
    await waitFor(() => expect(server.sockets).toHaveLength(2));
  });
});

describe("customer chat errors and demo mode", () => {
  it("shows an error state and offers demo mode when a conversation cannot be created", async () => {
    signIn(CUSTOMER);
    backend({ "/api/chat/conversations": new Response(JSON.stringify({ detail: "Service unavailable" }), { status: 503 }) });
    renderWithProviders(<CustomerChatPage />, "/customer-chat");
    expect(await screen.findByText("Could not start a conversation")).toBeInTheDocument();
    expect(screen.getByText(/Service unavailable/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
    await userEvent.setup().click(screen.getByRole("button", { name: "Use demo mode instead" }));
    expect(await screen.findByText("Demo mode: simulated conversation")).toBeInTheDocument();
  });

  it("labels every message as simulated in demo mode and offers failure controls", async () => {
    signInDemo();
    stubFetch({});
    renderWithProviders(<CustomerChatPage />, "/customer-chat");
    expect(await screen.findByText("Demo mode: simulated conversation")).toBeInTheDocument();
    await waitFor(() => expect(screen.getAllByText("Simulated").length).toBeGreaterThan(0), { timeout: 3000 });
    const panel = screen.getByRole("region", { name: "Session state" });
    expect(within(panel).getByText("demo-chat-pod-a")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Simulate a Chat Service pod failure" })).toBeInTheDocument();
    expect(screen.getByText("Sample data")).toBeInTheDocument();
  });

  it("does not create conversations for agent accounts", async () => {
    signIn({ ...CUSTOMER, user: { ...CUSTOMER.user, id: "agent-acme-alice", role: "agent", name: "Alice Morgan" } });
    const calls = backend();
    renderWithProviders(<CustomerChatPage />, "/customer-chat");
    expect(screen.getByText("Customer chat is for customer accounts")).toBeInTheDocument();
    await flush();
    expect(calls.some((call) => call.url.includes("/api/chat/conversations"))).toBe(false);
  });
});
