import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { QUICK_PHRASES } from "../../features/customer-chat/QuickPhrases";
import { FakeLiveServer, flush, serverMessage } from "../../test/fakeLiveServer";
import { DEMO_TRANSFER, demoReply } from "./DemoChatServer";
import { LiveChatClient } from "./LiveChatClient";

const TRANSFER = "That’s outside what our virtual assistants can help with. I’m transferring your conversation to a human support agent.";

function makeClient(server: FakeLiveServer) {
  return new LiveChatClient({
    baseUrl: "ws://test", tenantId: "acme", conversationId: "conv-1", token: "jwt", senderId: "cust-1",
    socketFactory: server.factory, random: () => 0, recoveredHoldMs: 50,
  });
}

describe("transfer to a human agent, as the customer sees it", () => {
  let server: FakeLiveServer;
  beforeEach(() => {
    vi.useFakeTimers();
    server = new FakeLiveServer();
  });
  afterEach(() => vi.useRealTimers());

  it("marks the conversation as waiting for a human and says so once", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 1, replay: [serverMessage(1, "Hi!")] });
    server.last.push(serverMessage(2, "What is the weather today?", { sender_id: "cust-1", sender_type: "customer", sender_name: "Customer One" }));
    server.last.push(serverMessage(3, TRANSFER, { sender_id: "supervisor", sender_name: "Supervisor" }));
    let snapshot = client.getSnapshot();
    expect(snapshot.workflowState).toBe("waiting_human");
    expect(snapshot.notices.filter((n) => n.kind === "transfer")).toHaveLength(1);
    expect(snapshot.messages.at(-1)?.text).toContain("I’m transferring your conversation to a human support agent.");

    server.last.push(serverMessage(4, "You're number 1 in line. Estimated wait: about 1 minute(s).", { sender_type: "system", sender_name: "Support Queue" }));
    server.last.push(serverMessage(5, "Alice Morgan has joined the conversation.", { sender_type: "system", sender_name: "Support Queue" }));
    snapshot = client.getSnapshot();
    expect(snapshot.workflowState).toBe("human_active");
    expect(snapshot.agentName).toBe("Alice Morgan");
    expect(snapshot.notices.filter((n) => n.kind === "transfer")).toHaveLength(1);
    expect(snapshot.notices.filter((n) => n.kind === "agent")).toHaveLength(1);
    client.dispose();
  });

  it("does not raise the notices again for history replayed after a reconnect", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, {
      head: 2,
      replay: [serverMessage(1, TRANSFER, { replayed: true }), serverMessage(2, "Bob Reyes has joined the conversation.", { sender_type: "system", replayed: true })],
    });
    const snapshot = client.getSnapshot();
    expect(snapshot.workflowState).toBe("human_active");
    expect(snapshot.agentName).toBe("Bob Reyes");
    expect(snapshot.notices.filter((n) => n.kind === "transfer" || n.kind === "agent")).toHaveLength(0);
    client.dispose();
  });
});

describe("customer quick questions", () => {
  it("offers the nine demo questions, including one no virtual agent supports", () => {
    expect(QUICK_PHRASES).toEqual([
      "Where is my order?",
      "Can I return my product?",
      "What is the price of this product?",
      "Why was I charged twice?",
      "My product is not working.",
      "What are your FAQs?",
      "I want to file a complaint.",
      "I want to speak to a human.",
      "What is the weather today?",
    ]);
  });

  it("demo mode answers the supported ones and transfers the unsupported one", () => {
    expect(demoReply("What is the price of this product?").escalate).toBe(false);
    expect(demoReply("What are your FAQs?").reply).toMatch(/frequently asked/);
    expect(demoReply("My product is not working.").reply).toMatch(/power button/);
    const weather = demoReply("What is the weather today?");
    expect(weather.escalate).toBe(true);
    expect(weather.reply).toContain(DEMO_TRANSFER);
  });
});
