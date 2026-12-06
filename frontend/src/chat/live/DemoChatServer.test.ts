import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { DemoChatServer, demoReply } from "./DemoChatServer";
import { LiveChatClient } from "./LiveChatClient";

/** The real client against the in-browser demo server: demo mode runs the same protocol code. */
describe("demo mode", () => {
  let server: DemoChatServer;
  let client: LiveChatClient;

  beforeEach(() => {
    vi.useFakeTimers();
    server = new DemoChatServer({ tenantId: "acme", conversationId: "demo-1", customerId: "cust-1", customerName: "Dana Whitfield", latencyMs: 10, replyDelayMs: 100 });
    client = new LiveChatClient({
      baseUrl: "ws://demo",
      tenantId: "acme",
      conversationId: "demo-1",
      token: "",
      senderId: "cust-1",
      demo: true,
      socketFactory: server.socketFactory,
      fetchStatus: server.fetchStatus,
      random: () => 0,
      recoveredHoldMs: 10_000,
    });
  });
  afterEach(() => {
    client.dispose();
    server.dispose();
    vi.useRealTimers();
  });

  it("greets, answers by topic and marks the conversation as simulated", async () => {
    client.connect();
    await vi.advanceTimersByTimeAsync(100);
    expect(client.getSnapshot()).toMatchObject({ state: "connected", demo: true });
    expect(client.getSnapshot().messages[0]).toMatchObject({ sequenceNumber: 1, senderType: "system" });

    client.send("Where is my order?");
    await vi.advanceTimersByTimeAsync(50);
    expect(client.getSnapshot().messages[1]).toMatchObject({ sequenceNumber: 2, delivery: "acknowledged" });
    await vi.advanceTimersByTimeAsync(200);
    const reply = client.getSnapshot().messages[2];
    expect(reply).toMatchObject({ sequenceNumber: 3, senderType: "virtual_agent" });
    expect(reply.text).toContain("ORD-1002");
    expect(client.getSnapshot().stats.sessionVersion).toBe(1);
  });

  it("escalates to a demo agent", async () => {
    client.connect();
    await vi.advanceTimersByTimeAsync(100);
    client.send("I want to speak to a human.");
    await vi.advanceTimersByTimeAsync(1000);
    const snapshot = client.getSnapshot();
    expect(snapshot.workflowState).toBe("human_active");
    expect(snapshot.agentName).toBe("Alex Rivera");
    expect(snapshot.messages.some((m) => m.senderType === "human_agent")).toBe(true);
  });

  it("recovers from a simulated pod failure with replay on another pod", async () => {
    client.connect();
    await vi.advanceTimersByTimeAsync(100);
    const firstPod = client.getSnapshot().stats.pod;
    server.simulatePodFailure();
    expect(client.getSnapshot().state).toBe("reconnecting");
    await vi.advanceTimersByTimeAsync(400); // first attempt: the old lease is still live
    expect(client.getSnapshot().state).toBe("recovering");
    expect(client.getSnapshot().error?.code).toBe("ownership_busy");
    await vi.advanceTimersByTimeAsync(2000);
    const snapshot = client.getSnapshot();
    expect(snapshot.state).toBe("recovered");
    expect(snapshot.stats.pod).not.toBe(firstPod);
    expect(snapshot.stats.previousPod).toBe(firstPod);
    expect(snapshot.stats.lastReplayCount).toBeGreaterThanOrEqual(1);
    expect(snapshot.messages.at(-1)?.text).toContain("connection was down");
    expect(snapshot.stats.sessionVersion).toBe(2);
  });

  it("shows a duplicated delivery once", async () => {
    client.connect();
    await vi.advanceTimersByTimeAsync(100);
    server.simulateDuplicateDelivery();
    await vi.advanceTimersByTimeAsync(50);
    expect(client.getSnapshot().messages).toHaveLength(1);
    expect(client.getSnapshot().stats.duplicatesPrevented).toBe(1);
  });

  it("answers each quick phrase topic", () => {
    expect(demoReply("Can I return this product?").reply).toMatch(/return/i);
    expect(demoReply("Why was I charged twice?").reply).toMatch(/charge/i);
    expect(demoReply("I want to file a complaint.").reply).toMatch(/complaint/i);
    expect(demoReply("I need technical support.").reply).toMatch(/power button/i);
    expect(demoReply("I want to speak to a human.").escalate).toBe(true);
  });
});
