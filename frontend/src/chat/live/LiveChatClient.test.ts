import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { FakeLiveServer, flush, serverMessage } from "../../test/fakeLiveServer";
import { LiveChatClient } from "./LiveChatClient";

function makeClient(server: FakeLiveServer, overrides = {}) {
  return new LiveChatClient({
    baseUrl: "ws://test",
    tenantId: "acme",
    conversationId: "conv-1",
    token: "jwt",
    senderId: "cust-1",
    socketFactory: server.factory,
    random: () => 0,
    recoveredHoldMs: 50,
    ...overrides,
  });
}

describe("LiveChatClient", () => {
  let server: FakeLiveServer;
  beforeEach(() => {
    vi.useFakeTimers();
    server = new FakeLiveServer();
  });
  afterEach(() => vi.useRealTimers());

  it("connects to the tenant's conversation and reports the pod", async () => {
    const client = makeClient(server);
    client.connect();
    expect(client.getSnapshot().state).toBe("connecting");
    await flush();
    expect(server.last.url).toBe("ws://test/ws/customer/acme/conv-1");
    expect(server.last.sent[0]).toEqual({ type: "connect", token: "jwt", tenant_id: "acme", conversation_id: "conv-1" });
    server.welcome(server.last, { pod: "chat-pod-7", head: 1, replay: [serverMessage(1, "Hi!")] });
    const snapshot = client.getSnapshot();
    expect(snapshot.state).toBe("connected");
    expect(snapshot.stats.pod).toBe("chat-pod-7");
    expect(snapshot.messages.map((m) => [m.sequenceNumber, m.text])).toEqual([[1, "Hi!"]]);
  });

  it("moves a sent message through sending, delivered and acknowledged", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 1, replay: [serverMessage(1, "Hi!")] });
    const clientId = client.send("Where is my order?");
    expect(clientId).toMatch(/^web-[A-Za-z0-9._:-]{8,60}$/);
    let [, own] = client.getSnapshot().messages;
    expect([own.delivery, own.sequenceNumber]).toEqual(["sending", undefined]);
    expect(server.last.framesOf("message")[0]).toMatchObject({ client_message_id: clientId, text: "Where is my order?", tenant_id: "acme" });

    server.last.push({ type: "delivered", client_message_id: clientId, message_id: "msg-2", sequence_number: 2, duplicate: false });
    [, own] = client.getSnapshot().messages;
    expect([own.delivery, own.sequenceNumber]).toEqual(["delivered", 2]);
    expect(server.last.framesOf("acknowledged").at(-1)).toMatchObject({ sequence_number: 2, message_id: "msg-2" });

    server.last.push({ type: "acknowledged", status: "recorded", sequence_number: 2 });
    [, own] = client.getSnapshot().messages;
    expect(own.delivery).toBe("acknowledged");
    expect(client.getSnapshot().stats.lastAcknowledgedSequence).toBe(2);
  });

  it("reconnects after a drop, resumes after the last sequence held and replays what was missed", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { pod: "chat-pod-1", head: 2, replay: [serverMessage(1, "Hi!"), serverMessage(2, "How can I help?")] });

    server.last.drop();
    expect(client.getSnapshot().state).toBe("reconnecting");
    expect(client.getSnapshot().stats.reconnectAttempt).toBe(1);
    await vi.advanceTimersByTimeAsync(300);
    expect(server.sockets).toHaveLength(2);
    expect(client.getSnapshot().state).toBe("recovering");
    expect(server.last.sent[0]).toMatchObject({ type: "reconnect", last_seen_sequence: 2 });

    server.last.push({ type: "reconnect", status: "accepted", pod: "chat-pod-2", resume_after_sequence: 2, last_acknowledged_sequence: 2, head_sequence: 4 });
    expect(client.getSnapshot().state).toBe("replaying");
    server.last.push(serverMessage(3, "Missed one", { replayed: true }));
    server.last.push(serverMessage(4, "Missed two", { replayed: true }));
    server.last.push({ type: "reconnect", status: "synchronized", replayed_count: 2, through_sequence: 4 });

    const snapshot = client.getSnapshot();
    expect(snapshot.state).toBe("recovered");
    expect(snapshot.stats).toMatchObject({ lastReplayCount: 2, totalReplayed: 4, reconnects: 1, pod: "chat-pod-2", previousPod: "chat-pod-1" });
    expect(snapshot.messages.map((m) => m.sequenceNumber)).toEqual([1, 2, 3, 4]);
    expect(snapshot.messages.filter((m) => m.replayed).map((m) => m.sequenceNumber)).toEqual([1, 2, 3, 4]);
    expect(snapshot.notices.map((n) => n.kind)).toEqual(["handover", "recovered"]);
    await vi.advanceTimersByTimeAsync(60);
    expect(client.getSnapshot().state).toBe("connected");
  });

  it("drops repeated messages and counts the duplicates the server recognised", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 1, replay: [serverMessage(1, "Hi!")] });
    server.last.push(serverMessage(1, "Hi!"));
    expect(client.getSnapshot().messages).toHaveLength(1);
    expect(client.getSnapshot().stats.duplicatesPrevented).toBe(1);

    const clientId = client.send("Hello");
    server.last.push({ type: "delivered", client_message_id: clientId, message_id: "msg-2", sequence_number: 2, duplicate: true });
    const { stats, notices, messages } = client.getSnapshot();
    expect([stats.duplicatesPrevented, stats.serverDuplicates]).toEqual([2, 1]);
    expect(notices.filter((n) => n.kind === "duplicate")).toHaveLength(2);
    expect(messages.map((m) => m.sequenceNumber)).toEqual([1, 2]);
  });

  it("keeps unsent messages through a reconnect and resends them with the same ID", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 0 });
    const clientId = client.send("Are you there?");
    server.last.drop();
    expect(client.getSnapshot().messages[0].delivery).toBe("sending");
    await vi.advanceTimersByTimeAsync(300);
    server.welcome(server.last, { lifecycle: "reconnect", head: 0 });
    expect(server.last.framesOf("message")).toEqual([expect.objectContaining({ client_message_id: clientId })]);
  });

  it("waits for retry_after_ms when another pod still owns the session", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 0 });
    server.last.drop();
    await vi.advanceTimersByTimeAsync(300);
    server.last.push({ type: "error", code: "ownership_busy", message: "busy", retryable: true, retry_after_ms: 2000, owner_pod: "chat-pod-1" });
    expect(client.getSnapshot().state).toBe("recovering");
    expect(client.getSnapshot().error?.code).toBe("ownership_busy");
    await vi.advanceTimersByTimeAsync(1500);
    expect(server.sockets).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(700);
    expect(server.sockets).toHaveLength(3);
  });

  it("stops and explains a close that a retry cannot fix", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.last.drop(4404);
    const snapshot = client.getSnapshot();
    expect(snapshot.state).toBe("disconnected");
    expect(snapshot.error).toMatchObject({ code: "conversation_not_found", retryable: false });
    await vi.advanceTimersByTimeAsync(60_000);
    expect(server.sockets).toHaveLength(1);
  });

  it("reports a failed recovery when the history is incomplete, then retries", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 0 });
    client.reconnect();
    await flush();
    server.last.push({ type: "reconnect", status: "accepted", pod: "chat-pod-1", resume_after_sequence: 0, head_sequence: 5 });
    server.last.push({ type: "reconnect", status: "incomplete", replayed_count: 0, through_sequence: 0 });
    expect(client.getSnapshot().state).toBe("recovery_failed");
    expect(client.getSnapshot().error?.code).toBe("history_unavailable");
    await vi.advanceTimersByTimeAsync(2000);
    expect(server.sockets.length).toBeGreaterThan(2);
  });

  it("disconnects on request without reconnecting", async () => {
    const client = makeClient(server);
    client.connect();
    await flush();
    server.welcome(server.last, { head: 0 });
    client.disconnect();
    expect(client.getSnapshot().state).toBe("disconnected");
    await vi.advanceTimersByTimeAsync(60_000);
    expect(server.sockets).toHaveLength(1);
  });

  it("asks the status endpoint for the session version", async () => {
    const client = makeClient(server, { fetchStatus: async () => ({ owner: { pod: "chat-pod-1", generation: 3 } }) });
    client.connect();
    await flush();
    server.welcome(server.last, { head: 0 });
    await flush();
    expect(client.getSnapshot().stats.sessionVersion).toBe(3);
  });
});
