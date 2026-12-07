/**
 * An in-browser stand-in for Chat Service, used only in demo mode.
 *
 * It speaks the same live-chat protocol as the real server, so the real LiveChatClient runs
 * unchanged against it. Everything it sends is simulated, and the UI labels it so: the client
 * is created with ``demo: true`` and every message shows a "Simulated" badge. Nothing here
 * talks to the network.
 *
 * Demo controls show the recovery behaviour without a cluster:
 * - simulatePodFailure(): the connection drops; while the customer is away a message arrives;
 *   the next pod first reports ownership_busy (the old lease), then claims the session and
 *   replays everything after the last acknowledgement.
 * - simulateDuplicateDelivery(): the last message is delivered a second time.
 */
import type { SessionStatus, SocketLike } from "./types";

type Frame = Record<string, unknown>;

interface Stored {
  message_id: string;
  sequence_number: number;
  client_message_id: string | null;
  sender_id: string;
  sender_type: string;
  sender_name: string;
  text: string;
  timestamp: string;
}

export interface DemoChatServerOptions {
  tenantId: string;
  conversationId: string;
  customerId: string;
  customerName: string;
  /** Delay before each server frame. */
  latencyMs?: number;
  /** Delay before the assistant answers. */
  replyDelayMs?: number;
}

const PODS = ["demo-chat-pod-a", "demo-chat-pod-b", "demo-chat-pod-c"];
const AGENT = { id: "demo-agent-alex", name: "Alex Rivera" };

/** Canned assistant replies by topic. All of them are simulated. */
/** Same sentence as the real Supervisor virtual agent (virtual-agent-service, worker.TRANSFER_TEXT). */
export const DEMO_TRANSFER = "I’m transferring your conversation to a human support agent.";

export function demoReply(text: string): { reply: string; escalate: boolean } {
  const t = text.toLowerCase();
  if (/human|person|agent|manager|someone real/.test(t)) return { reply: `Of course. ${DEMO_TRANSFER}`, escalate: true };
  if (/weather|forecast|news|sports|stock|joke|recipe|movie/.test(t))
    return { reply: `That’s outside what our virtual assistants can help with. ${DEMO_TRANSFER}`, escalate: true };
  if (/price|cost|recommend|product advisor/.test(t) && !/not working|return/.test(t))
    return { reply: "The Summit Hiking Boots are $149.00 and the Trailhead 2-Person Tent is $189.00. Both are in stock.", escalate: false };
  if (/faq|frequently asked/.test(t))
    return { reply: "Our most frequently asked questions are about shipping times, returns within 30 days, the 1-year warranty and support hours.", escalate: false };
  if (/order|track|deliver|shipping|arrive/.test(t))
    return { reply: "Your order ORD-1002 (Summit Hiking Boots) is in transit and should arrive in 2 days. Tracking: TRK-ACME-1002.", escalate: false };
  if (/return|refund|exchange/.test(t))
    return { reply: "Yes, that product can be returned within 30 days. I can start a return for ORD-1001; would you like a refund or an exchange?", escalate: false };
  if (/charged twice|double|billing|charge|payment/.test(t))
    return { reply: "I see two charges of $149.00 on Nov 3. One is a pending authorisation that will drop off within 3 business days. I've flagged it for billing to confirm.", escalate: false };
  if (/complaint|unacceptable|terrible|angry/.test(t))
    return { reply: "I'm sorry about this experience. I've filed complaint CMP-4821 and a supervisor will review it within one business day.", escalate: false };
  if (/technical|support|broken|not working|error|crash/.test(t))
    return { reply: "Let's fix that. Please hold the power button for 10 seconds, then charge for 30 minutes. Did that help?", escalate: false };
  return { reply: "Thanks for your message. I can help with orders, returns, billing and technical issues.", escalate: false };
}

class DemoSocket implements SocketLike {
  onopen: ((event: unknown) => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onclose: ((event: { code: number; reason?: string }) => void) | null = null;
  onerror: ((event: unknown) => void) | null = null;
  closed = false;

  constructor(private readonly server: DemoChatServer) {
    server.schedule(() => !this.closed && this.onopen?.({}), 0);
  }

  send(data: string): void {
    if (!this.closed) this.server.receive(this, JSON.parse(data));
  }

  close(code = 1000, reason = ""): void {
    if (this.closed) return;
    this.closed = true;
    this.server.detach(this);
    this.server.schedule(() => this.onclose?.({ code, reason }), 0);
  }

  deliver(frame: Frame): void {
    if (!this.closed) this.onmessage?.({ data: JSON.stringify(frame) });
  }

  /** The pod vanished: the client sees an abnormal close. */
  drop(): void {
    if (this.closed) return;
    this.closed = true;
    this.onclose?.({ code: 1006, reason: "simulated pod failure" });
  }
}

export class DemoChatServer {
  private readonly log: Stored[] = [];
  private readonly byClientId = new Map<string, Stored>();
  private active: DemoSocket | null = null;
  private pod = 0;
  private generation = 0;
  private lastAck = 0;
  private workflow = "virtual";
  private agentName = "";
  private busyOnce = false;
  private timers = new Set<ReturnType<typeof setTimeout>>();
  private idCounter = 0;
  private readonly latency: number;
  private readonly replyDelay: number;

  constructor(private readonly options: DemoChatServerOptions) {
    this.latency = options.latencyMs ?? 120;
    this.replyDelay = options.replyDelayMs ?? 900;
    this.append({ sender_id: "engagehub", sender_type: "system", sender_name: "EngageHub", text: "Hi! You're chatting with the EngageHub demo assistant. How can we help?" });
  }

  /** Pass to LiveChatClient as ``socketFactory``. */
  socketFactory = (): SocketLike => new DemoSocket(this);

  /** Stands in for GET /api/chat/live/{tenant}/{conversation}/status. */
  fetchStatus = async (): Promise<SessionStatus> => ({
    owner: { pod: PODS[this.pod], generation: this.generation },
    cursor: { last_acknowledged_sequence: this.lastAck },
  });

  get currentPod(): string {
    return PODS[this.pod];
  }

  simulatePodFailure(): void {
    const socket = this.active;
    this.active = null;
    socket?.drop();
    this.pod = (this.pod + 1) % PODS.length;
    this.busyOnce = true;
    this.schedule(() => {
      const from = this.workflow === "human_active" ? { sender_id: AGENT.id, sender_type: "human_agent", sender_name: AGENT.name } : { sender_id: "va-assistant", sender_type: "virtual_agent", sender_name: "Assistant" };
      this.append({ ...from, text: "Sent while your connection was down: I'm still here, and this message will be replayed when you reconnect." });
    }, 150);
  }

  simulateDuplicateDelivery(): void {
    const last = this.log[this.log.length - 1];
    if (last) this.send(this.active, this.messageFrame(last, false));
  }

  dispose(): void {
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();
    this.active = null;
  }

  // Protocol

  receive(socket: DemoSocket, frame: Frame): void {
    switch (frame.type) {
      case "connect":
      case "reconnect":
        this.onConnect(socket, frame);
        break;
      case "message":
        this.onMessage(socket, frame);
        break;
      case "acknowledged": {
        const sequence = Number(frame.sequence_number);
        if (sequence > this.lastAck && sequence <= this.log.length) this.lastAck = sequence;
        this.send(socket, { type: "acknowledged", status: "recorded", sequence_number: sequence, message_id: frame.message_id ?? "" });
        break;
      }
      case "ping":
        this.send(socket, { type: "pong" });
        break;
    }
  }

  detach(socket: DemoSocket): void {
    if (this.active === socket) this.active = null;
  }

  schedule(fn: () => void, ms: number): void {
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      fn();
    }, ms);
    this.timers.add(timer);
  }

  private onConnect(socket: DemoSocket, frame: Frame): void {
    if (this.busyOnce) {
      // The failed pod's lease has not expired yet: the new pod refuses once, as Chat Service does.
      this.busyOnce = false;
      this.send(socket, { type: "error", code: "ownership_busy", message: "Another server still owns this conversation.", retryable: true, retry_after_ms: 1500, owner_pod: PODS[(this.pod + PODS.length - 1) % PODS.length] });
      this.schedule(() => socket.close(1013, "ownership_busy"), this.latency + 10);
      return;
    }
    this.active?.close(4409, "superseded");
    this.active = socket;
    this.generation += 1;
    const lifecycle = String(frame.type);
    const after = lifecycle === "reconnect" ? Number(frame.last_seen_sequence ?? 0) : this.lastAck;
    const replay = this.log.filter((m) => m.sequence_number > after);
    this.send(socket, {
      type: lifecycle,
      status: "accepted",
      protocol_version: "1",
      session_id: `demo-session-${this.options.conversationId}`,
      sender_id: this.options.customerId,
      sender_type: "customer",
      pod: PODS[this.pod],
      resume_after_sequence: after,
      last_acknowledged_sequence: this.lastAck,
      head_sequence: this.log.length,
      workflow_state: this.workflow,
      assigned_agent_id: this.workflow === "human_active" ? AGENT.id : "",
      assigned_agent_name: this.agentName,
      migrated: false,
    });
    for (const message of replay) this.send(socket, this.messageFrame(message, true));
    this.send(socket, { type: lifecycle, status: "synchronized", replayed_count: replay.length, through_sequence: this.log.length });
  }

  private onMessage(socket: DemoSocket, frame: Frame): void {
    const clientId = String(frame.client_message_id);
    const existing = this.byClientId.get(clientId);
    if (existing) {
      this.send(socket, this.deliveredFrame(existing, true));
      return;
    }
    const stored = this.append({ sender_id: this.options.customerId, sender_type: "customer", sender_name: this.options.customerName, text: String(frame.text), client_message_id: clientId }, false);
    this.send(socket, this.deliveredFrame(stored, false));
    this.respond(stored.text);
  }

  private respond(text: string): void {
    if (this.workflow === "human_active") {
      this.typing({ sender_id: AGENT.id, sender_type: "human_agent", sender_name: AGENT.name });
      this.schedule(() => this.append({ sender_id: AGENT.id, sender_type: "human_agent", sender_name: AGENT.name, text: "Thanks, I'm looking into that for you now." }), this.replyDelay);
      return;
    }
    const { reply, escalate } = demoReply(text);
    this.typing({ sender_id: "va-assistant", sender_type: "virtual_agent", sender_name: "Assistant" });
    this.schedule(() => {
      this.append({ sender_id: "va-assistant", sender_type: "virtual_agent", sender_name: "Assistant", text: reply });
      if (!escalate) return;
      this.workflow = "waiting_human";
      this.schedule(() => {
        this.workflow = "human_active";
        this.agentName = AGENT.name;
        this.append({ sender_id: "engagehub", sender_type: "system", sender_name: "EngageHub", text: `${AGENT.name} has joined the conversation.` });
        this.schedule(() => this.append({ sender_id: AGENT.id, sender_type: "human_agent", sender_name: AGENT.name, text: `Hi ${this.options.customerName.split(" ")[0]}, I'm Alex. I can see your recent orders. What can I do for you?` }), this.replyDelay);
      }, this.replyDelay * 1.5);
    }, this.replyDelay);
  }

  private typing(from: { sender_id: string; sender_type: string; sender_name: string }): void {
    this.send(this.active, { type: "typing", ...from, is_typing: true });
  }

  /** Store a message with the next sequence number and push it to the connected client. */
  private append(message: Omit<Stored, "message_id" | "sequence_number" | "timestamp" | "client_message_id"> & { client_message_id?: string }, push = true): Stored {
    this.idCounter += 1;
    const stored: Stored = {
      message_id: `demo-msg-${this.idCounter.toString().padStart(4, "0")}`,
      sequence_number: this.log.length + 1,
      client_message_id: message.client_message_id ?? null,
      sender_id: message.sender_id,
      sender_type: message.sender_type,
      sender_name: message.sender_name,
      text: message.text,
      timestamp: new Date().toISOString(),
    };
    this.log.push(stored);
    if (stored.client_message_id) this.byClientId.set(stored.client_message_id, stored);
    if (push) this.send(this.active, this.messageFrame(stored, false));
    return stored;
  }

  private messageFrame(message: Stored, replayed: boolean): Frame {
    return { type: "message", ...message, metadata: {}, replayed };
  }

  private deliveredFrame(message: Stored, duplicate: boolean): Frame {
    return {
      type: "delivered",
      client_message_id: message.client_message_id,
      message_id: message.message_id,
      sequence_number: message.sequence_number,
      sender_id: message.sender_id,
      sender_type: "customer",
      duplicate,
    };
  }

  private send(socket: DemoSocket | null, frame: Frame): void {
    if (!socket) return;
    const full = { ...frame, tenant_id: this.options.tenantId, conversation_id: this.options.conversationId, timestamp: new Date().toISOString() };
    this.schedule(() => socket.deliver(full), this.latency);
  }
}
