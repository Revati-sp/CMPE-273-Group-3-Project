/**
 * Client for the live-chat protocol: /ws/customer/{tenant_id}/{conversation_id} and
 * /ws/agent/{tenant_id}/{conversation_id} (docs/chat-websocket-protocol.md).
 *
 * The existing clients in src/chat (the /ws support protocol) and src/replay (the reply
 * stream) speak other protocols, so this one is separate. It keeps their approach: a
 * transport-independent class (sockets are injected, so tests and demo mode use fakes),
 * exponential backoff with jitter, and deduplication by message ID.
 *
 * - **Sending**: each message gets a client_message_id and stays "sending" until the server
 *   answers ``delivered`` with its sequence number. After a reconnect it is resent with the
 *   same ID, and the server answers ``duplicate: true`` instead of storing it twice.
 * - **Receiving**: messages are kept by message ID and ordered by sequence number. A repeat
 *   (replay overlap, redelivery) is dropped and counted as a duplicate prevented.
 * - **Acknowledging**: the highest sequence held in order is acknowledged; the server's
 *   ``acknowledged`` (recorded) marks messages up to it as acknowledged.
 * - **Recovery**: an unexpected close reconnects with ``reconnect`` and the last sequence held,
 *   moving through reconnecting → recovering → replaying → recovered. ownership_busy waits for
 *   retry_after_ms; server_draining, stale_owner and server restarts reconnect at once.
 */
import type { ConnectionState } from "../../types/connection";

/** The virtual agent's transfer message, and the queue's "number N in line" message. */
const TRANSFER = /transferring (your conversation|you) to a human/i;
const QUEUED = /number \d+ in line/i;
import type {
  LiveChatSnapshot,
  LiveError,
  LiveMessage,
  LiveNotice,
  NoticeKind,
  RecoveryStats,
  SessionStatus,
  SocketFactory,
  SocketLike,
} from "./types";

export interface LiveChatOptions {
  /** ws:// or wss:// origin, for example ``ws://localhost:5173``. */
  baseUrl: string;
  tenantId: string;
  conversationId: string;
  token: string;
  senderId: string;
  endpoint?: "customer" | "agent";
  /** Load the whole conversation on the first connection (an existing conversation). */
  loadHistory?: boolean;
  socketFactory?: SocketFactory;
  /** Reads the session's owner generation (GET /api/chat/live/{t}/{c}/status). */
  fetchStatus?: () => Promise<SessionStatus | null>;
  demo?: boolean;
  random?: () => number;
  heartbeatMs?: number;
  /** How long "Session recovered" is shown before the state returns to "Connected". */
  recoveredHoldMs?: number;
  maxReconnectAttempts?: number;
}

/** Closes that a reconnect cannot fix. */
const TERMINAL_CLOSES: Record<number, { code: string; message: string }> = {
  4400: { code: "bad_request", message: "The connection request was rejected as malformed." },
  4401: { code: "unauthorized", message: "Your session has expired. Please sign in again." },
  4403: { code: "forbidden", message: "You don't have access to this conversation." },
  4404: { code: "conversation_not_found", message: "This conversation could not be found." },
  4409: { code: "superseded", message: "This conversation was opened in another window or tab." },
};

const BACKOFF_BASE_MS = 500;
const BACKOFF_CAP_MS = 15_000;

export function backoffDelay(attempt: number, random: () => number = Math.random): number {
  const ceiling = Math.min(BACKOFF_CAP_MS, BACKOFF_BASE_MS * 2 ** attempt);
  return ceiling / 2 + random() * (ceiling / 2);
}

export function newClientMessageId(): string {
  const id = typeof crypto !== "undefined" && "randomUUID" in crypto
    ? crypto.randomUUID()
    : `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
  return `web-${id}`;
}

const EMPTY_STATS: RecoveryStats = {
  lastAcknowledgedSequence: 0,
  contiguousSequence: 0,
  headSequence: 0,
  lastReplayCount: 0,
  totalReplayed: 0,
  duplicatesPrevented: 0,
  serverDuplicates: 0,
  reconnects: 0,
  reconnectAttempt: 0,
  pod: "",
  previousPod: "",
  sessionVersion: null,
};

type Frame = Record<string, any>; // eslint-disable-line @typescript-eslint/no-explicit-any

export class LiveChatClient {
  private socket: SocketLike | null = null;
  private snapshot: LiveChatSnapshot;
  private readonly listeners = new Set<() => void>();
  private readonly byKey = new Map<string, LiveMessage>();
  private readonly seenMessageIds = new Set<string>();
  private readonly received = new Set<number>();
  private readonly pending: string[] = []; // client message IDs not yet delivered, in send order
  private ready = false;
  private userClosed = false;
  private recovering = false; // the current connection is a reconnect
  private syncReplayed = 0;
  private lastAckSent = 0;
  private nextNoticeId = 1;
  private timers = new Set<ReturnType<typeof setTimeout>>();
  private heartbeat: ReturnType<typeof setInterval> | null = null;
  private awaitingPong = false;
  private typingTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly random: () => number;

  constructor(private readonly options: LiveChatOptions) {
    this.random = options.random ?? Math.random;
    this.snapshot = {
      state: "idle",
      messages: [],
      stats: { ...EMPTY_STATS },
      typing: null,
      error: null,
      workflowState: "",
      agentName: "",
      notices: [],
      demo: options.demo ?? false,
      everConnected: false,
    };
  }

  // Observable state (for useSyncExternalStore)

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  getSnapshot = (): LiveChatSnapshot => this.snapshot;

  get url(): string {
    const { baseUrl, endpoint = "customer", tenantId, conversationId } = this.options;
    return `${baseUrl}/ws/${endpoint}/${encodeURIComponent(tenantId)}/${encodeURIComponent(conversationId)}`;
  }

  // Commands

  connect(): void {
    this.userClosed = false;
    this.clearTimers();
    this.open();
  }

  /** Close on purpose. No automatic reconnect until ``connect`` or ``reconnect``. */
  disconnect(): void {
    this.userClosed = true;
    this.clearTimers();
    const socket = this.socket;
    this.socket = null;
    this.ready = false;
    socket?.close(1000, "client disconnect");
    this.update({ state: "disconnected", typing: null });
  }

  /** Reconnect now, resuming after the last sequence held (as after a dropped connection). */
  reconnect(): void {
    this.userClosed = false;
    this.clearTimers();
    const socket = this.socket;
    this.socket = null;
    this.ready = false;
    socket?.close(1000, "client reconnect");
    this.update({ error: null, stats: { ...this.snapshot.stats, reconnectAttempt: 0 } });
    this.open();
  }

  dispose(): void {
    this.userClosed = true;
    this.clearTimers();
    this.socket?.close(1000, "client closing");
    this.socket = null;
    this.listeners.clear();
  }

  /** Queue a message; it is sent now if connected, otherwise as soon as the connection is ready. */
  send(text: string): string {
    const clientMessageId = newClientMessageId();
    const message: LiveMessage = {
      key: clientMessageId,
      clientMessageId,
      text,
      senderId: this.options.senderId,
      senderType: this.options.endpoint === "agent" ? "human_agent" : "customer",
      senderName: "You",
      timestamp: new Date().toISOString(),
      own: true,
      delivery: this.ready ? "sending" : "queued",
      replayed: false,
      acknowledged: false,
    };
    this.byKey.set(clientMessageId, message);
    this.pending.push(clientMessageId);
    if (this.ready) this.transmit(message);
    this.emitMessages();
    return clientMessageId;
  }

  setTyping(isTyping: boolean): void {
    if (this.ready) this.sendFrame({ type: "typing", ...this.scope(), is_typing: isTyping });
  }

  clearNotices(): void {
    this.update({ notices: [] });
  }

  // Connection

  private open(): void {
    const factory = this.options.socketFactory ?? ((url: string) => new WebSocket(url) as unknown as SocketLike);
    this.recovering = this.snapshot.everConnected;
    this.update({ state: this.recovering ? "recovering" : "connecting", typing: null });
    let socket: SocketLike;
    try {
      socket = factory(this.url);
    } catch {
      this.onClosed(1006);
      return;
    }
    this.socket = socket;
    socket.onopen = () => {
      if (socket !== this.socket) return;
      const { contiguousSequence } = this.snapshot.stats;
      const resume = this.recovering || (this.options.loadHistory && !this.snapshot.everConnected);
      this.sendFrame(
        resume
          ? { type: "reconnect", token: this.options.token, ...this.scope(), last_seen_sequence: contiguousSequence }
          : { type: "connect", token: this.options.token, ...this.scope() },
      );
    };
    socket.onmessage = (event) => {
      if (socket !== this.socket) return;
      try {
        this.onFrame(JSON.parse(String(event.data)));
      } catch {
        this.notice("warning", "Ignored a frame that was not valid JSON.");
      }
    };
    socket.onclose = (event) => {
      if (socket === this.socket) this.onClosed(event.code);
    };
    socket.onerror = () => undefined; // onclose follows
  }

  private onClosed(code: number): void {
    this.socket = null;
    this.ready = false;
    this.stopHeartbeat();
    if (this.userClosed) return;
    const terminal = TERMINAL_CLOSES[code];
    if (terminal) {
      this.userClosed = true;
      this.update({ state: this.snapshot.everConnected ? "recovery_failed" : "disconnected", error: { ...terminal, retryable: false } });
      return;
    }
    const attempt = this.snapshot.stats.reconnectAttempt + 1;
    const max = this.options.maxReconnectAttempts ?? 8;
    if (attempt > max) {
      this.update({
        state: "recovery_failed",
        error: { code: "unreachable", message: "Chat Service could not be reached after several attempts.", retryable: true },
      });
      return;
    }
    this.update({ state: "reconnecting", stats: { ...this.snapshot.stats, reconnectAttempt: attempt } });
    this.later(() => this.open(), backoffDelay(attempt - 1, this.random));
  }

  private onFrame(frame: Frame): void {
    switch (frame.type) {
      case "connect":
      case "reconnect":
        this.onLifecycle(frame);
        break;
      case "message":
        this.onMessage(frame);
        break;
      case "delivered":
        this.onDelivered(frame);
        break;
      case "acknowledged":
        if (frame.status === "recorded") this.onAcknowledged(Number(frame.sequence_number));
        break;
      case "typing":
        this.onTyping(frame);
        break;
      case "error":
        this.onError(frame);
        break;
      case "pong":
        this.awaitingPong = false;
        break;
    }
  }

  private onLifecycle(frame: Frame): void {
    const stats = { ...this.snapshot.stats };
    if (frame.status === "accepted") {
      if (stats.pod && frame.pod && frame.pod !== stats.pod) {
        stats.previousPod = stats.pod;
        this.notice("handover", `Your conversation moved from ${stats.pod} to ${frame.pod}.`);
      }
      stats.pod = frame.pod ?? stats.pod;
      stats.headSequence = Number(frame.head_sequence ?? stats.headSequence);
      stats.lastAcknowledgedSequence = Math.max(stats.lastAcknowledgedSequence, Number(frame.last_acknowledged_sequence ?? 0));
      // Messages at or below the resume point are not sent again: count them as held.
      stats.contiguousSequence = Math.max(stats.contiguousSequence, Number(frame.resume_after_sequence ?? 0));
      this.syncReplayed = 0;
      this.update({
        state: this.recovering ? "replaying" : "connecting",
        stats,
        error: null,
        workflowState: frame.workflow_state ?? this.snapshot.workflowState,
        agentName: frame.assigned_agent_name ?? this.snapshot.agentName,
      });
      this.markAcknowledged(stats.lastAcknowledgedSequence);
    } else if (frame.status === "synchronized" || frame.status === "incomplete") {
      const replayed = Number(frame.replayed_count ?? this.syncReplayed);
      const wasRecovery = this.recovering;
      stats.lastReplayCount = replayed;
      stats.totalReplayed += replayed;
      stats.reconnectAttempt = 0;
      if (wasRecovery) stats.reconnects += 1;
      this.ready = true;
      this.startHeartbeat();
      if (frame.status === "incomplete") {
        this.update({ state: "recovery_failed", stats, error: { code: "history_unavailable", message: "Part of the history could not be loaded; retrying.", retryable: true } });
        this.later(() => this.reconnect(), backoffDelay(1, this.random));
      } else {
        this.update({ state: wasRecovery ? "recovered" : "connected", stats, everConnected: true, error: null });
        if (wasRecovery) {
          this.notice("recovered", replayed ? `Session recovered: ${replayed} missed message${replayed === 1 ? "" : "s"} replayed in order.` : "Session recovered: nothing was missed.");
          this.later(() => this.snapshot.state === "recovered" && this.update({ state: "connected" }), this.options.recoveredHoldMs ?? 4000);
        } else if (replayed > 0 && this.options.loadHistory) {
          this.notice("replay", `Loaded ${replayed} earlier message${replayed === 1 ? "" : "s"} of this conversation.`);
        }
      }
      this.flushPending();
      this.acknowledge();
      void this.refreshStatus();
    } else if (frame.status === "required") {
      // The pod is shutting down and handed the session off: reconnect at once.
      this.notice("info", `${frame.reason === "server_draining" ? "Chat Service is moving your session" : "Chat Service is restarting"}; reconnecting.`);
      this.reconnect();
    }
  }

  private onMessage(frame: Frame): void {
    const messageId = String(frame.message_id);
    if (this.seenMessageIds.has(messageId)) {
      this.countDuplicate(false, `Message #${frame.sequence_number} arrived again and was shown once.`);
      return;
    }
    this.seenMessageIds.add(messageId);
    if (frame.replayed) this.syncReplayed += 1;
    const own = frame.sender_id === this.options.senderId && frame.client_message_id && this.byKey.has(frame.client_message_id);
    const existing = own ? this.byKey.get(frame.client_message_id) : undefined;
    if (existing) this.byKey.delete(existing.key);
    const message: LiveMessage = {
      key: messageId,
      messageId,
      clientMessageId: frame.client_message_id ?? null,
      sequenceNumber: Number(frame.sequence_number),
      text: String(frame.text ?? ""),
      senderId: String(frame.sender_id ?? ""),
      senderType: String(frame.sender_type ?? "system"),
      senderName: String(frame.sender_name ?? ""),
      timestamp: String(frame.timestamp ?? new Date().toISOString()),
      own: frame.sender_id === this.options.senderId,
      delivery: frame.sender_id === this.options.senderId ? "delivered" : undefined,
      replayed: Boolean(frame.replayed),
      acknowledged: false,
    };
    if (existing) this.removePending(existing.key);
    this.byKey.set(messageId, message);
    this.trackAgent(message);
    this.receive(message.sequenceNumber!);
    if (message.senderType !== "customer" && this.snapshot.typing) this.update({ typing: null });
    this.emitMessages();
    if (this.ready) this.acknowledge();
  }

  private onDelivered(frame: Frame): void {
    const clientId = String(frame.client_message_id);
    const messageId = String(frame.message_id);
    const sequence = Number(frame.sequence_number);
    const message = this.byKey.get(clientId);
    if (frame.duplicate) this.countDuplicate(true, `The server recognised a resend of message #${sequence} and stored it only once.`);
    if (message) {
      this.byKey.delete(clientId);
      this.removePending(clientId);
      if (this.seenMessageIds.has(messageId)) {
        // A replay already showed this message: keep that copy.
        this.emitMessages();
        return;
      }
      this.byKey.set(messageId, { ...message, key: messageId, messageId, sequenceNumber: sequence, delivery: "delivered", error: undefined });
    }
    this.seenMessageIds.add(messageId);
    this.receive(sequence);
    this.emitMessages();
    this.acknowledge();
  }

  private onAcknowledged(sequence: number): void {
    const stats = { ...this.snapshot.stats, lastAcknowledgedSequence: Math.max(this.snapshot.stats.lastAcknowledgedSequence, sequence) };
    this.update({ stats });
    this.markAcknowledged(stats.lastAcknowledgedSequence);
  }

  private onTyping(frame: Frame): void {
    if (frame.sender_id === this.options.senderId) return;
    if (this.typingTimer) clearTimeout(this.typingTimer);
    if (frame.is_typing) {
      this.update({ typing: { senderName: frame.sender_name || (frame.sender_type === "human_agent" ? "Support agent" : "Assistant"), senderType: frame.sender_type } });
      this.typingTimer = setTimeout(() => this.update({ typing: null }), 6000);
    } else {
      this.update({ typing: null });
    }
  }

  private onError(frame: Frame): void {
    const error: LiveError = { code: String(frame.code), message: String(frame.message ?? frame.code), retryable: Boolean(frame.retryable) };
    const clientId: string | undefined = frame.client_message_id ?? undefined;
    switch (error.code) {
      case "ownership_busy": {
        const wait = Number(frame.retry_after_ms ?? 1000);
        this.notice("warning", `Another Chat Service pod (${frame.owner_pod ?? "unknown"}) still holds your session; retrying in ${Math.ceil(wait / 1000)} s.`);
        this.update({ state: "recovering", error });
        this.dropSocket();
        this.later(() => this.open(), wait + 100);
        return;
      }
      case "server_draining":
      case "stale_owner":
        // The pod cannot serve this session any more; another one can. Pending messages are
        // resent with the same client_message_id after the reconnect.
        this.notice("info", error.code === "stale_owner" ? "That pod no longer owns your session; reconnecting to the new owner." : "That pod is shutting down; reconnecting.");
        this.dropSocket();
        this.later(() => this.open(), error.code === "server_draining" ? 200 : 0);
        return;
      case "temporarily_unavailable":
        if (clientId && this.byKey.has(clientId)) {
          this.later(() => {
            const message = this.byKey.get(clientId);
            if (message && this.ready) this.transmit(message);
          }, backoffDelay(1, this.random));
          return;
        }
        break;
    }
    if (clientId && this.byKey.has(clientId)) {
      const message = this.byKey.get(clientId)!;
      this.byKey.set(clientId, { ...message, delivery: "failed", error: error.message });
      this.removePending(clientId);
      this.emitMessages();
      return;
    }
    this.update({ error });
    this.notice("error", error.message);
  }

  // Helpers

  private scope() {
    return { tenant_id: this.options.tenantId, conversation_id: this.options.conversationId };
  }

  private transmit(message: LiveMessage): void {
    this.byKey.set(message.key, { ...message, delivery: "sending" });
    this.sendFrame({ type: "message", ...this.scope(), client_message_id: message.clientMessageId, text: message.text });
  }

  private flushPending(): void {
    for (const clientId of [...this.pending]) {
      const message = this.byKey.get(clientId);
      if (message && message.delivery !== "failed") this.transmit(message);
    }
    this.emitMessages();
  }

  private removePending(clientId: string): void {
    const index = this.pending.indexOf(clientId);
    if (index >= 0) this.pending.splice(index, 1);
  }

  private receive(sequence: number): void {
    if (!Number.isFinite(sequence)) return;
    this.received.add(sequence);
    let contiguous = this.snapshot.stats.contiguousSequence;
    while (this.received.has(contiguous + 1)) contiguous += 1;
    const head = Math.max(this.snapshot.stats.headSequence, sequence);
    this.snapshot = { ...this.snapshot, stats: { ...this.snapshot.stats, contiguousSequence: contiguous, headSequence: head } };
  }

  private acknowledge(): void {
    const sequence = this.snapshot.stats.contiguousSequence;
    if (!this.ready || sequence <= this.lastAckSent) return;
    const message = [...this.byKey.values()].find((m) => m.sequenceNumber === sequence);
    this.lastAckSent = sequence;
    this.sendFrame({ type: "acknowledged", ...this.scope(), sequence_number: sequence, message_id: message?.messageId ?? "" });
  }

  private markAcknowledged(sequence: number): void {
    let changed = false;
    for (const [key, message] of this.byKey) {
      if (message.sequenceNumber !== undefined && message.sequenceNumber <= sequence && !message.acknowledged) {
        this.byKey.set(key, { ...message, acknowledged: true, delivery: message.own ? "acknowledged" : message.delivery });
        changed = true;
      }
    }
    if (changed) this.emitMessages();
  }

  private countDuplicate(server: boolean, text: string): void {
    const stats = {
      ...this.snapshot.stats,
      duplicatesPrevented: this.snapshot.stats.duplicatesPrevented + 1,
      serverDuplicates: this.snapshot.stats.serverDuplicates + (server ? 1 : 0),
    };
    this.update({ stats });
    this.notice("duplicate", text);
  }

  private trackAgent(message: LiveMessage): void {
    const fresh = !message.replayed; // history replayed on (re)connect must not raise notices again
    if (message.senderType === "human_agent" && message.senderName) {
      this.update({ agentName: message.senderName, workflowState: "human_active" });
      return;
    }
    const joined = message.senderType === "system" ? /^(.+?) has joined the conversation/i.exec(message.text) : null;
    if (joined) {
      if (fresh && this.snapshot.workflowState !== "human_active") this.notice("agent", `${joined[1]} joined the conversation.`);
      this.update({ agentName: joined[1], workflowState: "human_active" });
    } else if (message.senderType === "system" && /resolved/i.test(message.text)) {
      this.update({ workflowState: "resolved" });
    } else if (message.senderType !== "customer" && (TRANSFER.test(message.text) || QUEUED.test(message.text))) {
      if (this.snapshot.workflowState === "human_active" || this.snapshot.workflowState === "waiting_human") return;
      this.update({ workflowState: "waiting_human", agentName: "" });
      if (fresh) this.notice("transfer", "Your conversation is being transferred to a human support agent.");
    }
  }

  private async refreshStatus(): Promise<void> {
    if (!this.options.fetchStatus) return;
    try {
      const status = await this.options.fetchStatus();
      if (status?.owner) this.update({ stats: { ...this.snapshot.stats, sessionVersion: status.owner.generation } });
    } catch {
      // The session version is informative; the chat works without it.
    }
  }

  private dropSocket(): void {
    const socket = this.socket;
    this.socket = null;
    this.ready = false;
    this.stopHeartbeat();
    socket?.close(1000, "client reconnecting");
  }

  private sendFrame(frame: object): void {
    try {
      this.socket?.send(JSON.stringify(frame));
    } catch {
      // The socket is closing; onclose reconnects and pending messages are resent.
    }
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    this.awaitingPong = false;
    this.heartbeat = setInterval(() => {
      if (this.awaitingPong) {
        // No pong for a whole interval: a half-open connection. Force a reconnect.
        const socket = this.socket;
        this.onClosed(1006);
        socket?.close();
        return;
      }
      this.awaitingPong = true;
      this.sendFrame({ type: "ping" });
    }, this.options.heartbeatMs ?? 20_000);
  }

  private stopHeartbeat(): void {
    if (this.heartbeat) clearInterval(this.heartbeat);
    this.heartbeat = null;
  }

  private later(fn: () => void, ms: number): void {
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      fn();
    }, ms);
    this.timers.add(timer);
  }

  private clearTimers(): void {
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();
    this.stopHeartbeat();
    if (this.typingTimer) clearTimeout(this.typingTimer);
  }

  private notice(kind: NoticeKind, text: string): void {
    const notice: LiveNotice = { id: this.nextNoticeId++, kind, text, at: new Date().toISOString() };
    this.update({ notices: [...this.snapshot.notices.slice(-19), notice] });
  }

  private emitMessages(): void {
    const all = [...this.byKey.values()];
    const sequenced = all.filter((m) => m.sequenceNumber !== undefined).sort((a, b) => a.sequenceNumber! - b.sequenceNumber!);
    const unsent = this.pending.map((id) => this.byKey.get(id)).filter((m): m is LiveMessage => !!m && m.sequenceNumber === undefined);
    const failed = all.filter((m) => m.delivery === "failed" && !this.pending.includes(m.key));
    this.update({ messages: [...sequenced, ...failed, ...unsent] });
  }

  private update(patch: Partial<LiveChatSnapshot> & { state?: ConnectionState }): void {
    this.snapshot = { ...this.snapshot, ...patch };
    for (const listener of [...this.listeners]) listener();
  }
}
