/**
 * Calls the agent and supervisor sites make through the gateway. Every call needs a staff
 * token; the services check the role (agent or admin) and the tenant.
 */
import { api } from "../../api";
import type { LiveMessage } from "../../chat/live/types";

export interface LastMessage {
  text: string;
  sender_type: string;
  sender_name: string;
  sequence_number: number;
  timestamp: string | null;
}

export interface Conversation {
  id: string;
  tenant_id?: string;
  last_message?: LastMessage | null;
  customer_id: string;
  status: string;
  workflow_state: string; // virtual | waiting_human | human_active | resolved
  assigned_agent_type: string;
  assigned_agent_id: string;
  assigned_agent_name: string;
  summary: string;
  message_count: number;
  started_at: string;
  updated_at: string;
}

export interface QueueEntry {
  conversation_id: string;
  customer_id: string;
  status: string; // waiting | offered | assigned | escalated
  priority: number;
  reason: string;
  intent: string;
  sentiment: number;
  tier: string;
  summary: string;
  handler: string;
  frustrated: boolean;
  offered_to: string | null;
  assigned_to: string | null;
  offered_to_name?: string;
  assigned_to_name?: string;
  enqueued_at: string | null;
  assigned_at: string | null;
  position?: number;
}

export interface QueueView {
  waiting: QueueEntry[];
  offers: QueueEntry[];
  assigned: QueueEntry[];
}

export interface BriefEntry {
  conversation_id: string;
  customer_id: string;
  status: string;
  reason: string;
}

export interface HumanAgent {
  id: string;
  name: string;
  email?: string;
  /** available, busy or unavailable as the agent chose it; offline when not signed in (no heartbeat). */
  status: string;
  chosen_status?: string;
  online_since?: string | null;
  last_heartbeat?: string | null;
  assignment_order?: number;
  active_conversation_id?: string | null;
  enabled?: boolean;
  online?: boolean;
  tenant_id?: string;
  last_active_at?: string | null;
  languages?: string[];
  skills: string[];
  max_concurrent?: number;
  active_conversations?: number;
  current_conversation?: BriefEntry | null;
  pending_offer?: BriefEntry | null;
  handled_count?: number;
  accepted_count?: number;
  rejected_count?: number;
}

export interface VirtualAgentStatus {
  agent_type: string;
  name: string;
  kafka_topic: string;
  consumer_group: string;
  live_workers: number;
  last_heartbeat: number | null;
  online: boolean;
  busy: boolean;
  health: "healthy" | "degraded" | "offline";
  failure_rate: number;
  completed: number;
  failed: number;
  escalations: number;
  active_conversations: number;
  in_flight: number;
  average_response_ms: number | null;
  last_activity: number | null;
}

export interface LiveStatus {
  state?: string;
  owner?: { pod?: string } | null;
}

export interface Note {
  id?: string;
  author: string;
  text: string;
  created_at: string;
}

export interface ConversationContext {
  customer?: { id: string; name: string; tier?: string; email?: string; language?: string } | null;
  orders?: { id: string; status: string; total: number }[];
  summary?: string;
}

export interface Customer {
  id: string;
  name: string;
  tier: string;
}

interface StoredEvent {
  message_id: string;
  event_type: string;
  sequence_number: number;
  timestamp: string;
  payload: { text?: string; sender?: { type?: string; id?: string; name?: string } };
}

const enc = encodeURIComponent;

export const staffApi = {
  conversations: (token: string) => api<Conversation[]>("session/conversations?limit=100", { token }),
  transcript: async (token: string, conversationId: string, viewerId = ""): Promise<LiveMessage[]> => {
    const events = await api<StoredEvent[]>(`session/conversations/${enc(conversationId)}/messages`, { token });
    return events
      .filter((e) => typeof e.payload?.text === "string")
      .map((e) => toMessage(e, viewerId));
  },
  customers: (token: string) => api<Customer[]>("customer/customers", { token }),
  agents: (token: string) => api<HumanAgent[]>("human/agents", { token }),
  me: (token: string) => api<HumanAgent>("human/agents/me", { token }),
  setStatus: (token: string, status: string) => api("human/agents/me/status", { token, method: "PUT", body: { status } }),
  queue: (token: string) => api<QueueView>("human/queue", { token }),
  overview: (token: string) => api<{ entries: QueueEntry[] }>("human/queue/overview", { token }),
  accept: (token: string, id: string) => api(`human/queue/${enc(id)}/accept`, { token, method: "POST" }),
  reject: (token: string, id: string) => api(`human/queue/${enc(id)}/reject`, { token, method: "POST" }),
  resolve: (token: string, id: string) => api(`human/conversations/${enc(id)}/resolve`, { token, method: "POST" }),
  transfer: (token: string, id: string, targetAgentId: string | null) =>
    api(`human/conversations/${enc(id)}/transfer`, { token, body: { target_agent_id: targetAgentId } }),
  reassign: (token: string, id: string, targetAgentId: string) =>
    api(`human/conversations/${enc(id)}/reassign`, { token, body: { target_agent_id: targetAgentId } }),
  takeover: (token: string, id: string, note: string) =>
    api(`human/conversations/${enc(id)}/takeover`, { token, body: { note } }),
  virtualAgents: (token: string) => api<Record<string, { live_workers: number }>>("orchestrator/agents/availability", { token }),
  agentStatus: (token: string) => api<{ agents: VirtualAgentStatus[]; generated_at: number }>("orchestrator/agents/status", { token }),
  liveStatus: (token: string, tenantId: string, id: string) => api<LiveStatus>(`chat/live/${enc(tenantId)}/${enc(id)}/status`, { token }),
  notes: (token: string, id: string) => api<Note[]>(`human/conversations/${enc(id)}/notes`, { token }),
  addNote: (token: string, id: string, text: string) => api<Note>(`human/conversations/${enc(id)}/notes`, { token, body: { text } }),
  context: (token: string, id: string) => api<ConversationContext>(`human/conversations/${enc(id)}/context`, { token }),
  /** Supervisor: a sign-in account (auth-service), then the agent profile (human-agent-service). */
  createAgent: async (token: string, input: { name: string; email: string; password: string; skills: string[]; maxConcurrent?: number }) => {
    const account = await api<{ id: string }>("auth/agents", { token, body: { name: input.name, email: input.email, password: input.password } });
    return api<HumanAgent>("human/agents", {
      token,
      body: { id: account.id, name: input.name, email: input.email, skills: input.skills, max_concurrent: input.maxConcurrent ?? 3 },
    });
  },
  updateAgent: (token: string, id: string, fields: Partial<Pick<HumanAgent, "name" | "email" | "skills" | "enabled" | "max_concurrent">>) =>
    api<HumanAgent>(`human/agents/${enc(id)}`, { token, method: "PATCH", body: fields }),
};

/** Open conversations this agent is holding. Falls back to the one current conversation the list used to show. */
export function agentLoad(agent: HumanAgent, assignedCount = 0): number {
  if (typeof agent.active_conversations === "number") return agent.active_conversations;
  if (agent.current_conversation) return 1;
  return assignedCount;
}

export function agentLimit(agent: HumanAgent | undefined): number {
  const value = agent?.max_concurrent;
  return typeof value === "number" && value > 0 ? value : 1;
}

/** True when the agent cannot take another conversation. An offer occupies a slot as well. */
export function agentFull(agent: HumanAgent | undefined, assignedCount = 0): boolean {
  if (!agent) return assignedCount > 0;
  const offer = agent.pending_offer ? 1 : 0;
  return agentLoad(agent, assignedCount) + offer >= agentLimit(agent);
}

export interface ConversationTarget {
  tenantId: string;
  conversationId: string;
  ownerId?: string | null;
  offeredTo?: string | null;
}

/**
 * Who may be handed this conversation. Same rule for the agent workspace and the supervisor
 * reassign list: enabled, online, Available, this tenant, and still under max_concurrent.
 * The current owner and anyone already offered this conversation are not targets.
 */
export function canReceiveConversation(agent: HumanAgent, target: ConversationTarget): boolean {
  if (agent.enabled === false || agent.online === false || agent.status !== "available") return false;
  if (agent.tenant_id && agent.tenant_id !== target.tenantId) return false;
  if (agentFull(agent)) return false;
  if (target.ownerId && agent.id === target.ownerId) return false;
  if (agent.current_conversation?.conversation_id === target.conversationId) return false;
  if (target.offeredTo && agent.id === target.offeredTo) return false;
  if (agent.pending_offer?.conversation_id === target.conversationId) return false;
  return true;
}

function toMessage(e: StoredEvent, viewerId: string): LiveMessage {
  const sender = e.payload.sender ?? {};
  const own = !!viewerId && sender.id === viewerId;
  return {
    key: e.message_id,
    messageId: e.message_id,
    sequenceNumber: e.sequence_number,
    text: e.payload.text ?? "",
    senderId: sender.id ?? "",
    senderType: sender.type ?? "system",
    senderName: sender.name ?? "",
    timestamp: e.timestamp,
    own,
    replayed: false,
    acknowledged: true,
  };
}

/** "order_tracking" -> "Order tracking". */
export function humanize(value: string): string {
  const text = value.replace(/[_:]+/g, " ").trim();
  return text ? text[0].toUpperCase() + text.slice(1) : "";
}

export const WORKFLOW_LABEL: Record<string, string> = {
  virtual: "With a virtual agent",
  waiting_human: "Waiting for a human agent",
  human_active: "With a human agent",
  resolved: "Resolved",
};

/** Unavailable is the agent's choice; Offline means they are not signed in (no heartbeat). */
export const AGENT_STATUS_LABEL: Record<string, string> = { available: "Available", busy: "Busy", unavailable: "Unavailable", offline: "Offline" };

export function sentimentLabel(sentiment: number | undefined, frustrated?: boolean): { label: string; tone: "danger" | "warning" | "success" | "neutral" } {
  if (frustrated || (sentiment ?? 0) <= -0.5) return { label: "Frustrated", tone: "danger" };
  if ((sentiment ?? 0) < -0.1) return { label: "Negative", tone: "warning" };
  if ((sentiment ?? 0) > 0.2) return { label: "Positive", tone: "success" };
  return { label: "Neutral", tone: "neutral" };
}

export function waitedSeconds(iso: string | null | undefined): number {
  if (!iso) return 0;
  const seconds = Math.round((Date.now() - new Date(iso).getTime()) / 1000);
  return Number.isNaN(seconds) ? 0 : Math.max(0, seconds);
}

export function duration(seconds: number): string {
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
  return `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m`;
}

export function relativeTime(iso: string | null | undefined): string {
  if (!iso) return "";
  const seconds = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
  if (Number.isNaN(seconds)) return "";
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.round(seconds / 60)}m ago`;
  return `${Math.round(seconds / 3600)}h ago`;
}
