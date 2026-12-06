/**
 * Human-agent console API.
 *
 * Live calls go to human-agent-service through the gateway (/api/human/...).
 * When that service cannot be reached, the page keeps a labelled demo queue.
 */
import { ApiError, api } from "../../../api";
import type { ConversationDetail, HumanAgentProfile, HumanBoard, HumanStatus, InternalNote, OrderInfo, QueueEntry, TranscriptLine } from "../types";
import { demoHumanBoard } from "./demoHuman";

interface QueuePayload {
  waiting?: QueueEntry[];
  offers?: QueueEntry[];
  assigned?: QueueEntry[];
}

interface RawMessage {
  message_id?: string;
  event_id?: string;
  sequence_number?: number;
  text?: string;
  sender_name?: string;
  sender_type?: string;
  payload?: { text?: string; sender?: { type?: string; name?: string } };
}

interface RawContext {
  summary?: string;
  conversation?: { summary?: string };
  customer?: { name?: string; tier?: string; language?: string } | null;
  messages?: RawMessage[];
  orders?: OrderInfo[];
}

const DEMO_FALLBACK = "Demo Mode. The human-agent service is not reachable, so this queue is sample data. Actions update this page only.";

export function customerLabel(entry: QueueEntry): string {
  return entry.customerName || entry.customer_id;
}

export function normalizeContext(raw: RawContext, entry: QueueEntry): ConversationDetail {
  const messages: TranscriptLine[] = (raw.messages ?? []).map((message, index) => {
    const sender = message.payload?.sender;
    return {
      id: message.message_id || message.event_id || `line-${message.sequence_number ?? index}`,
      sender: sender?.name || message.sender_name || "Unknown",
      senderType: sender?.type || message.sender_type || "system",
      text: message.payload?.text || message.text || "",
    };
  }).filter((line) => line.text);
  const orders = raw.orders ?? [];
  const products = orders.flatMap((order) => (order.items ?? []).map((item) => ({
    name: item.name,
    detail: `${order.id} · quantity ${item.qty}`,
  })));
  return {
    customerName: raw.customer?.name || customerLabel(entry),
    tier: raw.customer?.tier || entry.tier,
    language: raw.customer?.language || entry.language,
    summary: raw.summary || raw.conversation?.summary || entry.summary,
    messages,
    orders,
    products,
  };
}

export async function loadHumanBoard(demo: boolean, token: string, tenantId: string): Promise<HumanBoard> {
  if (demo) return demoHumanBoard(tenantId);
  try {
    const [me, queue, agents] = await Promise.all([
      api<HumanAgentProfile>("human/agents/me", { token }),
      api<QueuePayload>("human/queue", { token }),
      api<HumanAgentProfile[]>("human/agents", { token }),
    ]);
    return {
      mode: "live",
      detail: "Connected to the human-agent service. Accept, reject, transfer, resolve, notes and availability are sent to that service.",
      me,
      colleagues: agents.filter((agent) => agent.id !== me.id),
      waiting: queue.waiting ?? [],
      offers: queue.offers ?? [],
      assigned: queue.assigned ?? [],
      resolved: [],
      details: {},
      notes: {},
    };
  } catch (error) {
    if (error instanceof ApiError && (error.status === 401 || error.status === 403)) throw error;
    const board = demoHumanBoard(tenantId);
    return { ...board, detail: DEMO_FALLBACK };
  }
}

export async function loadConversationBundle(token: string, entry: QueueEntry): Promise<{ detail: ConversationDetail; notes: InternalNote[] }> {
  const [context, notes] = await Promise.all([
    api<RawContext>(`human/conversations/${entry.conversation_id}/context`, { token }),
    api<InternalNote[]>(`human/conversations/${entry.conversation_id}/notes`, { token }),
  ]);
  return { detail: normalizeContext(context, entry), notes };
}

export function acceptConversation(token: string, conversationId: string) {
  return api<QueueEntry>(`human/queue/${conversationId}/accept`, { token, method: "POST" });
}

export function rejectConversation(token: string, conversationId: string) {
  return api<QueueEntry>(`human/queue/${conversationId}/reject`, { token, method: "POST" });
}

export function transferConversation(token: string, conversationId: string, targetAgentId: string | null) {
  return api<QueueEntry>(`human/conversations/${conversationId}/transfer`, { token, body: { target_agent_id: targetAgentId } });
}

export function resolveConversation(token: string, conversationId: string) {
  return api<QueueEntry>(`human/conversations/${conversationId}/resolve`, { token, method: "POST" });
}

export function createNote(token: string, conversationId: string, text: string) {
  return api<InternalNote>(`human/conversations/${conversationId}/notes`, { token, body: { text } });
}

export function setAvailability(token: string, status: HumanStatus) {
  return api<{ id: string; status: HumanStatus }>("human/agents/me/status", { token, method: "PUT", body: { status } });
}

export async function reloadQueue(token: string): Promise<Pick<HumanBoard, "waiting" | "offers" | "assigned">> {
  const queue = await api<QueuePayload>("human/queue", { token });
  return { waiting: queue.waiting ?? [], offers: queue.offers ?? [], assigned: queue.assigned ?? [] };
}
