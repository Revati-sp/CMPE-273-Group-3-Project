/**
 * Live session facts for the recovery page.
 *
 * GET /api/session/conversations lists conversations this account can see.
 * GET /api/chat/live/{tenant}/{conversation}/status is the recovery snapshot
 * (owner, lease, cursor, Redis, handover history). Nothing in this module
 * stops a pod.
 */
import { ApiError, api } from "../../../api";
import type { LiveSessionView, RecoveryContext } from "../types";

const DEMO_DETAIL = "Demo Mode. Simulation Mode. No backend was called. Kubernetes was not asked to stop a pod. Pod IDs, sequence numbers and the event log are a sample handover.";
const SIMULATED_DETAIL = "Demo Mode. Simulation Mode. Chat session status was not reachable, so the facts in the walkthrough are a sample. Kubernetes was not asked to stop a pod.";
const LIVE_DETAIL = "Simulation Mode. The buttons only advance this browser walkthrough. Kubernetes was not asked to stop a pod. The live session card is the only data read from Chat Service.";
const EMPTY_DETAIL = "Simulation Mode. The session service returned no open conversation, so there is no live owner to show. Kubernetes was not asked to stop a pod. The walkthrough uses sample pod IDs.";

interface ConversationRow {
  id?: string;
  tenant_id?: string;
  status?: string;
}

interface StatusBody {
  conversation_id?: string;
  tenant_id?: string;
  served_by?: string;
  redis_available?: boolean;
  owner?: {
    pod?: string;
    generation?: number;
    lease_live?: boolean;
    previous_pod?: string;
  };
  cursor?: { last_acknowledged_sequence?: number };
  head_sequence?: number;
  replay_store?: { events?: number };
  handover_history?: unknown[];
}

async function read<T>(path: string, token: string): Promise<{ status: number; body: T | null }> {
  try {
    return { status: 200, body: await api<T>(path, { token }) };
  } catch (error) {
    if (error instanceof ApiError) return { status: error.status, body: null };
    return { status: 0, body: null };
  }
}

function viewFrom(status: StatusBody, fallbackId: string, fallbackTenant: string): LiveSessionView {
  const owner = status.owner;
  return {
    conversationId: status.conversation_id || fallbackId,
    tenantId: status.tenant_id || fallbackTenant,
    servedBy: status.served_by || "—",
    ownerPod: owner?.pod || "No live owner",
    previousPod: owner?.previous_pod || "—",
    generation: owner?.generation == null ? "—" : String(owner.generation),
    leaseStatus: owner ? (owner.lease_live ? "Active" : "Expired") : "No lease",
    lastAcknowledged: status.cursor?.last_acknowledged_sequence == null ? "—" : String(status.cursor.last_acknowledged_sequence),
    headSequence: status.head_sequence == null ? "—" : String(status.head_sequence),
    replayEvents: status.replay_store?.events == null ? "—" : String(status.replay_store.events),
    redis: status.redis_available == null ? "—" : status.redis_available ? "Available" : "Unavailable",
    handoverCount: String(status.handover_history?.length ?? 0),
  };
}

export async function loadRecoveryContext(demo: boolean, token: string): Promise<RecoveryContext> {
  if (demo) return { mode: "demo", detail: DEMO_DETAIL, live: null };
  const conversations = await read<ConversationRow[]>("session/conversations?limit=20", token);
  if (conversations.status === 401 || conversations.status === 403) {
    throw new ApiError(conversations.status, "This account cannot read session recovery status.");
  }
  if (conversations.status !== 200 || !Array.isArray(conversations.body)) {
    return { mode: "simulated", detail: SIMULATED_DETAIL, live: null };
  }
  const open = conversations.body.find((row) => row?.id && !["resolved", "closed"].includes(String(row.status ?? "open")));
  if (!open?.id || !open.tenant_id) {
    return { mode: "live", detail: EMPTY_DETAIL, live: null };
  }
  const status = await read<StatusBody>(`chat/live/${open.tenant_id}/${open.id}/status`, token);
  if (status.status === 401 || status.status === 403) {
    throw new ApiError(status.status, "This account cannot read session recovery status.");
  }
  if (status.status !== 200 || !status.body) {
    return { mode: "simulated", detail: SIMULATED_DETAIL, live: null };
  }
  return { mode: "live", detail: LIVE_DETAIL, live: viewFrom(status.body, open.id, open.tenant_id) };
}
