import { useMemo, useState } from "react";
import { useAuth } from "../../auth/AuthContext";
import { EmptyState, ErrorState, LoadingState } from "../../components/common/States";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Alert } from "../../components/ui/Alert";
import { Button } from "../../components/ui/Button";
import { Card } from "../../components/ui/Card";
import { SelectField, TextField } from "../../components/ui/Field";
import { useToast } from "../../components/ui/Toast";
import type { Tone } from "../../types/connection";
import { Transcript } from "../shared/Transcript";
import {
  AGENT_STATUS_LABEL,
  canReceiveConversation,
  type Conversation,
  duration,
  type HumanAgent,
  humanize,
  type LiveStatus,
  type QueueEntry,
  sentimentLabel,
  staffApi,
  waitedSeconds,
} from "../shared/staffApi";
import { usePolling } from "../shared/usePolling";
import { KpiStrip, TabHeading, useCustomerNames } from "./shared";

/** A customer waiting longer than this for a human is flagged. */
export const LONG_WAIT_SECONDS = 120;
const LIVE_STATUS_LIMIT = 20;
/** A handoff should reach the queue within seconds; after this long without an entry it was lost. */
const LOST_HANDOFF_SECONDS = 60;

export interface Row {
  conversation: Conversation;
  entry?: QueueEntry;
  live?: LiveStatus;
  status: { label: string; tone: Tone; group: string };
  agent: string;
  agentType: "Virtual Agent" | "Human Agent" | "—";
  position?: number;
  waitSeconds?: number;
}

/**
 * One status per conversation, from three sources: the session service (workflow and last
 * message), the human queue (offers, positions) and the Chat Service live session (reconnect
 * and recovery).
 */
export function deriveStatus(c: Conversation, entry: QueueEntry | undefined, live: LiveStatus | undefined): Row["status"] {
  const liveState = live?.state ?? "";
  if (c.workflow_state === "resolved" || c.status === "resolved") return { label: "Resolved", tone: "neutral", group: "resolved" };
  if (liveState === "recovery_failed") return { label: "Failed", tone: "danger", group: "problem" };
  if (liveState === "handover_started") return { label: "Recovering", tone: "warning", group: "problem" };
  if (liveState === "reconnecting") return { label: "Reconnecting", tone: "warning", group: "problem" };
  if (c.workflow_state === "human_active" || entry?.status === "assigned" || entry?.status === "escalated") {
    const name = entry?.assigned_to_name || c.assigned_agent_name;
    return { label: name ? `Assigned to ${name.split(" ")[0]} · Active` : "Active with a human", tone: "success", group: "human" };
  }
  if (entry?.status === "offered") return { label: `Waiting for ${entry.offered_to_name?.split(" ")[0] ?? "an agent"} to accept`, tone: "warning", group: "waiting" };
  if (c.workflow_state === "waiting_human" && !entry && waitedSeconds(c.updated_at) > LOST_HANDOFF_SECONDS) {
    // Handed over by the virtual agents but never queued (for example, the handoff event was
    // dead-lettered): nobody will pick it up, so say so.
    return { label: "Failed: not in the human queue", tone: "danger", group: "problem" };
  }
  if (c.workflow_state === "waiting_human" || entry?.status === "waiting") return { label: "Waiting for human agent", tone: "warning", group: "waiting" };
  if (c.last_message?.sender_type === "customer") return { label: "Waiting for virtual agent", tone: "info", group: "virtual" };
  return { label: "Being handled by virtual agent", tone: "info", group: "virtual" };
}

const FILTERS = [
  { id: "all", label: "All" },
  { id: "waiting", label: "Waiting for a human" },
  { id: "virtual", label: "With virtual agents" },
  { id: "human", label: "With human agents" },
  { id: "problem", label: "Reconnecting / failed" },
  { id: "resolved", label: "Resolved" },
] as const;

/** Tab 3: every customer conversation and the human queue. */
export function ConversationsTab() {
  const { session, tenant } = useAuth();
  const token = session?.token ?? "";
  const tenantId = session?.user.tenant_id ?? "";
  const { notify } = useToast();
  const name = useCustomerNames(token);
  const conversations = usePolling(() => staffApi.conversations(token), 2500, [token]);
  const overview = usePolling(() => staffApi.overview(token), 2500, [token]);
  const agents = usePolling(() => staffApi.agents(token), 3000, [token]);
  const vaStatus = usePolling(() => staffApi.agentStatus(token), 5000, [token]);
  const openIds = (conversations.data ?? []).filter((c) => c.workflow_state !== "resolved").slice(0, LIVE_STATUS_LIMIT).map((c) => c.id);
  const live = usePolling(
    async () => {
      const pairs = await Promise.all(openIds.map(async (id) => [id, await staffApi.liveStatus(token, tenantId, id).catch(() => undefined)] as const));
      return Object.fromEntries(pairs) as Record<string, LiveStatus | undefined>;
    },
    5000,
    [token, tenantId, openIds.join(",")],
  );
  const [filter, setFilter] = useState<(typeof FILTERS)[number]["id"]>("all");
  const [selected, setSelected] = useState("");
  const [note, setNote] = useState("");
  const [target, setTarget] = useState("");
  const [working, setWorking] = useState(false);

  const entries = useMemo(() => new Map((overview.data?.entries ?? []).map((e) => [e.conversation_id, e])), [overview.data]);
  const waitingPositions = useMemo(() => {
    const waiting = (overview.data?.entries ?? []).filter((e) => e.status === "waiting");
    return new Map(waiting.map((e, i) => [e.conversation_id, i + 1]));
  }, [overview.data]);

  const rows: Row[] = (conversations.data ?? []).map((c) => {
    const entry = entries.get(c.id);
    const status = deriveStatus(c, entry, live.data?.[c.id]);
    const human = status.group === "human";
    const waiting = status.group === "waiting";
    return {
      conversation: c,
      entry,
      live: live.data?.[c.id],
      status,
      agent: human
        ? entry?.assigned_to_name || c.assigned_agent_name || "Human agent"
        : waiting || status.group === "problem"
          ? "—"
          : status.group === "resolved"
            ? c.assigned_agent_name || "—"
            : c.last_message?.sender_type === "virtual_agent" ? c.last_message.sender_name : "Virtual assistant",
      agentType: human ? "Human Agent" : waiting || status.group === "resolved" ? "—" : "Virtual Agent",
      position: waitingPositions.get(c.id),
      waitSeconds: entry && (waiting || entry.status === "offered") ? waitedSeconds(entry.enqueued_at) : undefined,
    };
  });
  const shown = filter === "all" ? rows : rows.filter((r) => r.status.group === filter);
  const current = rows.find((r) => r.conversation.id === selected);

  // Headline answers for the supervisor.
  const waitingRows = rows.filter((r) => r.status.group === "waiting");
  const longest = Math.max(0, ...waitingRows.map((r) => r.waitSeconds ?? 0));
  const tooLong = waitingRows.filter((r) => (r.waitSeconds ?? 0) > LONG_WAIT_SECONDS).length;
  const humans = (agents.data ?? []).filter((a) => a.enabled !== false);
  const failingVa = (vaStatus.data?.agents ?? []).filter((a) => a.health !== "healthy");
  const escalations = (vaStatus.data?.agents ?? []).reduce((n, a) => n + a.escalations, 0);
  const humanKpis = humans.slice(0, 4).map((a: HumanAgent) => ({
    label: `${a.name.split(" ")[0]} is`,
    value: AGENT_STATUS_LABEL[a.status] ?? a.status,
    tone: (a.status === "busy" ? "warning" : a.status === "available" ? "success" : "neutral") as Tone,
  }));

  async function transfer(row: Row) {
    setWorking(true);
    try {
      await staffApi.takeover(token, row.conversation.id, note.trim());
      setNote("");
      notify({ title: "Transfer requested", description: "The customer is told, and the conversation joins the human queue.", tone: "success" });
      conversations.refresh();
      overview.refresh();
    } catch (e) {
      notify({ title: "Could not transfer", description: (e as Error).message, tone: "danger" });
    } finally {
      setWorking(false);
    }
  }

  async function reassign(row: Row) {
    setWorking(true);
    try {
      await staffApi.reassign(token, row.conversation.id, target);
      setTarget("");
      notify({ title: "Conversation reassigned", tone: "success" });
      overview.refresh();
      agents.refresh();
    } catch (e) {
      notify({ title: "Could not reassign", description: (e as Error).message, tone: "danger" });
    } finally {
      setWorking(false);
    }
  }

  return (
    <div className="eh-stack">
      <TabHeading title="Customer Queue / Conversations" text="Every customer conversation, the human queue, and who is handling what. Updates every few seconds." />
      <KpiStrip
        label="Queue summary"
        items={[
          { label: "Customers waiting", value: waitingRows.length, tone: waitingRows.length ? "warning" : "success" },
          { label: "Human queue", value: waitingRows.length ? "Not empty" : "Empty", tone: waitingRows.length ? "warning" : "success" },
          ...humanKpis,
          { label: "Longest wait", value: waitingRows.length ? duration(longest) : "—", hint: tooLong ? `${tooLong} waiting over ${LONG_WAIT_SECONDS / 60} min` : undefined, tone: tooLong ? "danger" : "neutral" },
          { label: "Virtual agents failing", value: failingVa.length, hint: failingVa.map((a) => a.name).join(", ") || undefined, tone: failingVa.length ? "danger" : "success" },
          { label: "Escalations", value: escalations, tone: escalations ? "info" : "neutral" },
        ]}
      />
      {tooLong > 0 && <Alert tone="danger" title="Customers are waiting too long">{tooLong} customer(s) have waited more than {LONG_WAIT_SECONDS / 60} minutes for a human agent.</Alert>}

      <div className="eh-chips" role="group" aria-label="Filter conversations">
        {FILTERS.map((f) => (
          <button key={f.id} type="button" className={`eh-chip${filter === f.id ? " is-active" : ""}`} aria-pressed={filter === f.id} onClick={() => setFilter(f.id)}>
            {f.label} <span className="eh-chip__count">{f.id === "all" ? rows.length : rows.filter((r) => r.status.group === f.id).length}</span>
          </button>
        ))}
      </div>

      {conversations.loading && !conversations.data ? (
        <LoadingState label="Loading conversations…" lines={5} />
      ) : conversations.error && !conversations.data ? (
        <ErrorState title="Could not load conversations" onRetry={conversations.refresh}>{conversations.error}</ErrorState>
      ) : shown.length === 0 ? (
        <EmptyState icon="chat" title="No conversations here">Conversations appear when a customer starts chatting on the customer site.</EmptyState>
      ) : (
        <div className="eh-table-wrap eh-queue-table">
          <table className="eh-table">
            <caption className="eh-visually-hidden">Customer conversations</caption>
            <thead>
              <tr>
                <th scope="col">Customer</th>
                <th scope="col">Status</th>
                <th scope="col">Current agent</th>
                <th scope="col">Queue</th>
                <th scope="col">Last message</th>
                <th scope="col">Escalation</th>
                <th scope="col">Sentiment</th>
                <th scope="col"><span className="eh-visually-hidden">Actions</span></th>
              </tr>
            </thead>
            <tbody>
              {shown.map((row) => {
                const c = row.conversation;
                const sentiment = row.entry ? sentimentLabel(row.entry.sentiment, row.entry.frustrated) : null;
                return (
                  <tr key={c.id} className={c.id === selected ? "is-selected" : undefined}>
                    <td>
                      <strong>{name(c.customer_id)}</strong>
                      <div className="eh-small eh-muted">{tenant?.name ?? c.tenant_id ?? tenantId} · <code title={c.id}>{c.id.slice(0, 8)}</code></div>
                    </td>
                    <td><StatusBadge tone={row.status.tone}>{row.status.label}</StatusBadge></td>
                    <td>
                      {row.agent}
                      {row.agentType !== "—" && <div className="eh-small eh-muted">{row.agentType}</div>}
                    </td>
                    <td>
                      {row.position ? <span className="eh-queue-pos" title="Position in the human queue">{row.position}</span> : "—"}
                      {row.waitSeconds !== undefined && (
                        <div className={`eh-small ${row.waitSeconds > LONG_WAIT_SECONDS ? "eh-text-danger" : "eh-muted"}`}>waiting {duration(row.waitSeconds)}</div>
                      )}
                    </td>
                    <td className="eh-queue-table__message">
                      {c.last_message ? (
                        <>
                          <span className="eh-small eh-muted">{c.last_message.sender_name || humanize(c.last_message.sender_type)}:</span> {c.last_message.text}
                        </>
                      ) : "—"}
                    </td>
                    <td>{row.entry ? humanize(row.entry.reason.split(":")[0]) || "—" : "—"}</td>
                    <td>{sentiment ? <StatusBadge tone={sentiment.tone} dot={false}>{sentiment.label}</StatusBadge> : "—"}</td>
                    <td><Button size="sm" variant="ghost" onClick={() => setSelected(c.id)} aria-label={`View conversation with ${name(c.customer_id)}`}>View</Button></td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}

      {current && (
        <Card
          title={`Conversation with ${name(current.conversation.customer_id)}`}
          subtitle={<><StatusBadge tone={current.status.tone}>{current.status.label}</StatusBadge> <code>{current.conversation.id}</code></>}
          actions={<Button size="sm" variant="ghost" icon="close" onClick={() => setSelected("")}>Close</Button>}
        >
          <div className="eh-stack">
            {(current.entry?.summary || current.conversation.summary) && (
              <Alert tone="info" title="Handoff summary">{current.entry?.summary || current.conversation.summary}</Alert>
            )}
            {current.status.group === "virtual" && (
              <div className="eh-transfer">
                <TextField label="Note for the human agent (optional)" value={note} maxLength={1000} onChange={(e) => setNote(e.target.value)} />
                <Button variant="primary" icon="headset" loading={working} onClick={() => transfer(current)}>Transfer to a human agent</Button>
              </div>
            )}
            {current.status.group === "human" && (
              <div className="eh-transfer">
                <SelectField label="Reassign to" value={target} onChange={(e) => setTarget(e.target.value)}>
                  <option value="">Choose an Available agent…</option>
                  {(agents.data ?? [])
                    .filter((a) => canReceiveConversation(a, {
                      tenantId,
                      conversationId: current.conversation.id,
                      ownerId: current.entry?.assigned_to || current.conversation.assigned_agent_id,
                      offeredTo: current.entry?.offered_to,
                    }))
                    .map((a) => <option key={a.id} value={a.id}>{a.name}</option>)}
                </SelectField>
                <Button variant="secondary" disabled={!target} loading={working} onClick={() => reassign(current)}>Reassign</Button>
              </div>
            )}
            <Transcript key={current.conversation.id} token={token} conversationId={current.conversation.id} />
          </div>
        </Card>
      )}
    </div>
  );
}
