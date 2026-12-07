import { type FormEvent, useEffect, useMemo, useState } from "react";
import type { Session } from "../../api";
import { useAuth } from "../../auth/AuthContext";
import { EmptyState, ErrorState, LoadingState } from "../../components/common/States";
import { ConnectionIndicator } from "../../components/status/ConnectionIndicator";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Alert } from "../../components/ui/Alert";
import { Button } from "../../components/ui/Button";
import { Card } from "../../components/ui/Card";
import { SelectField } from "../../components/ui/Field";
import { useToast } from "../../components/ui/Toast";
import { Composer } from "../../features/customer-chat/Composer";
import { MessageList } from "../../features/customer-chat/MessageList";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import { useLiveChat } from "../../hooks/useLiveChat";
import {
  AGENT_STATUS_LABEL,
  agentFull,
  agentLimit,
  agentLoad,
  canReceiveConversation,
  duration,
  humanize,
  type HumanAgent,
  type QueueEntry,
  relativeTime,
  sentimentLabel,
  staffApi,
  waitedSeconds,
} from "../shared/staffApi";
import { usePolling } from "../shared/usePolling";

const STATUSES = [
  { value: "available", label: "Set Available", tone: "success" },
  { value: "busy", label: "Set Busy", tone: "warning" },
  { value: "unavailable", label: "Set Unavailable", tone: "neutral" },
] as const;

const STATUS_TONE: Record<string, "success" | "warning" | "neutral"> = { available: "success", busy: "warning", unavailable: "neutral", offline: "neutral" };

/**
 * The human agent's dashboard (/human-agent/dashboard). Conversations are offered by the
 * human-agent service; accepting one starts the live chat and makes the agent Busy, and
 * resolving or transferring it makes them Available again.
 */
export function AgentSite() {
  useDocumentTitle("Human agent dashboard");
  const { session } = useAuth();
  const { notify } = useToast();
  const token = session?.token ?? "";
  const [selected, setSelected] = useState("");
  const [busy, setBusy] = useState("");

  const me = usePolling(() => staffApi.me(token), 5000, [token]);
  const queue = usePolling(() => staffApi.queue(token), 2000, [token]);
  const customers = usePolling(() => staffApi.customers(token), 60_000, [token]);
  const agents = usePolling(() => staffApi.agents(token), 5000, [token]);
  const names = useMemo(() => new Map((customers.data ?? []).map((c) => [c.id, c.name])), [customers.data]);
  const customerName = (id: string) => names.get(id) ?? id;

  const assigned = useMemo(() => queue.data?.assigned ?? [], [queue.data]);
  const offers = queue.data?.offers ?? [];
  const waiting = queue.data?.waiting ?? [];
  const active = assigned.find((e) => e.conversation_id === selected);
  const self = (agents.data ?? []).find((a) => a.id === session?.user.id);
  const limit = agentLimit(self);
  const load = self ? agentLoad(self, assigned.length) : assigned.length;
  const full = agentFull(self, assigned.length);

  useEffect(() => {
    if (!active && assigned.length > 0) setSelected(assigned[0].conversation_id);
  }, [active, assigned]);

  async function act(label: string, run: () => Promise<unknown>, done?: string) {
    setBusy(label);
    try {
      await run();
      if (done) notify({ title: done, tone: "success" });
    } catch (e) {
      notify({ title: "That did not work", description: (e as Error).message, tone: "danger" });
    } finally {
      setBusy("");
      queue.refresh();
      me.refresh();
      agents.refresh();
    }
  }

  if (!session) return null;
  if (me.error && !me.data) return <ErrorState title="The human-agent service is not reachable" onRetry={me.refresh}>{me.error}</ErrorState>;

  const status = me.data?.status ?? "unavailable";
  const disabled = me.data?.enabled === false;

  return (
    <div className="eh-agent">
      <aside className="eh-agent__side eh-stack" aria-label="Your status and queue">
        <Card
          title={me.data?.name ?? session.user.name}
          subtitle="Your status"
          actions={<StatusBadge tone={STATUS_TONE[status] ?? "neutral"}>{AGENT_STATUS_LABEL[status] ?? status}</StatusBadge>}
        >
          {disabled && <Alert tone="danger">A supervisor has disabled your account. You will not be offered conversations.</Alert>}
          <div className="eh-agent__status-buttons" role="group" aria-label="Set your status">
            {STATUSES.map((s) => {
              const blocked = s.value === "available" && (full || disabled);
              return (
                <Button key={s.value} size="sm" variant={status === s.value ? "primary" : "secondary"} aria-pressed={status === s.value}
                  disabled={blocked} title={blocked ? "Resolve or transfer a conversation before becoming Available" : undefined}
                  loading={busy === `status:${s.value}`} onClick={() => act(`status:${s.value}`, () => staffApi.setStatus(token, s.value))}>
                  {s.label}
                </Button>
              );
            })}
          </div>
          <p className="eh-small eh-muted">
            {full
              ? limit === 1
                ? "You are Busy while you have a conversation. Resolve or transfer it to become Available."
                : `You are at capacity (${load} of ${limit}). Resolve or transfer a conversation to take another.`
              : load > 0
                ? `You are handling ${load} of ${limit} conversations and can take another.`
                : status === "available"
                  ? "You will be offered the next customer waiting for a human."
                  : "Set yourself Available to be offered conversations."}
          </p>
        </Card>

        <Card title={`Assigned to you (${offers.length})`} subtitle="Accept to start the live chat">
          {offers.length === 0 ? (
            <p className="eh-muted eh-small">{status === "available" ? "No conversation is waiting for you." : "No offers while you are not Available."}</p>
          ) : (
            <ul className="eh-agent__list">
              {offers.map((entry) => (
                <li key={entry.conversation_id} className="eh-agent__item eh-agent__item--offer">
                  <div className="eh-row">
                    <Button size="sm" variant="primary" loading={busy === `accept:${entry.conversation_id}`}
                      onClick={() => act(`accept:${entry.conversation_id}`, async () => { await staffApi.accept(token, entry.conversation_id); setSelected(entry.conversation_id); }, "Conversation accepted.")}>
                      Accept
                    </Button>
                    <Button size="sm" variant="ghost" loading={busy === `reject:${entry.conversation_id}`}
                      onClick={() => act(`reject:${entry.conversation_id}`, () => staffApi.reject(token, entry.conversation_id), "Conversation returned to the queue")}>
                      Reject
                    </Button>
                  </div>
                  <EntrySummary entry={entry} name={customerName(entry.customer_id)} />
                </li>
              ))}
            </ul>
          )}
        </Card>

        <Card title={`My conversations (${assigned.length})`}>
          {assigned.length === 0 ? (
            <p className="eh-muted eh-small">Accepted conversations appear here.</p>
          ) : (
            <ul className="eh-agent__list" aria-label="My conversations">
              {assigned.map((entry) => (
                <li key={entry.conversation_id}>
                  <button type="button" aria-current={entry.conversation_id === selected ? "true" : undefined}
                    className={`eh-agent__item eh-agent__pick${entry.conversation_id === selected ? " is-selected" : ""}`} onClick={() => setSelected(entry.conversation_id)}>
                    <EntrySummary entry={entry} name={customerName(entry.customer_id)} compact />
                  </button>
                </li>
              ))}
            </ul>
          )}
        </Card>

        <Card title={`Waiting queue (${waiting.length})`} subtitle="Customers waiting for a human agent, in order">
          {waiting.length === 0 ? (
            <p className="eh-muted eh-small">The queue is empty.</p>
          ) : (
            <ol className="eh-agent__queue">
              {waiting.map((entry) => (
                <li key={entry.conversation_id}>
                  <span className="eh-queue-pos" aria-label={`Position ${entry.position}`}>{entry.position}</span>
                  <span className="eh-stack-sm">
                    <strong>{customerName(entry.customer_id)}</strong>
                    <span className="eh-muted eh-small">{humanize(entry.reason.split(":")[0])} · waiting {duration(waitedSeconds(entry.enqueued_at))}</span>
                  </span>
                </li>
              ))}
            </ol>
          )}
        </Card>
        {queue.error && <Alert tone="warning">Queue not refreshed: {queue.error}</Alert>}
      </aside>

      <section className="eh-agent__main" aria-label="Conversation">
        {queue.loading && !queue.data ? (
          <LoadingState label="Loading your queue…" lines={4} />
        ) : active ? (
          <AgentConversation
            key={active.conversation_id}
            session={session}
            entry={active}
            customerName={customerName(active.customer_id)}
            agents={(agents.data ?? []).filter((a) => a.id !== session.user.id)}
            busy={busy}
            onResolve={() => act("resolve", () => staffApi.resolve(token, active.conversation_id), "Conversation resolved. You are Available again.")}
            onTransfer={(target) => act("transfer", () => staffApi.transfer(token, active.conversation_id, target), target ? "Conversation transferred" : "Handed back to the virtual agents")}
          />
        ) : (
          <Card>
            <EmptyState icon="headset" title="No conversation open">
              When a conversation is assigned to you, accept it on the left. You will see the customer, the handoff summary and the whole history,
              and chat with them live here.
            </EmptyState>
          </Card>
        )}
      </section>
    </div>
  );
}

function EntrySummary({ entry, name, compact = false }: { entry: QueueEntry; name: string; compact?: boolean }) {
  const sentiment = sentimentLabel(entry.sentiment, entry.frustrated);
  return (
    <div className="eh-stack-sm">
      <div className="eh-row eh-wrap">
        <strong>{name}</strong>
        {entry.tier === "vip" && <StatusBadge tone="warning" dot={false}>VIP</StatusBadge>}
        <StatusBadge tone={sentiment.tone} dot={false}>{sentiment.label}</StatusBadge>
      </div>
      <span className="eh-small">Reason: {humanize(entry.reason.split(":")[0]) || "Unspecified"}</span>
      {!compact && entry.summary && <p className="eh-small eh-agent__summary">{entry.summary}</p>}
      <span className="eh-muted eh-small">{relativeTime(entry.assigned_at ?? entry.enqueued_at)}</span>
    </div>
  );
}

function AgentConversation({ session, entry, customerName, agents, busy, onResolve, onTransfer }: {
  session: Session;
  entry: QueueEntry;
  customerName: string;
  agents: HumanAgent[];
  busy: string;
  onResolve: () => void;
  onTransfer: (targetAgentId: string | null) => void;
}) {
  const { user } = session;
  const token = session.token;
  const [target, setTarget] = useState("");
  const { snapshot, client } = useLiveChat({
    mode: "live",
    endpoint: "agent",
    tenantId: user.tenant_id,
    conversationId: entry.conversation_id,
    token,
    senderId: user.id,
    senderName: user.name,
    loadHistory: true,
  });
  const context = usePolling(() => staffApi.context(token, entry.conversation_id), 60_000, [token, entry.conversation_id]);
  const resolved = snapshot.workflowState === "resolved";
  const free = agents.filter((a) => canReceiveConversation(a, {
    tenantId: user.tenant_id,
    conversationId: entry.conversation_id,
    ownerId: user.id,
    offeredTo: entry.offered_to,
  }));
  const sentiment = sentimentLabel(entry.sentiment, entry.frustrated);
  const customer = context.data?.customer;

  return (
    <div className="eh-agent__workspace">
      <div className="eh-stack">
        <Card
          title={customerName}
          subtitle={<>Conversation <code>{entry.conversation_id.slice(0, 8)}</code></>}
          actions={<ConnectionIndicator state={snapshot.state} pod={snapshot.stats.pod} compact />}
        >
          <dl className="eh-kv">
            <dt>Escalation reason</dt>
            <dd>{humanize(entry.reason.split(":")[0]) || "Unspecified"}</dd>
            <dt>Sentiment</dt>
            <dd><StatusBadge tone={sentiment.tone}>{sentiment.label}</StatusBadge></dd>
            <dt>Topic</dt>
            <dd>{humanize(entry.intent)}</dd>
            <dt>Last virtual agent</dt>
            <dd>{humanize(entry.handler) || "—"}</dd>
          </dl>
          {entry.summary && <Alert tone="info" title="Handoff summary">{entry.summary}</Alert>}
        </Card>
        <section className="eh-card eh-chat eh-agent__chat" aria-label={`Live chat with ${customerName}`}>
          <MessageList messages={snapshot.messages} demo={false} typing={snapshot.typing} emptyText="Loading the conversation history…" />
          <div className="eh-chat__footer">
            <Composer
              onSend={(text) => client.send(text)}
              onTyping={(typing) => client.setTyping(typing)}
              disabled={resolved}
              disabledReason="This conversation is resolved."
            />
          </div>
        </section>
        <Card title="Transfer or resolve">
          <div className="eh-row eh-wrap eh-agent__actions">
            <Button variant="primary" icon="check" loading={busy === "resolve"} disabled={resolved} onClick={onResolve}>Resolve</Button>
            <SelectField label="Transfer to" value={target} onChange={(e) => setTarget(e.target.value)}>
              <option value="">Choose…</option>
              <option value="virtual">Back to the virtual agents</option>
              {free.map((a) => <option key={a.id} value={a.id}>{a.name} (Available)</option>)}
            </SelectField>
            <Button variant="secondary" disabled={!target || resolved} loading={busy === "transfer"} onClick={() => onTransfer(target === "virtual" ? null : target)}>Transfer</Button>
          </div>
          {free.length === 0 && <p className="eh-small eh-muted">No other human agent is Available right now.</p>}
        </Card>
      </div>
      <aside className="eh-stack" aria-label="Customer details and notes">
        <Card title="Customer details">
          {context.loading && !context.data ? (
            <LoadingState label="Loading the customer…" />
          ) : customer ? (
            <dl className="eh-kv">
              <dt>Name</dt>
              <dd>{customer.name}</dd>
              <dt>Tier</dt>
              <dd>{customer.tier === "vip" ? <StatusBadge tone="warning" dot={false}>VIP</StatusBadge> : humanize(customer.tier ?? "standard")}</dd>
              {customer.email && (<><dt>Email</dt><dd>{customer.email}</dd></>)}
              <dt>Orders</dt>
              <dd>{(context.data?.orders ?? []).map((o) => `${o.id} (${humanize(o.status)})`).join(", ") || "None"}</dd>
            </dl>
          ) : (
            <p className="eh-muted eh-small">No customer profile was found.</p>
          )}
        </Card>
        <Notes token={token} conversationId={entry.conversation_id} />
      </aside>
    </div>
  );
}

/** Internal notes: visible to agents and supervisors of this tenant, never to the customer. */
function Notes({ token, conversationId }: { token: string; conversationId: string }) {
  const notes = usePolling(() => staffApi.notes(token, conversationId), 10_000, [token, conversationId]);
  const [text, setText] = useState("");
  const [saving, setSaving] = useState(false);
  const { notify } = useToast();

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (!text.trim()) return;
    setSaving(true);
    try {
      await staffApi.addNote(token, conversationId, text.trim());
      setText("");
      notes.refresh();
    } catch (e) {
      notify({ title: "Note not saved", description: (e as Error).message, tone: "danger" });
    } finally {
      setSaving(false);
    }
  }

  return (
    <Card title="Internal notes" subtitle="Not shown to the customer">
      <ul className="eh-notes">
        {(notes.data ?? []).length === 0 && <li className="eh-muted eh-small">No notes yet.</li>}
        {(notes.data ?? []).map((note, index) => (
          <li key={note.id ?? index}>
            <p>{note.text}</p>
            <span className="eh-muted eh-small">{note.author} · {relativeTime(note.created_at)}</span>
          </li>
        ))}
      </ul>
      <form className="eh-stack-sm" onSubmit={submit}>
        <label className="eh-field">
          Add a note
          <textarea className="eh-input eh-notes__input" rows={3} value={text} maxLength={5000} onChange={(e) => setText(e.target.value)} />
        </label>
        <Button type="submit" size="sm" loading={saving} disabled={!text.trim()}>Save note</Button>
      </form>
    </Card>
  );
}
