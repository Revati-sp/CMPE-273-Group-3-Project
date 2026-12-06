import { type FormEvent, useState } from "react";
import { sentenceCase } from "../../format";
import { customerLabel } from "../../services/humanAgentApi";
import type { ConversationDetail, HumanAgentProfile, InternalNote, QueueEntry } from "../../types";
import { EmptyState } from "../../../../components/common/States";
import { StatusBadge } from "../../../../components/status/StatusBadge";
import { Alert } from "../../../../components/ui/Alert";
import { Button } from "../../../../components/ui/Button";
import { Card } from "../../../../components/ui/Card";
import { SelectField } from "../../../../components/ui/Field";
import { Modal } from "../../../../components/ui/Modal";
import { SlaTimer } from "./SlaTimer";

function money(value: number): string {
  return new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(value);
}

/** The open conversation: handoff, history, orders, SLA and the agent's actions. */
export function ConversationWorkspace({ entry, detail, notes, tenantName, colleagues, pending, detailError, onAccept, onReject, onResolve, onTransfer, onAddNote }: {
  entry: QueueEntry | null;
  detail: ConversationDetail | null;
  notes: InternalNote[];
  tenantName: string;
  colleagues: HumanAgentProfile[];
  pending: boolean;
  detailError: string;
  onAccept: (entry: QueueEntry) => void;
  onReject: (entry: QueueEntry) => void;
  onResolve: (entry: QueueEntry) => void;
  onTransfer: (entry: QueueEntry, targetAgentId: string | null) => void;
  onAddNote: (entry: QueueEntry, text: string) => Promise<boolean>;
}) {
  const [draft, setDraft] = useState("");
  const [transferOpen, setTransferOpen] = useState(false);
  const [target, setTarget] = useState("virtual");

  if (!entry) {
    return (
      <Card id="conversation-workspace" title="Conversation workspace">
        <EmptyState icon="headset" title="Select a conversation">The escalation queue and your active conversations are on the left.</EmptyState>
      </Card>
    );
  }

  const name = detail?.customerName || customerLabel(entry);
  const summary = detail?.summary || entry.summary;
  const assigned = entry.status === "assigned" || entry.status === "escalated";
  const offered = entry.status === "offered";
  const products = detail?.products ?? [];

  async function submitNote(event: FormEvent) {
    event.preventDefault();
    const text = draft.trim();
    if (!text || !entry) return;
    const saved = await onAddNote(entry, text);
    if (saved) setDraft("");
  }

  return (
      <Card
        id="conversation-workspace"
        title="Conversation workspace"
      subtitle={name}
      actions={assigned ? <StatusBadge tone="success">Accepted</StatusBadge> : offered ? <StatusBadge tone="warning">Offered to you</StatusBadge> : <StatusBadge>{sentenceCase(entry.status)}</StatusBadge>}
    >
      <div className="eh-stack">
        <Alert tone="info" title="Handoff summary">{summary}</Alert>
        {detailError && <Alert tone="danger" title="Context unavailable">{detailError}</Alert>}
        <dl className="eh-kv">
          <dt>Customer name</dt>
          <dd>{name}</dd>
          <dt>Tenant name</dt>
          <dd>{tenantName}</dd>
          <dt>Conversation ID</dt>
          <dd className="eh-mono">{entry.conversation_id}</dd>
          <dt>Escalation reason</dt>
          <dd>{sentenceCase(entry.reason)}</dd>
          <dt>Sentiment</dt>
          <dd>{entry.frustrated || entry.sentiment <= -0.5 ? "Frustrated" : "Not frustrated"} ({entry.sentiment.toFixed(2)})</dd>
          <dt>SLA timer</dt>
          <dd><SlaTimer enqueuedAt={entry.enqueued_at} priority={entry.priority} /></dd>
          {entry.estimated_wait_seconds !== undefined && (
            <>
              <dt>Estimated wait</dt>
              <dd>{Math.max(1, Math.round(entry.estimated_wait_seconds / 60))} min from the queue</dd>
            </>
          )}
        </dl>
        <section className="eh-stack-sm" aria-label="Recent message history">
          <h3 className="eh-section-label">Recent message history</h3>
          {detail && detail.messages.length > 0 ? (
            <ol className="eh-transcript">
              {detail.messages.map((message) => (
                <li key={message.id}>
                  <span className="eh-transcript__sender">{message.sender}</span>
                  <span>{message.text}</span>
                </li>
              ))}
            </ol>
          ) : (
            <p className="eh-muted eh-small">No messages loaded for this conversation.</p>
          )}
        </section>
        <section className="eh-stack-sm" aria-label="Product and order information">
          <h3 className="eh-section-label">Product and order information</h3>
          {detail && detail.orders.length > 0 ? (
            <ul className="eh-plain-list">
              {detail.orders.map((order) => (
                <li key={order.id}>
                  <strong className="eh-mono">{order.id}</strong> {sentenceCase(order.status)} · {money(order.total)}
                  {order.payment_status ? ` · ${sentenceCase(order.payment_status)}` : ""}
                  {order.estimated_delivery ? ` · delivery ${order.estimated_delivery}` : " · delivery date unconfirmed"}
                </li>
              ))}
            </ul>
          ) : <p className="eh-muted eh-small">No orders loaded.</p>}
          {products.length > 0 && (
            <ul className="eh-plain-list">
              {products.map((product) => <li key={`${product.name}-${product.detail}`}><strong>{product.name}</strong> <span className="eh-muted">{product.detail}</span></li>)}
            </ul>
          )}
        </section>
        <section className="eh-stack-sm" aria-label="Internal notes">
          <h3 className="eh-section-label">Internal notes</h3>
          {notes.length === 0 && <p className="eh-muted eh-small">No internal notes yet. Notes stay with the agent team.</p>}
          <ul className="eh-plain-list">
            {notes.map((note) => <li key={note.id}><span className="eh-muted">{note.author}:</span> {note.text}</li>)}
          </ul>
          <form className="eh-stack-sm" onSubmit={submitNote}>
            <label className="eh-field" htmlFor={`note-${entry.conversation_id}`}>
              Internal note
              <textarea id={`note-${entry.conversation_id}`} className="eh-textarea" rows={3} value={draft} onChange={(event) => setDraft(event.target.value)} placeholder="Visible to agents only" />
            </label>
            <div><Button type="submit" size="sm" disabled={!draft.trim() || pending}>Add internal note</Button></div>
          </form>
        </section>
        <div className="eh-row">
          {offered && <Button variant="primary" disabled={pending} onClick={() => onAccept(entry)}>Accept conversation</Button>}
          {offered && <Button variant="danger" disabled={pending} onClick={() => onReject(entry)}>Reject conversation</Button>}
          {!assigned && !offered && entry.status === "waiting" && <Button variant="primary" disabled={pending} onClick={() => onAccept(entry)}>Accept conversation</Button>}
          {assigned && <Button variant="secondary" disabled={pending} onClick={() => { setTarget("virtual"); setTransferOpen(true); }}>Transfer conversation</Button>}
          {assigned && <Button variant="primary" disabled={pending} onClick={() => onResolve(entry)}>Resolve conversation</Button>}
        </div>
      </div>
      <Modal
        open={transferOpen}
        title="Transfer conversation"
        onClose={() => setTransferOpen(false)}
        footer={
          <>
            <Button variant="secondary" onClick={() => setTransferOpen(false)}>Cancel</Button>
            <Button variant="primary" disabled={pending} onClick={() => { onTransfer(entry, target === "virtual" ? null : target); setTransferOpen(false); }}>Confirm transfer</Button>
          </>
        }
      >
        <SelectField label="Transfer to" value={target} onChange={(event) => setTarget(event.target.value)}>
          <option value="virtual">Virtual agents</option>
          {colleagues.map((agent) => <option key={agent.id} value={agent.id}>{agent.name}</option>)}
        </SelectField>
      </Modal>
    </Card>
  );
}
