import { sentenceCase } from "../../format";
import { customerLabel } from "../../services/humanAgentApi";
import type { QueueEntry } from "../../types";
import { EmptyState } from "../../../../components/common/States";
import { StatusBadge } from "../../../../components/status/StatusBadge";
import { Button } from "../../../../components/ui/Button";

function sentimentLabel(entry: QueueEntry): string {
  if (entry.frustrated || entry.sentiment <= -0.5) return "Frustrated";
  if (entry.sentiment < 0) return "Uneasy";
  if (entry.sentiment > 0.25) return "Positive";
  return "Neutral";
}

export function QueueList({ entries, selectedId, kind, pending, onOpen, onAccept, onReject }: {
  entries: QueueEntry[];
  selectedId: string | null;
  kind: "offer" | "waiting" | "assigned" | "resolved";
  pending: boolean;
  onOpen: (entry: QueueEntry) => void;
  onAccept?: (entry: QueueEntry) => void;
  onReject?: (entry: QueueEntry) => void;
}) {
  if (entries.length === 0) {
    const copy = {
      offer: ["No offers", "New escalations offered to you show up here."],
      waiting: ["Queue is clear", "Conversations waiting for any agent show up here."],
      assigned: ["No active conversations", "Accept an offer to start one."],
      resolved: ["Nothing resolved yet", "Resolved conversations stay here for this visit."],
    }[kind];
    return <EmptyState icon="inbox" title={copy[0]}>{copy[1]}</EmptyState>;
  }
  return (
    <ul className="eh-queue">
      {entries.map((entry) => {
        const name = customerLabel(entry);
        const selected = entry.conversation_id === selectedId;
        return (
          <li key={entry.conversation_id} className={`eh-queue-item ${selected ? "eh-queue-item--selected" : ""}`}>
            <div className="eh-row">
              <strong>{name}</strong>
              {entry.tier === "vip" && <StatusBadge tone="info" dot={false}>VIP</StatusBadge>}
              <StatusBadge tone={entry.frustrated || entry.sentiment <= -0.5 ? "danger" : "neutral"}>{sentimentLabel(entry)}</StatusBadge>
              <span className="eh-spacer" />
              <span className="eh-small eh-muted">priority {entry.priority}</span>
            </div>
            <p className="eh-small">{entry.summary}</p>
            <p className="eh-small eh-muted">{sentenceCase(entry.reason)} · {sentenceCase(entry.intent)} · <span className="eh-mono">{entry.conversation_id}</span></p>
            <div className="eh-row">
              <Button size="sm" variant="secondary" onClick={() => onOpen(entry)}>Open conversation with {name}</Button>
              {onAccept && <Button size="sm" variant="primary" disabled={pending} onClick={() => onAccept(entry)}>Accept conversation with {name}</Button>}
              {onReject && <Button size="sm" variant="danger" disabled={pending} onClick={() => onReject(entry)}>Reject conversation with {name}</Button>}
            </div>
          </li>
        );
      })}
    </ul>
  );
}
