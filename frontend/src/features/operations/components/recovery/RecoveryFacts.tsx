import { Card } from "../../../../components/ui/Card";
import type { LiveSessionView, RecoveryFacts } from "../../types";

const FACTS: { key: keyof RecoveryFacts; label: string }[] = [
  { key: "oldPodId", label: "Old pod ID" },
  { key: "newPodId", label: "New pod ID" },
  { key: "conversationId", label: "Conversation ID" },
  { key: "tenantId", label: "Tenant ID" },
  { key: "sessionVersion", label: "Session version" },
  { key: "lastAcknowledged", label: "Last acknowledged sequence number" },
  { key: "currentSequence", label: "Current sequence number" },
  { key: "replayCount", label: "Replay count" },
  { key: "duplicateCount", label: "Duplicate count" },
  { key: "recoveryDuration", label: "Recovery duration" },
  { key: "owner", label: "Current owner" },
  { key: "leaseStatus", label: "Lease status" },
  { key: "connectionStatus", label: "Connection status" },
];

/** Technical facts for the in-browser handover. These change only when a demo button is pressed. */
export function RecoveryFactsPanel({ facts }: { facts: RecoveryFacts }) {
  return (
    <Card title="Session facts" subtitle="Updated by the simulation buttons" id="recovery-facts">
      <dl className="eh-kv">
        {FACTS.map((fact) => (
          <span key={fact.key} className="eh-kv-pair">
            <dt>{fact.label}</dt>
            <dd className={fact.key.endsWith("PodId") || fact.key === "owner" || fact.key === "conversationId" ? "eh-mono" : undefined}>{facts[fact.key]}</dd>
          </span>
        ))}
      </dl>
    </Card>
  );
}

/** Owner, lease and cursor actually returned by Chat Service. Independent of the simulation. */
export function LiveSessionCard({ live }: { live: LiveSessionView }) {
  return (
    <Card title="Live session from Chat Service" subtitle="This card does not change when the simulation buttons are pressed" id="live-session">
      <dl className="eh-kv">
        <dt>Conversation ID</dt>
        <dd className="eh-mono">{live.conversationId}</dd>
        <dt>Tenant ID</dt>
        <dd>{live.tenantId}</dd>
        <dt>Served by</dt>
        <dd className="eh-mono">{live.servedBy}</dd>
        <dt>Current owner</dt>
        <dd className="eh-mono">{live.ownerPod}</dd>
        <dt>Previous pod</dt>
        <dd className="eh-mono">{live.previousPod}</dd>
        <dt>Session version</dt>
        <dd>{live.generation}</dd>
        <dt>Lease status</dt>
        <dd>{live.leaseStatus}</dd>
        <dt>Last acknowledged sequence number</dt>
        <dd>{live.lastAcknowledged}</dd>
        <dt>Head sequence</dt>
        <dd>{live.headSequence}</dd>
        <dt>Replay store events</dt>
        <dd>{live.replayEvents}</dd>
        <dt>Redis</dt>
        <dd>{live.redis}</dd>
        <dt>Recorded handovers</dt>
        <dd>{live.handoverCount}</dd>
      </dl>
    </Card>
  );
}
