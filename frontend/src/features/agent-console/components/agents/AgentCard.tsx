import { formatAgo, formatCount, formatResponseTime, healthLabel, sourceMark, statusLabel } from "../../format";
import type { VirtualAgent } from "../../types";
import { StatusBadge } from "../../../../components/status/StatusBadge";
import { Button } from "../../../../components/ui/Button";
import { Card } from "../../../../components/ui/Card";

function toneFor(agent: VirtualAgent): "success" | "warning" | "danger" | "neutral" {
  if (agent.health === "unhealthy" || agent.status === "offline") return "danger";
  if (agent.status === "busy" || agent.health === "degraded") return "warning";
  if (agent.status === "available") return "success";
  return "neutral";
}

/** One virtual agent: identity, workload, Kafka topic, replicas and health. */
export function AgentCard({ agent, selected, markSamples, onSelect }: {
  agent: VirtualAgent;
  selected: boolean;
  /** When some fields are live, sample fields say so on the card. */
  markSamples: boolean;
  onSelect: (id: VirtualAgent["id"]) => void;
}) {
  const sample = (source: VirtualAgent["statusSource"]) => (markSamples && source === "sample" ? " (sample)" : "");
  return (
    <Card
      as="article"
      id={`agent-${agent.id}`}
      className={`eh-agent-card ${selected ? "eh-agent-card--selected" : ""}`}
      data-selected={selected ? "true" : "false"}
      title={agent.name}
      subtitle={agent.description}
      actions={selected ? <StatusBadge tone="info">Selected</StatusBadge> : undefined}
    >
      <dl className="eh-kv">
        <dt>Current status</dt>
        <dd><StatusBadge tone={toneFor(agent)}>{statusLabel(agent.status)}</StatusBadge>{sample(agent.statusSource)}</dd>
        <dt>Active conversations</dt>
        <dd>{agent.activeConversations}{markSamples ? " (sample)" : ""}</dd>
        <dt>Messages processed</dt>
        <dd>{formatCount(agent.messagesProcessed)}{markSamples ? " (sample)" : ""}</dd>
        <dt>Average response time</dt>
        <dd>{formatResponseTime(agent.averageResponseMs)}{markSamples ? " (sample)" : ""}</dd>
        <dt>Kafka topic</dt>
        <dd className="eh-mono">{agent.topic}</dd>
        <dt>Worker replicas</dt>
        <dd>{agent.replicas} {sourceMark(agent.replicasSource)}</dd>
        <dt>Health status</dt>
        <dd><StatusBadge tone={agent.health === "healthy" ? "success" : agent.health === "degraded" ? "warning" : "danger"}>{healthLabel(agent.health)}</StatusBadge>{sample(agent.healthSource)}</dd>
        <dt>Last activity</dt>
        <dd><time dateTime={agent.lastActivity}>{formatAgo(agent.lastActivity)}</time>{markSamples ? " (sample)" : ""}</dd>
      </dl>
      <div className="eh-row" style={{ marginTop: "var(--eh-space-4)" }}>
        <Button size="sm" variant={selected ? "primary" : "secondary"} aria-pressed={selected} onClick={() => onSelect(agent.id)}>
          Select {agent.name}
        </Button>
      </div>
    </Card>
  );
}
