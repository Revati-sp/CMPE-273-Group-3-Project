import { useAuth } from "../../auth/AuthContext";
import { ErrorState, LoadingState } from "../../components/common/States";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Alert } from "../../components/ui/Alert";
import { type VirtualAgentStatus, staffApi } from "../shared/staffApi";
import { usePolling } from "../shared/usePolling";
import { epochAgo, KpiStrip, TabHeading } from "./shared";

const HEALTH_TONE = { healthy: "success", degraded: "warning", offline: "danger" } as const;

/**
 * Tab 1: the eight virtual agents. Everything here is live backend data: worker heartbeats
 * and replica counts from Redis, and this tenant's counters recorded by the workers
 * (GET /api/orchestrator/agents/status). Nothing is simulated.
 */
export function VirtualAgentsTab() {
  const { session } = useAuth();
  const token = session?.token ?? "";
  const status = usePolling(() => staffApi.agentStatus(token), 3000, [token]);
  const agents = status.data?.agents ?? [];

  const online = agents.filter((a) => a.online).length;
  const failing = agents.filter((a) => a.health !== "healthy");
  const sum = (key: "active_conversations" | "completed" | "failed" | "escalations") => agents.reduce((n, a) => n + a[key], 0);

  return (
    <div className="eh-stack">
      <TabHeading
        title="Virtual Agents"
        text="The eight virtual agents, their Kafka workers and what they have done for this business. Updates every few seconds."
      />
      {status.loading && !status.data ? (
        <LoadingState label="Loading the virtual agents…" lines={4} />
      ) : status.error && !status.data ? (
        <ErrorState title="The agent orchestrator is not reachable" onRetry={status.refresh}>{status.error}</ErrorState>
      ) : (
        <>
          <KpiStrip
            label="Virtual agent summary"
            items={[
              { label: "Agents online", value: `${online} of ${agents.length}`, tone: online === agents.length ? "success" : "warning" },
              { label: "Needing attention", value: failing.length, hint: failing.map((a) => a.name).join(", ") || "All healthy", tone: failing.length ? "danger" : "success" },
              { label: "Active conversations", value: sum("active_conversations"), tone: "info" },
              { label: "Replies sent", value: sum("completed"), tone: "info" },
              { label: "Escalations to humans", value: sum("escalations"), tone: sum("escalations") ? "warning" : "neutral" },
              { label: "Failed messages", value: sum("failed"), tone: sum("failed") ? "danger" : "neutral" },
            ]}
          />
          {status.error && <Alert tone="warning">Not refreshed: {status.error}</Alert>}
          <p className="eh-small eh-muted">
            Live data: worker heartbeats and replicas come from Redis; counts are recorded by the workers for this business. Active means the agent
            replied in the conversation within the last 15 minutes.
          </p>
          <ul className="eh-va-grid" aria-label="Virtual agents">
            {agents.map((agent) => <VirtualAgentCard key={agent.agent_type} agent={agent} />)}
          </ul>
        </>
      )}
    </div>
  );
}

function VirtualAgentCard({ agent }: { agent: VirtualAgentStatus }) {
  return (
    <li className={`eh-va-card eh-va-card--${agent.health}`} aria-label={`${agent.name} virtual agent`}>
      <div className="eh-va-card__head">
        <div>
          <h2 className="eh-va-card__name">{agent.name}</h2>
          <code className="eh-small">{agent.agent_type}</code>
        </div>
        <StatusBadge tone={HEALTH_TONE[agent.health]}>{agent.health === "healthy" ? "Healthy" : agent.health === "degraded" ? "Degraded" : "Offline"}</StatusBadge>
      </div>
      <div className="eh-row eh-wrap">
        <StatusBadge tone={agent.online ? "success" : "danger"}>{agent.online ? "Online" : "Offline"}</StatusBadge>
        {agent.online && <StatusBadge tone={agent.busy ? "warning" : "success"} dot={false}>{agent.busy ? "Busy" : "Available"}</StatusBadge>}
      </div>
      <dl className="eh-va-card__stats">
        <div><dt>Active conversations</dt><dd>{agent.active_conversations}</dd></div>
        <div><dt>Replies sent</dt><dd>{agent.completed}</dd></div>
        <div><dt>Failed messages</dt><dd>{agent.failed}</dd></div>
        <div><dt>Escalations</dt><dd>{agent.escalations}</dd></div>
        <div><dt>Avg response</dt><dd>{agent.average_response_ms === null ? "—" : `${agent.average_response_ms} ms`}</dd></div>
        <div><dt>Worker replicas</dt><dd>{agent.live_workers}</dd></div>
      </dl>
      <dl className="eh-kv eh-va-card__meta">
        <dt>Kafka topic</dt>
        <dd><code>{agent.kafka_topic}</code></dd>
        <dt>Consumer group</dt>
        <dd><code>{agent.consumer_group}</code></dd>
        <dt>Last heartbeat</dt>
        <dd>{epochAgo(agent.last_heartbeat)}</dd>
        <dt>Last activity</dt>
        <dd>{epochAgo(agent.last_activity)}</dd>
      </dl>
    </li>
  );
}
