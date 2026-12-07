import type { LiveChatSnapshot } from "../../chat/live/types";
import { ConnectionIndicator } from "../../components/status/ConnectionIndicator";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Button } from "../../components/ui/Button";
import type { Tone } from "../../types/connection";

const WORKFLOW: Record<string, { label: string; tone: Tone }> = {
  virtual: { label: "With the virtual assistant", tone: "info" },
  waiting_human: { label: "Waiting for an agent", tone: "warning" },
  human_active: { label: "With a support agent", tone: "success" },
  resolved: { label: "Resolved", tone: "neutral" },
};

export function conversationStatus(workflowState: string): { label: string; tone: Tone } {
  return WORKFLOW[workflowState] ?? { label: workflowState ? workflowState.replace(/_/g, " ") : "Starting", tone: "neutral" };
}

/** Who and what this conversation is, its live state, and the connection actions. */
export function ConversationHeader({ snapshot, customerName, tenantName, conversationId, onConnect, onDisconnect, onReconnect, onEscalate, onNew }: {
  snapshot: LiveChatSnapshot;
  customerName: string;
  tenantName: string;
  conversationId: string;
  onConnect: () => void;
  onDisconnect: () => void;
  onReconnect: () => void;
  onEscalate: () => void;
  onNew: () => void;
}) {
  const { state, workflowState, agentName, stats, demo } = snapshot;
  const status = conversationStatus(workflowState);
  const agent = agentName || (workflowState === "waiting_human" ? "Waiting for an agent" : "Virtual assistant");
  const live = !["disconnected", "idle", "recovery_failed"].includes(state);
  const escalated = workflowState === "human_active" || workflowState === "waiting_human";
  return (
    <header className="eh-chat__header">
      <div className="eh-chat__identity">
        <dl className="eh-kv eh-chat__facts">
          <dt>Customer</dt>
          <dd>{customerName}</dd>
          <dt>Tenant</dt>
          <dd>{tenantName}</dd>
          <dt>Conversation</dt>
          <dd className="eh-mono" title={conversationId}>{conversationId}</dd>
          <dt>Current agent</dt>
          <dd className="eh-row eh-wrap">
            <span>{agent}</span>
            {workflowState !== "waiting_human" && workflowState !== "resolved" && (
              <StatusBadge tone={workflowState === "human_active" ? "success" : "info"} dot={false}>
                {workflowState === "human_active" ? "Human Agent" : "Virtual Agent"}
              </StatusBadge>
            )}
          </dd>
          <dt>Status</dt>
          <dd><StatusBadge tone={status.tone}>{status.label}</StatusBadge></dd>
          <dt>Connection</dt>
          <dd><ConnectionIndicator state={state} pod={stats.pod} demo={demo} /></dd>
        </dl>
      </div>
      <div className="eh-chat__actions" role="group" aria-label="Conversation actions">
        {live ? (
          <Button size="sm" icon="unplug" onClick={onDisconnect}>Disconnect</Button>
        ) : (
          <Button size="sm" icon="plug" onClick={onConnect}>Connect</Button>
        )}
        <Button size="sm" icon="refresh" onClick={onReconnect}>Reconnect</Button>
        <Button size="sm" variant="primary" icon="headset" onClick={onEscalate} disabled={escalated || !live}>
          {escalated ? "Escalated to a human" : "Escalate to a human"}
        </Button>
        <Button size="sm" variant="ghost" onClick={onNew}>New conversation</Button>
      </div>
    </header>
  );
}
