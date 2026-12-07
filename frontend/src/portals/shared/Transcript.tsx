import { LoadingState } from "../../components/common/States";
import { Alert } from "../../components/ui/Alert";
import { MessageList } from "../../features/customer-chat/MessageList";
import { staffApi } from "./staffApi";
import { usePolling } from "./usePolling";

/**
 * A conversation as stored by EngageHub, refreshed every two seconds: what the supervisor
 * watches. Read-only; virtual-agent replies carry the agent's name (for example "Order
 * Tracking Assistant").
 */
export function Transcript({ token, conversationId, intervalMs = 2000 }: { token: string; conversationId: string; intervalMs?: number }) {
  const transcript = usePolling(() => staffApi.transcript(token, conversationId), intervalMs, [token, conversationId]);
  if (transcript.loading && !transcript.data) return <LoadingState label="Loading the conversation…" lines={3} />;
  return (
    <div className="eh-portal-transcript">
      {transcript.error && <Alert tone="warning">Could not refresh the conversation: {transcript.error}</Alert>}
      <MessageList messages={transcript.data ?? []} demo={false} typing={null} emptyText="Nothing has been said in this conversation yet." />
    </div>
  );
}
