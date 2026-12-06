import type { LiveChatSnapshot } from "../../chat/live/types";
import { Alert } from "../../components/ui/Alert";
import { Button } from "../../components/ui/Button";

/**
 * What the connection is doing, in words, with the one action that helps. Shown for every
 * state except a healthy "Connected".
 */
export function RecoveryBanner({ snapshot, onReconnect, onConnect }: { snapshot: LiveChatSnapshot; onReconnect: () => void; onConnect: () => void }) {
  const { state, stats, error } = snapshot;
  const counts = `${stats.lastReplayCount} message${stats.lastReplayCount === 1 ? "" : "s"} replayed · ${stats.duplicatesPrevented} duplicate${stats.duplicatesPrevented === 1 ? "" : "s"} prevented`;
  switch (state) {
    case "connecting":
      return <Alert tone="info" title="Connecting">Opening a live connection to Chat Service…</Alert>;
    case "reconnecting":
      return (
        <Alert tone="warning" title="Connection lost: reconnecting" actions={<Button size="sm" onClick={onReconnect}>Reconnect now</Button>}>
          Attempt {stats.reconnectAttempt}. Messages you send now are kept and sent when the connection is back.
        </Alert>
      );
    case "recovering":
      return (
        <Alert tone="warning" title="Recovering session">
          {error?.code === "ownership_busy"
            ? "The Chat Service pod that held your session stopped responding. Waiting for its lease to expire so another pod can claim it."
            : "A Chat Service pod is claiming your session and checking where you left off."}
        </Alert>
      );
    case "replaying":
      return <Alert tone="info" title="Replay in progress">Sending the messages you missed after #{stats.contiguousSequence}, in order…</Alert>;
    case "recovered":
      return (
        <Alert tone="success" title="Session recovered">
          Resumed on {stats.pod}
          {stats.previousPod ? ` (was ${stats.previousPod})` : ""}. {counts}.
        </Alert>
      );
    case "recovery_failed":
      return (
        <Alert tone="danger" title="Recovery failed" actions={<Button size="sm" variant="primary" icon="refresh" onClick={onReconnect}>Try again</Button>}>
          {error?.message ?? "The session could not be recovered automatically."} Nothing you sent is lost: delivered messages are stored, and
          unsent ones will be resent.
        </Alert>
      );
    case "disconnected":
      return (
        <Alert tone={error ? "danger" : "info"} title={error ? "Disconnected" : "You are disconnected"} actions={!error || error.retryable ? <Button size="sm" icon="plug" onClick={onConnect}>Connect</Button> : undefined}>
          {error ? error.message : "Connect again to continue; you will get everything you missed."}
        </Alert>
      );
    default:
      return null;
  }
}
