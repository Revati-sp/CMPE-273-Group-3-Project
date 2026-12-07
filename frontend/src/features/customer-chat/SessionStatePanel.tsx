import type { LiveChatSnapshot } from "../../chat/live/types";
import { ConnectionIndicator } from "../../components/status/ConnectionIndicator";
import { Card } from "../../components/ui/Card";

const NOTICE_TONE = { replay: "info", duplicate: "info", recovered: "success", handover: "warning", warning: "warning", error: "danger", info: "neutral", transfer: "warning", agent: "success" } as const;

/** Where the session stands: owner pod, version, cursor, replay and duplicate counts. */
export function SessionStatePanel({ snapshot }: { snapshot: LiveChatSnapshot }) {
  const { stats, state, demo, notices } = snapshot;
  return (
    <Card title="Session state" subtitle={demo ? "From the in-browser demo server" : "From Chat Service"} id="session-state">
      <dl className="eh-kv">
        <dt>Connection</dt>
        <dd><ConnectionIndicator state={state} compact /></dd>
        <dt>Chat Service pod</dt>
        <dd className="eh-mono">{stats.pod || "—"}</dd>
        {stats.previousPod && (
          <>
            <dt>Previous pod</dt>
            <dd className="eh-mono">{stats.previousPod}</dd>
          </>
        )}
        <dt>Session version</dt>
        <dd title="Owner generation: increases each time a pod claims the session">{stats.sessionVersion ?? "—"}</dd>
        <dt>Last acknowledged</dt>
        <dd>#{stats.lastAcknowledgedSequence}</dd>
        <dt>Held in order through</dt>
        <dd>#{stats.contiguousSequence}</dd>
        <dt>Messages replayed</dt>
        <dd>{stats.lastReplayCount} last time · {stats.totalReplayed} total</dd>
        <dt>Duplicates prevented</dt>
        <dd>
          {stats.duplicatesPrevented}
          {stats.serverDuplicates > 0 && <span className="eh-muted"> ({stats.serverDuplicates} by the server)</span>}
        </dd>
        <dt>Reconnects</dt>
        <dd>{stats.reconnects}</dd>
      </dl>
      {notices.length > 0 && (
        <div className="eh-stack-sm" style={{ marginTop: 16 }}>
          <h3 className="eh-small" style={{ fontWeight: 700 }}>Recent activity</h3>
          <ul className="eh-activity">
            {notices.slice(-5).reverse().map((notice) => (
              <li key={notice.id} className={`eh-activity__item eh-activity__item--${NOTICE_TONE[notice.kind]}`}>{notice.text}</li>
            ))}
          </ul>
        </div>
      )}
    </Card>
  );
}
