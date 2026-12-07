import { type ReactNode, useEffect, useRef, useState } from "react";
import type { Session } from "../../api";
import { useAuth } from "../../auth/AuthContext";
import type { SessionStatus, SocketFactory } from "../../chat/live/types";
import { ErrorState, LoadingState } from "../../components/common/States";
import { PageHeader } from "../../components/layout/PageHeader";
import { Alert } from "../../components/ui/Alert";
import { Button } from "../../components/ui/Button";
import { useToast } from "../../components/ui/Toast";
import { usePublishConnection } from "../../context/ConnectionStatus";
import { useLiveChat } from "../../hooks/useLiveChat";
import { Composer } from "./Composer";
import { ContextPanel } from "./ContextPanel";
import { ConversationHeader } from "./ConversationHeader";
import { DemoControls } from "./DemoControls";
import { MessageList } from "./MessageList";
import { QuickPhrases } from "./QuickPhrases";
import { RecoveryBanner } from "./RecoveryBanner";
import { SessionStatePanel } from "./SessionStatePanel";
import { useConversation } from "./useConversation";
import "./chat.css";

const ESCALATION_PHRASE = "I want to speak to a human.";

/** Test seam: lets tests run the live client against fake sockets. */
export interface ChatTransport {
  socketFactory?: SocketFactory;
  fetchStatus?: () => Promise<SessionStatus | null>;
}

/**
 * Customer chat over the live-chat WebSocket. Against the real backend it uses
 * /ws/customer/{tenant}/{conversation}; in demo mode (or when the user chooses it because the
 * backend is unreachable) the in-browser demo server stands in, and the page says so.
 */
/** ``header`` replaces the default page header (the customer portal passes its own). */
export function CustomerChatPage({ transport, header }: { transport?: ChatTransport; header?: ReactNode }) {
  const title = header === undefined ? <PageHeader /> : header;
  const { session, demo, tenant } = useAuth();
  const [chatDemo, setChatDemo] = useState(false);
  const mode = demo || chatDemo ? "demo" : "live";
  const allowed = mode === "demo" || session?.user.role === "customer";
  const conversation = useConversation(session, mode, allowed);

  if (!session) return null;
  if (!allowed) {
    return (
      <>
        {title}
        <Alert tone="info" title="Customer chat is for customer accounts">
          You are signed in as {session.user.role === "agent" ? "a support agent" : "an administrator"}. Sign in as a customer, or explore it in demo
          mode. <Button size="sm" onClick={() => setChatDemo(true)}>Open in demo mode</Button>
        </Alert>
      </>
    );
  }
  return (
    <>
      {title}
      {conversation.status === "loading" && <LoadingState label="Starting your conversation…" lines={3} />}
      {conversation.status === "error" && (
        <ErrorState title="Could not start a conversation" onRetry={conversation.retry}>
          {conversation.error}{" "}
          <Button size="sm" variant="ghost" onClick={() => setChatDemo(true)}>Use demo mode instead</Button>
        </ErrorState>
      )}
      {conversation.status === "ready" && (
        <ChatWorkspace
          key={`${mode}:${conversation.conversationId}`}
          session={session}
          tenantName={tenant?.name ?? session.user.tenant_id}
          conversationId={conversation.conversationId}
          resumed={conversation.resumed}
          mode={mode}
          transport={transport}
          onNew={conversation.startNew}
          onUseDemo={() => setChatDemo(true)}
          onLeaveDemo={!demo && chatDemo ? () => setChatDemo(false) : undefined}
        />
      )}
    </>
  );
}

function ChatWorkspace({ session, tenantName, conversationId, resumed, mode, transport, onNew, onUseDemo, onLeaveDemo }: {
  session: Session;
  tenantName: string;
  conversationId: string;
  resumed: boolean;
  mode: "live" | "demo";
  transport?: ChatTransport;
  onNew: () => void;
  onUseDemo: () => void;
  onLeaveDemo?: () => void;
}) {
  const { user } = session;
  const { snapshot, client, demoServer } = useLiveChat({
    mode,
    tenantId: user.tenant_id,
    conversationId,
    token: session.token,
    senderId: user.id,
    senderName: user.name,
    loadHistory: resumed,
    socketFactory: transport?.socketFactory,
    fetchStatus: transport?.fetchStatus,
  });
  usePublishConnection({ state: snapshot.state, source: "Customer chat", pod: snapshot.stats.pod, demo: snapshot.demo });
  useNoticeToasts(snapshot.notices);

  const unreachable = mode === "live" && !snapshot.everConnected && (snapshot.state === "recovery_failed" || (snapshot.state === "reconnecting" && snapshot.stats.reconnectAttempt >= 2));
  const resolved = snapshot.workflowState === "resolved";

  return (
    <div className="eh-stack">
      {snapshot.demo && (
        <Alert tone="demo" title="Demo mode: simulated conversation" actions={onLeaveDemo ? <Button size="sm" onClick={onLeaveDemo}>Back to the real backend</Button> : undefined}>
          Replies, sequence numbers, pods and failures come from a simulated server in your browser, not from EngageHub. Every message is marked
          Simulated.
        </Alert>
      )}
      {unreachable && (
        <Alert tone="danger" title="Chat Service is not reachable" actions={<Button size="sm" onClick={onUseDemo}>Use demo mode instead</Button>}>
          The live connection to /ws/customer could not be opened. Start the backend (docker compose up) and press Reconnect, or continue with a
          clearly labelled simulation.
        </Alert>
      )}
      <div className="eh-chat-layout">
        <section className="eh-card eh-chat" aria-label="Conversation">
          <ConversationHeader
            snapshot={snapshot}
            customerName={user.name}
            tenantName={tenantName}
            conversationId={conversationId}
            onConnect={() => client.connect()}
            onDisconnect={() => client.disconnect()}
            onReconnect={() => client.reconnect()}
            onEscalate={() => client.send(ESCALATION_PHRASE)}
            onNew={onNew}
          />
          <div className="eh-chat__banner">
            <RecoveryBanner snapshot={snapshot} onReconnect={() => client.reconnect()} onConnect={() => client.connect()} />
            {snapshot.workflowState === "waiting_human" && (
              <Alert tone="warning" title="Transferred to a human agent">
                Your conversation is waiting for a human support agent. Stay in this chat: they will see everything said so far.
              </Alert>
            )}
          </div>
          <MessageList messages={snapshot.messages} demo={snapshot.demo} typing={snapshot.typing} />
          <div className="eh-chat__footer">
            <QuickPhrases onPick={(phrase) => client.send(phrase)} disabled={resolved} />
            <Composer
              onSend={(text) => client.send(text)}
              onTyping={(typing) => client.setTyping(typing)}
              disabled={resolved}
              disabledReason="This conversation is resolved. Start a new one to continue."
            />
          </div>
        </section>
        <aside className="eh-stack" aria-label="Conversation details">
          <SessionStatePanel snapshot={snapshot} />
          {demoServer && <DemoControls server={demoServer} />}
          <ContextPanel token={session.token} demo={mode === "demo"} />
        </aside>
      </div>
    </div>
  );
}

/** Replay, duplicate, handover and recovery notices also appear as toasts. */
function useNoticeToasts(notices: { id: number; kind: string; text: string }[]) {
  const { notify } = useToast();
  const shown = useRef(0);
  useEffect(() => {
    for (const notice of notices) {
      if (notice.id <= shown.current) continue;
      shown.current = notice.id;
      const title =
        notice.kind === "duplicate" ? "Duplicate prevented"
        : notice.kind === "replay" ? "Messages replayed"
        : notice.kind === "recovered" ? "Session recovered"
        : notice.kind === "handover" ? "Session moved to another pod"
        : notice.kind === "transfer" ? "Transferred to a human agent"
        : notice.kind === "agent" ? "A human agent joined"
        : notice.kind === "error" ? "Chat error"
        : "Connection update";
      const tone = notice.kind === "error" ? "danger" : notice.kind === "recovered" || notice.kind === "agent" ? "success" : notice.kind === "warning" || notice.kind === "handover" || notice.kind === "transfer" ? "warning" : "info";
      notify({ title, description: notice.text, tone });
    }
  }, [notices, notify]);
}
