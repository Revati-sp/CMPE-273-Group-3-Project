import { useEffect, useRef } from "react";
import type { DeliveryState, LiveMessage } from "../../chat/live/types";
import { EmptyState } from "../../components/common/States";
import { Icon, type IconName } from "../../components/icons/Icon";
import { StatusBadge } from "../../components/status/StatusBadge";

const DELIVERY: Record<DeliveryState, { label: string; icon: IconName; description: string }> = {
  queued: { label: "Waiting for connection", icon: "clock", description: "Will be sent as soon as the connection is back." },
  sending: { label: "Sent", icon: "clock", description: "Sent to Chat Service; waiting for it to be stored." },
  delivered: { label: "Delivered", icon: "check", description: "Stored durably with a sequence number." },
  acknowledged: { label: "Acknowledged", icon: "checks", description: "The server recorded that this client has it." },
  failed: { label: "Not sent", icon: "alert", description: "The server refused this message." },
};

const SENDER_LABEL: Record<string, string> = { virtual_agent: "Assistant", human_agent: "Agent", system: "EngageHub" };

function time(timestamp: string): string {
  const date = new Date(timestamp);
  return Number.isNaN(date.getTime()) ? "" : date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function MessageItem({ message, demo }: { message: LiveMessage; demo: boolean }) {
  const delivery = message.delivery ? DELIVERY[message.delivery] : null;
  const who = message.own ? "You" : message.senderName || SENDER_LABEL[message.senderType] || message.senderType;
  const kind = message.own ? "own" : message.senderType === "system" ? "system" : "theirs";
  return (
    <li className={`eh-msg eh-msg--${kind}`} data-sequence={message.sequenceNumber ?? ""}>
      <div className="eh-msg__meta">
        <span className="eh-msg__sender">{who}</span>
        {!message.own && message.senderType !== "system" && <span className="eh-muted">{SENDER_LABEL[message.senderType] ?? message.senderType}</span>}
        <time dateTime={message.timestamp} className="eh-muted">{time(message.timestamp)}</time>
        {message.sequenceNumber !== undefined ? (
          <span className="eh-seq" title="Sequence number assigned by Chat Service">#{message.sequenceNumber}</span>
        ) : (
          <span className="eh-seq eh-seq--pending" title="No sequence number until the server stores it">#—</span>
        )}
        {message.replayed && <StatusBadge tone="info" dot={false} title="Sent again by the server after a reconnect">Replayed</StatusBadge>}
        {demo && <StatusBadge tone="demo" dot={false} title="Produced by the in-browser demo server, not by EngageHub">Simulated</StatusBadge>}
      </div>
      <div className="eh-msg__bubble">{message.text}</div>
      {delivery && (
        <div className={`eh-msg__delivery eh-msg__delivery--${message.delivery}`} title={delivery.description}>
          <Icon name={delivery.icon} size={14} />
          <span>{message.delivery === "failed" && message.error ? `${delivery.label}: ${message.error}` : delivery.label}</span>
        </div>
      )}
    </li>
  );
}

/** The conversation, in sequence order, as a polite live region that follows new messages. */
export function MessageList({ messages, demo, typing, emptyText = "Say hello, or pick one of the quick phrases below." }: {
  messages: LiveMessage[];
  demo: boolean;
  typing: { senderName: string } | null;
  emptyText?: string;
}) {
  const end = useRef<HTMLDivElement>(null);
  useEffect(() => {
    end.current?.scrollIntoView?.({ block: "end" });
  }, [messages.length, typing]);
  return (
    <div className="eh-chat__scroll">
      {messages.length === 0 ? (
        <EmptyState icon="chat" title="No messages yet">{emptyText}</EmptyState>
      ) : (
        <ol className="eh-msgs" role="log" aria-live="polite" aria-label="Conversation messages">
          {messages.map((message) => <MessageItem key={message.key} message={message} demo={demo} />)}
        </ol>
      )}
      {typing && (
        <div className="eh-typing" role="status" aria-live="polite">
          <span className="eh-typing__dots" aria-hidden="true"><span /><span /><span /></span>
          {typing.senderName} is typing…
        </div>
      )}
      <div ref={end} />
    </div>
  );
}
