/** Types of the live-chat client (docs/chat-websocket-protocol.md on the server side). */
import type { ConnectionState } from "../../types/connection";

export type DeliveryState = "queued" | "sending" | "delivered" | "acknowledged" | "failed";

export type SenderType = "customer" | "virtual_agent" | "human_agent" | "system" | string;

export interface LiveMessage {
  /** Stable React key: the server message ID, or the client ID while it is not yet stored. */
  key: string;
  messageId?: string;
  clientMessageId?: string | null;
  /** Assigned by the server when the message is stored; absent while it is being sent. */
  sequenceNumber?: number;
  text: string;
  senderId: string;
  senderType: SenderType;
  senderName: string;
  timestamp: string;
  /** Sent by the signed-in user. */
  own: boolean;
  /** For your own messages: where the message is in the delivery pipeline. */
  delivery?: DeliveryState;
  /** The server sent it again after a reconnect (or as history when the page loaded). */
  replayed: boolean;
  /** Covered by an acknowledgement the server has recorded. */
  acknowledged: boolean;
  /** Why sending failed, for failed messages. */
  error?: string;
}

export interface RecoveryStats {
  /** Highest sequence the server recorded as acknowledged by this client. */
  lastAcknowledgedSequence: number;
  /** Highest sequence held in order (what a reconnect resumes after). */
  contiguousSequence: number;
  headSequence: number;
  /** Messages replayed by the latest (re)synchronisation. */
  lastReplayCount: number;
  totalReplayed: number;
  /** Repeated messages dropped by the client, plus resends the server recognised. */
  duplicatesPrevented: number;
  /** Of those, resends the server answered with ``duplicate: true``. */
  serverDuplicates: number;
  reconnects: number;
  reconnectAttempt: number;
  pod: string;
  previousPod: string;
  /** The session's owner generation (fencing token), from the recovery status endpoint. */
  sessionVersion: number | null;
}

export type NoticeKind = "replay" | "duplicate" | "recovered" | "handover" | "warning" | "error" | "info" | "transfer" | "agent";

export interface LiveNotice {
  id: number;
  kind: NoticeKind;
  text: string;
  at: string;
}

export interface LiveError {
  code: string;
  message: string;
  retryable: boolean;
}

export interface LiveChatSnapshot {
  state: ConnectionState;
  messages: LiveMessage[];
  stats: RecoveryStats;
  typing: { senderName: string; senderType: SenderType } | null;
  error: LiveError | null;
  workflowState: string;
  agentName: string;
  notices: LiveNotice[];
  /** Every message comes from the in-browser demo server, not from EngageHub. */
  demo: boolean;
  /** At least one connection has been fully synchronised. */
  everConnected: boolean;
}

export interface SocketLike {
  send(data: string): void;
  close(code?: number, reason?: string): void;
  onopen: ((event: unknown) => void) | null;
  onmessage: ((event: { data: unknown }) => void) | null;
  onclose: ((event: { code: number; reason?: string }) => void) | null;
  onerror: ((event: unknown) => void) | null;
}

export type SocketFactory = (url: string) => SocketLike;

export interface SessionStatus {
  owner?: { pod: string; generation: number } | null;
  cursor?: { last_acknowledged_sequence: number } | null;
}
