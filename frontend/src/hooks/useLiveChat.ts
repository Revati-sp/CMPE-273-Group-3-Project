/**
 * React binding for LiveChatClient. One client per (mode, tenant, conversation, user): it is
 * created and connected when those change, and disposed when they change again or the
 * component unmounts. Reusable by any page with a live conversation (the customer chat here;
 * the agent workspace later, with ``endpoint: "agent"``).
 */
import { useEffect, useMemo, useSyncExternalStore } from "react";
import { DemoChatServer } from "../chat/live/DemoChatServer";
import { LiveChatClient } from "../chat/live/LiveChatClient";
import type { LiveChatSnapshot, SessionStatus, SocketFactory } from "../chat/live/types";
import { api } from "../api";

export interface UseLiveChatOptions {
  mode: "live" | "demo";
  tenantId: string;
  conversationId: string;
  token: string;
  senderId: string;
  senderName: string;
  endpoint?: "customer" | "agent";
  loadHistory?: boolean;
  /** Tests inject fake sockets here. */
  socketFactory?: SocketFactory;
  fetchStatus?: () => Promise<SessionStatus | null>;
}

export interface LiveChatHandle {
  snapshot: LiveChatSnapshot;
  client: LiveChatClient;
  /** Present in demo mode only: controls of the simulated server. */
  demoServer: DemoChatServer | null;
}

export function websocketOrigin(): string {
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  return `${scheme}//${location.host}`;
}

export function useLiveChat(options: UseLiveChatOptions): LiveChatHandle {
  const { mode, tenantId, conversationId, token, senderId, senderName, endpoint = "customer", loadHistory, socketFactory, fetchStatus } = options;

  const handle = useMemo(() => {
    const demoServer = mode === "demo" ? new DemoChatServer({ tenantId, conversationId, customerId: senderId, customerName: senderName }) : null;
    const client = new LiveChatClient({
      baseUrl: websocketOrigin(),
      tenantId,
      conversationId,
      token,
      senderId,
      endpoint,
      loadHistory,
      demo: mode === "demo",
      socketFactory: socketFactory ?? demoServer?.socketFactory,
      fetchStatus:
        fetchStatus ??
        demoServer?.fetchStatus ??
        (() => api<SessionStatus>(`chat/live/${encodeURIComponent(tenantId)}/${encodeURIComponent(conversationId)}/status`, { token })),
    });
    return { client, demoServer };
    // Recreate only when the conversation identity changes; callbacks are captured at creation.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode, tenantId, conversationId, token, senderId, endpoint]);

  useEffect(() => {
    handle.client.connect();
    return () => {
      handle.client.dispose();
      handle.demoServer?.dispose();
    };
  }, [handle]);

  const snapshot = useSyncExternalStore(handle.client.subscribe, handle.client.getSnapshot, handle.client.getSnapshot);
  return { snapshot, client: handle.client, demoServer: handle.demoServer };
}
