import { useCallback, useEffect, useState } from "react";
import { api, ApiError, type Session } from "../../api";

export type ConversationStatus = "loading" | "ready" | "error";

export interface ConversationHandle {
  status: ConversationStatus;
  conversationId: string;
  /** An existing conversation: load its history on the first connection. */
  resumed: boolean;
  error: string;
  /** Start a new conversation (and forget the current one). */
  startNew(): void;
  retry(): void;
}

function storageKey(session: Session): string {
  return `engagehub.customer-chat.${session.user.tenant_id}.${session.user.id}`;
}

function demoId(): string {
  return `demo-conv-${Math.random().toString(36).slice(2, 10)}`;
}

/**
 * The customer's current conversation. Live: reuses the one stored for this browser tab, or
 * creates one with POST /api/chat/conversations. Demo: a local ID, no network.
 */
export function useConversation(session: Session | null, mode: "live" | "demo", enabled = true): ConversationHandle {
  const [state, setState] = useState<{ status: ConversationStatus; conversationId: string; resumed: boolean; error: string }>({
    status: "loading",
    conversationId: "",
    resumed: false,
    error: "",
  });
  const [attempt, setAttempt] = useState(0);
  const [fresh, setFresh] = useState(false);

  useEffect(() => {
    let cancelled = false;
    if (!session || !enabled) return;
    if (mode === "demo") {
      setState({ status: "ready", conversationId: demoId(), resumed: false, error: "" });
      return;
    }
    const key = storageKey(session);
    const stored = fresh ? null : sessionStorage.getItem(key);
    if (stored) {
      setState({ status: "ready", conversationId: stored, resumed: true, error: "" });
      return;
    }
    setState((current) => ({ ...current, status: "loading", error: "" }));
    api<{ conversation_id: string }>("chat/conversations", { token: session.token, body: {} })
      .then((created) => {
        if (cancelled) return;
        sessionStorage.setItem(key, created.conversation_id);
        setState({ status: "ready", conversationId: created.conversation_id, resumed: false, error: "" });
      })
      .catch((error: ApiError) => {
        if (cancelled) return;
        const message = error.status === 0 ? "Chat Service cannot be reached through the gateway." : error.message;
        setState({ status: "error", conversationId: "", resumed: false, error: message });
      });
    return () => {
      cancelled = true;
    };
  }, [session, mode, attempt, fresh, enabled]);

  const startNew = useCallback(() => {
    if (mode === "live" && session) sessionStorage.removeItem(storageKey(session));
    setFresh(true);
    setAttempt((n) => n + 1);
    if (mode === "demo") setState({ status: "ready", conversationId: demoId(), resumed: false, error: "" });
  }, [mode, session]);

  const retry = useCallback(() => setAttempt((n) => n + 1), []);

  return { ...state, startNew, retry };
}
