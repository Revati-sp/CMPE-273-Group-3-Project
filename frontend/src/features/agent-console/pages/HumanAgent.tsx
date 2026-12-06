import { useEffect, useState } from "react";
import { ApiError } from "../../../api";
import { useAuth } from "../../../auth/AuthContext";
import { ErrorState, LoadingState } from "../../../components/common/States";
import { PageHeader } from "../../../components/layout/PageHeader";
import { StatusBadge } from "../../../components/status/StatusBadge";
import { Alert } from "../../../components/ui/Alert";
import { Button } from "../../../components/ui/Button";
import { Card } from "../../../components/ui/Card";
import { ConversationWorkspace } from "../components/escalations/ConversationWorkspace";
import { QueueList } from "../components/escalations/QueueList";
import { statusLabel } from "../format";
import {
  acceptConversation,
  createNote,
  customerLabel,
  loadConversationBundle,
  loadHumanBoard,
  rejectConversation,
  reloadQueue,
  resolveConversation,
  setAvailability,
  transferConversation,
} from "../services/humanAgentApi";
import type { HumanBoard, HumanStatus, InternalNote, QueueEntry } from "../types";
import "../agent-console.css";

type Notice = { title: string; body: string; tone: "success" | "info" | "warning" };

function locate(board: HumanBoard, id: string): QueueEntry | null {
  return [...board.offers, ...board.waiting, ...board.assigned, ...board.resolved].find((entry) => entry.conversation_id === id) ?? null;
}

function without(entries: QueueEntry[], id: string): QueueEntry[] {
  return entries.filter((entry) => entry.conversation_id !== id);
}

function simulated(action: string): string {
  return `${action} This update was simulated in the browser. The human-agent service was not called.`;
}

/** Human-agent escalation console at /human-agent. */
export function HumanAgentPage() {
  const { session, demo, tenant } = useAuth();
  const tenantId = tenant?.id ?? session?.user.tenant_id ?? "acme";
  const tenantName = tenant?.name ?? tenantId;
  const [attempt, setAttempt] = useState(0);
  const [forcedDemo, setForcedDemo] = useState(false);
  const [phase, setPhase] = useState<"loading" | "error" | "ready">("loading");
  const [error, setError] = useState("");
  const [board, setBoard] = useState<HumanBoard | null>(null);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [notice, setNotice] = useState<Notice | null>(null);
  const [actionError, setActionError] = useState("");
  const [detailError, setDetailError] = useState("");
  const [detailLoading, setDetailLoading] = useState(false);

  const usingDemo = demo || forcedDemo;

  useEffect(() => {
    let cancelled = false;
    setPhase("loading");
    setSelectedId(null);
    setNotice(null);
    loadHumanBoard(usingDemo, session?.token ?? "", tenantId)
      .then((next) => {
        if (cancelled) return;
        setBoard(next);
        setPhase("ready");
      })
      .catch((reason: unknown) => {
        if (cancelled) return;
        const denied = reason instanceof ApiError && (reason.status === 401 || reason.status === 403);
        setError(denied
          ? "This account cannot open the human-agent console. Sign in as an agent or an admin."
          : reason instanceof Error ? reason.message : "The human-agent queue could not be loaded.");
        setPhase("error");
      });
    return () => {
      cancelled = true;
    };
  }, [usingDemo, session?.token, tenantId, attempt]);

  useEffect(() => {
    if (!board || board.mode !== "live" || !selectedId || !session?.token) return;
    if (board.details[selectedId]) return;
    const entry = locate(board, selectedId);
    if (!entry) return;
    let cancelled = false;
    setDetailLoading(true);
    setDetailError("");
    loadConversationBundle(session.token, entry)
      .then(({ detail, notes }) => {
        if (cancelled) return;
        setDetailLoading(false);
        setBoard((current) => current && ({
          ...current,
          details: { ...current.details, [entry.conversation_id]: detail },
          notes: { ...current.notes, [entry.conversation_id]: notes },
        }));
      })
      .catch(() => {
        if (cancelled) return;
        setDetailError("The conversation context could not be loaded from the human-agent service.");
        setDetailLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [board, selectedId, session?.token]);

  function fail(reason: unknown) {
    setActionError(reason instanceof Error ? reason.message : "The human-agent service rejected the action.");
  }

  async function accept(entry: QueueEntry) {
    if (!board) return;
    setPending(true);
    setActionError("");
    try {
      if (board.mode === "demo") {
        const next = { ...entry, status: "assigned", assigned_at: new Date().toISOString() };
        setBoard({
          ...board,
          offers: without(board.offers, entry.conversation_id),
          waiting: without(board.waiting, entry.conversation_id),
          assigned: [next, ...without(board.assigned, entry.conversation_id)],
        });
        setNotice({ title: "Conversation accepted", tone: "success", body: simulated(`${customerLabel(entry)} is now in your active conversations.`) });
      } else {
        await acceptConversation(session?.token ?? "", entry.conversation_id);
        const queue = await reloadQueue(session?.token ?? "");
        setBoard({ ...board, ...queue });
        setNotice({ title: "Conversation accepted", tone: "success", body: `The human-agent service assigned ${customerLabel(entry)} to you.` });
      }
      setSelectedId(entry.conversation_id);
    } catch (reason) {
      fail(reason);
    } finally {
      setPending(false);
    }
  }

  async function reject(entry: QueueEntry) {
    if (!board) return;
    setPending(true);
    setActionError("");
    try {
      if (board.mode === "demo") {
        setBoard({
          ...board,
          offers: without(board.offers, entry.conversation_id),
          waiting: [{ ...entry, status: "waiting" }, ...without(board.waiting, entry.conversation_id)],
        });
        setNotice({ title: "Conversation rejected", tone: "warning", body: simulated("Returned to the escalation queue.") });
      } else {
        await rejectConversation(session?.token ?? "", entry.conversation_id);
        const queue = await reloadQueue(session?.token ?? "");
        setBoard({ ...board, ...queue });
        setNotice({ title: "Conversation rejected", tone: "warning", body: "The human-agent service returned the conversation to the queue." });
      }
      if (selectedId === entry.conversation_id) setSelectedId(null);
    } catch (reason) {
      fail(reason);
    } finally {
      setPending(false);
    }
  }

  async function transfer(entry: QueueEntry, targetAgentId: string | null) {
    if (!board) return;
    setPending(true);
    setActionError("");
    const colleague = board.colleagues.find((agent) => agent.id === targetAgentId);
    const destination = targetAgentId ? colleague?.name ?? "another agent" : "the virtual agents";
    try {
      if (board.mode === "demo") {
        setBoard({ ...board, assigned: without(board.assigned, entry.conversation_id) });
        setNotice({ title: "Conversation transferred", tone: "success", body: simulated(`Transferred to ${destination}.`) });
      } else {
        await transferConversation(session?.token ?? "", entry.conversation_id, targetAgentId);
        const queue = await reloadQueue(session?.token ?? "");
        setBoard({ ...board, ...queue });
        setNotice({ title: "Conversation transferred", tone: "success", body: `The human-agent service transferred this conversation to ${destination}.` });
      }
      setSelectedId(null);
    } catch (reason) {
      fail(reason);
    } finally {
      setPending(false);
    }
  }

  async function resolve(entry: QueueEntry) {
    if (!board) return;
    setPending(true);
    setActionError("");
    try {
      if (board.mode === "demo") {
        setBoard({
          ...board,
          assigned: without(board.assigned, entry.conversation_id),
          resolved: [{ ...entry, status: "resolved" }, ...without(board.resolved, entry.conversation_id)],
        });
        setNotice({ title: "Conversation resolved", tone: "success", body: simulated(`${customerLabel(entry)}'s conversation is resolved.`) });
      } else {
        await resolveConversation(session?.token ?? "", entry.conversation_id);
        const queue = await reloadQueue(session?.token ?? "");
        setBoard({
          ...board,
          ...queue,
          resolved: [{ ...entry, status: "resolved" }, ...without(board.resolved, entry.conversation_id)],
        });
        setNotice({ title: "Conversation resolved", tone: "success", body: "The human-agent service resolved this conversation." });
      }
      setSelectedId(entry.conversation_id);
    } catch (reason) {
      fail(reason);
    } finally {
      setPending(false);
    }
  }

  async function addNote(entry: QueueEntry, text: string): Promise<boolean> {
    if (!board) return false;
    setPending(true);
    setActionError("");
    try {
      const note: InternalNote = board.mode === "demo"
        ? { id: `local-${board.notes[entry.conversation_id]?.length ?? 0}-${text.length}`, author: board.me.name, text, created_at: new Date().toISOString() }
        : await createNote(session?.token ?? "", entry.conversation_id, text);
      setBoard({
        ...board,
        notes: { ...board.notes, [entry.conversation_id]: [...(board.notes[entry.conversation_id] ?? []), note] },
      });
      setNotice({
        title: "Internal note added",
        tone: "success",
        body: board.mode === "demo" ? simulated("The note is stored in this browser only.") : "The human-agent service stored the note.",
      });
      return true;
    } catch (reason) {
      fail(reason);
      return false;
    } finally {
      setPending(false);
    }
  }

  async function changeStatus(status: HumanStatus) {
    if (!board || board.me.status === status) return;
    setPending(true);
    setActionError("");
    try {
      if (board.mode === "demo") {
        setBoard({ ...board, me: { ...board.me, status } });
        setNotice({ title: "Availability updated", tone: "info", body: simulated(`You are now ${statusLabel(status).toLowerCase()}.`) });
      } else {
        const result = await setAvailability(session?.token ?? "", status);
        setBoard({ ...board, me: { ...board.me, status: result.status } });
        setNotice({ title: "Availability updated", tone: "info", body: `The human-agent service set you to ${statusLabel(result.status).toLowerCase()}.` });
      }
    } catch (reason) {
      fail(reason);
    } finally {
      setPending(false);
    }
  }

  const selected = board && selectedId ? locate(board, selectedId) : null;
  const queueLength = board ? board.waiting.length + board.offers.length : 0;

  return (
    <>
      <PageHeader />
      <div className="eh-stack">
        {phase === "loading" && <LoadingState label="Loading the human-agent queue" lines={4} />}
        {phase === "error" && (
          <ErrorState title="Human-agent console is unavailable" onRetry={() => setAttempt((value) => value + 1)}>
            {error}
            <span className="eh-row" style={{ marginTop: "var(--eh-space-3)" }}>
              <Button size="sm" onClick={() => setForcedDemo(true)}>Continue in demo mode</Button>
            </span>
          </ErrorState>
        )}
        {phase === "ready" && board && (
          <>
            <Alert tone={board.mode === "demo" ? "demo" : "success"} title={board.mode === "demo" ? "Demo Mode" : "Live queue"}>
              {board.detail}
            </Alert>
            {actionError && <Alert tone="danger" title="Action failed">{actionError}</Alert>}
            {notice && <Alert tone={notice.tone === "warning" ? "warning" : notice.tone === "info" ? "info" : "success"} title={notice.title}>{notice.body}</Alert>}
            <div className="eh-console">
              <div className="eh-stack">
                <Card id="availability" title="Your availability" actions={<StatusBadge tone={board.me.status === "available" ? "success" : board.me.status === "busy" ? "warning" : "neutral"}>{statusLabel(board.me.status)}</StatusBadge>}>
                  <div className="eh-stack-sm">
                    <p>{board.me.name}</p>
                    <p aria-live="polite">Queue length: {queueLength}</p>
                    <p className="eh-small eh-muted">{board.assigned.length} active · {board.offers.length} offered to you · {board.waiting.length} waiting</p>
                    <div className="eh-row">
                      <Button size="sm" variant="primary" disabled={pending || board.me.status === "available"} onClick={() => void changeStatus("available")}>Mark available</Button>
                      <Button size="sm" variant="secondary" disabled={pending || board.me.status === "offline"} onClick={() => void changeStatus("offline")}>Mark unavailable</Button>
                    </div>
                  </div>
                </Card>
                <Card id="escalation-queue" title="Escalation queue" subtitle="Conversations the virtual agents handed to people">
                  <div className="eh-stack">
                    <section className="eh-stack-sm" aria-label="Offered to you">
                      <h3 className="eh-section-label">Offered to you</h3>
                      <QueueList entries={board.offers} selectedId={selectedId} kind="offer" pending={pending} onOpen={(entry) => setSelectedId(entry.conversation_id)} onAccept={(entry) => void accept(entry)} onReject={(entry) => void reject(entry)} />
                    </section>
                    <section className="eh-stack-sm" aria-label="Waiting for an agent">
                      <h3 className="eh-section-label">Waiting for an agent</h3>
                      <QueueList entries={board.waiting} selectedId={selectedId} kind="waiting" pending={pending} onOpen={(entry) => setSelectedId(entry.conversation_id)} onAccept={(entry) => void accept(entry)} />
                    </section>
                  </div>
                </Card>
                <Card id="active-conversations" title="Active human conversations">
                  <QueueList entries={board.assigned} selectedId={selectedId} kind="assigned" pending={pending} onOpen={(entry) => setSelectedId(entry.conversation_id)} />
                </Card>
                <Card id="resolved-conversations" title="Resolved conversations">
                  <QueueList entries={board.resolved} selectedId={selectedId} kind="resolved" pending={pending} onOpen={(entry) => setSelectedId(entry.conversation_id)} />
                </Card>
              </div>
              {detailLoading ? (
                <Card id="conversation-workspace" title="Conversation workspace"><LoadingState label="Loading conversation context" lines={3} /></Card>
              ) : (
                <ConversationWorkspace
                  entry={selected}
                  detail={selected ? board.details[selected.conversation_id] ?? null : null}
                  notes={selected ? board.notes[selected.conversation_id] ?? [] : []}
                  tenantName={tenantName}
                  colleagues={board.colleagues}
                  pending={pending}
                  detailError={detailError}
                  onAccept={(entry) => void accept(entry)}
                  onReject={(entry) => void reject(entry)}
                  onResolve={(entry) => void resolve(entry)}
                  onTransfer={(entry, target) => void transfer(entry, target)}
                  onAddNote={addNote}
                />
              )}
            </div>
          </>
        )}
      </div>
    </>
  );
}
