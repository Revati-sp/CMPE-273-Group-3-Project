/**
 * Browser walkthrough of a Chat Service handover.
 * The steps follow the live protocol (lease expiry, new owner, replay, dedupe)
 * but they never call Kubernetes or the chat service.
 */
import type { RecoveryFacts, RecoveryPhase, TimelineStep } from "../types";

export const OLD_POD = "chat-service-7c4b9d8f-pod1";
export const NEW_POD = "chat-service-6a1e2c0b-pod2";
export const SAMPLE_CONVERSATION = "conv-1042";

export const TIMELINE: TimelineStep[] = [
  {
    title: "Customer connected to Chat Service Pod 1",
    detail: `WebSocket accepted on ${OLD_POD}.`,
  },
  {
    title: "Session state saved in Redis",
    detail: "Owner generation, lease and cursor written to Redis.",
  },
  {
    title: "Message saved in PostgreSQL",
    detail: "The customer message is committed in PostgreSQL before it is acknowledged.",
  },
  {
    title: "Chat Service Pod 1 fails",
    detail: "The walkthrough marks Pod 1 failed. Kubernetes was not asked to stop a pod.",
  },
  {
    title: "Customer reconnects",
    detail: "The browser opens a new WebSocket. Any Chat Service pod can accept it.",
  },
  {
    title: "Pod 2 claims the session",
    detail: "Pod 2 waits out the old lease, then takes ownership and bumps the session version.",
  },
  {
    title: "Missing messages are replayed",
    detail: "Messages after the last acknowledged sequence are sent again, in order.",
  },
  {
    title: "Duplicate messages are prevented",
    detail: "A repeated delivery of sequence 22 is ignored.",
  },
  {
    title: "Conversation continues",
    detail: "The customer can keep typing. The new owner holds the lease.",
  },
];

const REACHED: Record<RecoveryPhase, number> = {
  idle: 0,
  connected: 3,
  failed: 4,
  handover: 6,
  completed: 9,
};

export type StepVisual = "pending" | "done" | "current" | "failed";

export function stepVisual(phase: RecoveryPhase, index: number): StepVisual {
  const reached = REACHED[phase];
  if (index >= reached) return "pending";
  if (index < reached - 1) return "done";
  return phase === "failed" ? "failed" : "current";
}

const LOG = [
  { at: "failed", text: "WebSocket disconnected" },
  { at: "handover", text: "Session ownership check started" },
  { at: "handover", text: "Old lease expired" },
  { at: "handover", text: "Handover started" },
  { at: "handover", text: "New owner selected" },
  { at: "handover", text: "Session snapshot restored" },
  { at: "completed", text: "Replay started" },
  { at: "completed", text: "Sequence 21 replayed" },
  { at: "completed", text: "Sequence 22 replayed" },
  { at: "completed", text: "Duplicate event ignored" },
  { at: "completed", text: "Recovery completed" },
] as const;

const RANK: Record<RecoveryPhase, number> = {
  idle: 0,
  connected: 1,
  failed: 2,
  handover: 3,
  completed: 4,
};

export function eventsFor(phase: RecoveryPhase): string[] {
  const rank = RANK[phase];
  return LOG.filter((event) => RANK[event.at] <= rank && RANK[event.at] > 0).map((event) => event.text);
}

const EMPTY = "—";

export function factsFor(phase: RecoveryPhase, tenantId: string): RecoveryFacts {
  const base: RecoveryFacts = {
    oldPodId: EMPTY,
    newPodId: EMPTY,
    conversationId: SAMPLE_CONVERSATION,
    tenantId,
    sessionVersion: EMPTY,
    lastAcknowledged: EMPTY,
    currentSequence: EMPTY,
    replayCount: "0",
    duplicateCount: "0",
    recoveryDuration: EMPTY,
    owner: EMPTY,
    leaseStatus: "No lease",
    connectionStatus: "Idle",
  };
  if (phase === "idle") return base;
  const connected: RecoveryFacts = {
    ...base,
    oldPodId: OLD_POD,
    sessionVersion: "4",
    lastAcknowledged: "20",
    currentSequence: "20",
    owner: OLD_POD,
    leaseStatus: "Active",
    connectionStatus: "Connected",
  };
  if (phase === "connected") return connected;
  if (phase === "failed") {
    return {
      ...connected,
      leaseStatus: "Expired",
      connectionStatus: "Disconnected",
    };
  }
  const handed: RecoveryFacts = {
    ...connected,
    newPodId: NEW_POD,
    sessionVersion: "5",
    owner: NEW_POD,
    leaseStatus: "Active",
    connectionStatus: "Connected",
  };
  if (phase === "handover") return handed;
  return {
    ...handed,
    currentSequence: "22",
    replayCount: "2",
    duplicateCount: "1",
    recoveryDuration: "1.8 s",
  };
}
