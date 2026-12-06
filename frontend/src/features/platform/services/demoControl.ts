/** Scripted presentation actions. None of them call Kubernetes or the chat service. */
import type { DemoAction, DemoEvent, DemoState } from "../types";

export const DEMO_ACTIONS: { id: DemoAction; label: string }[] = [
  { id: "start", label: "Start demo conversation" },
  { id: "order", label: "Send order question" },
  { id: "product", label: "Send product question" },
  { id: "return", label: "Send return question" },
  { id: "escalate", label: "Trigger human escalation" },
  { id: "fail", label: "Simulate service failure" },
  { id: "reconnect", label: "Reconnect customer" },
  { id: "replay", label: "Replay missed messages" },
  { id: "kafka", label: "Show Kafka event" },
  { id: "redis", label: "Show Redis session state" },
  { id: "postgres", label: "Show PostgreSQL message sequence" },
  { id: "reset", label: "Reset demo" },
];

const SCRIPTS: Record<Exclude<DemoAction, "reset">, Omit<DemoEvent, "id">> = {
  start: {
    title: "Start demo conversation",
    detail: "Opened conv-1042 for Dana Whitfield. No conversation was created on Chat Service.",
    service: "Chat Service",
    source: "simulated",
  },
  order: {
    title: "Send order question",
    detail: "\"Where is my order ORD-1042?\" would be classified as Order Tracking.",
    service: "Agent Orchestrator",
    source: "simulated",
  },
  product: {
    title: "Send product question",
    detail: "\"Recommend a tent under $200\" would be classified as Product Advisor.",
    service: "Eight Virtual Agents",
    source: "simulated",
  },
  return: {
    title: "Send return question",
    detail: "\"I want a refund for ORD-1001\" would be classified as Returns and Refunds.",
    service: "Eight Virtual Agents",
    source: "simulated",
  },
  escalate: {
    title: "Trigger human escalation",
    detail: "The customer asked for a person. The offer would sit on the human queue with reason customer_request.",
    service: "Human-Agent Queue",
    source: "simulated",
  },
  fail: {
    title: "Simulate service failure",
    detail: "Chat Service is marked failed in this browser. Kubernetes was not asked to stop a pod.",
    service: "Chat Service",
    source: "simulated",
  },
  reconnect: {
    title: "Reconnect customer",
    detail: "The sample customer reconnects. Pod 2 would claim conv-1042 after the old lease expired.",
    service: "Chat Service",
    source: "simulated",
  },
  replay: {
    title: "Replay missed messages",
    detail: "Sequences 21 and 22 would be replayed in order. One duplicate of 22 would be ignored.",
    service: "Chat Service",
    source: "simulated",
  },
  kafka: {
    title: "Show Kafka event",
    detail: "Sample event on chat.messages: conversation conv-1042, type customer_message, text \"Where is my order ORD-1042?\". The broker was not read.",
    service: "Apache Kafka",
    source: "simulated",
  },
  redis: {
    title: "Show Redis session state",
    detail: "Sample lease: owner chat-service-6a1e2c0b-pod2, generation 5, last acknowledged sequence 20. Redis was not read.",
    service: "Redis Cluster",
    source: "simulated",
  },
  postgres: {
    title: "Show PostgreSQL message sequence",
    detail: "Sample row: conversation conv-1042, sequence 22, committed before acknowledgement. PostgreSQL was not read.",
    service: "PostgreSQL",
    source: "simulated",
  },
};

export const INITIAL_DEMO: DemoState = { failed: false, events: [], latest: null };

export function applyDemoAction(state: DemoState, action: DemoAction): DemoState {
  if (action === "reset") return INITIAL_DEMO;
  const script = SCRIPTS[action];
  const event: DemoEvent = { ...script, id: `${action}-${state.events.length + 1}` };
  return {
    failed: action === "fail" ? true : state.failed,
    events: [...state.events, event],
    latest: event,
  };
}
