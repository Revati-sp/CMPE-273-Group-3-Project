/**
 * In-browser routing walkthrough.
 *
 * The keyword tables follow the orchestrator's rule-based classifier and routing policy
 * (libs/common/engagehub_common/llm.py and services/agent-orchestrator/app/routing.py).
 * Calling this function does not publish to Kafka or call the orchestrator.
 */
import { agentName } from "../format";
import type { AgentId, RouteSimulation, VirtualAgent } from "../types";

const INTENT_TO_AGENT: Record<string, AgentId> = {
  product: "product_advisor",
  order: "order_tracking",
  returns: "returns_refunds",
  billing: "billing",
  technical: "technical_support",
  faq: "faq",
  complaint: "complaint_management",
  unknown: "supervisor",
};

const KEYWORDS: Record<string, [string, number][]> = {
  returns: [["return", 3], ["refund", 4], ["exchange", 2], ["money back", 4]],
  order: [["order", 2], ["tracking", 4], ["track", 3], ["shipment", 3], ["delivery", 3], ["where is my", 3], ["shipped", 3]],
  billing: [["invoice", 4], ["bill", 3], ["billing", 4], ["charged", 3], ["payment", 3], ["overcharged", 4]],
  technical: [["not working", 4], ["broken", 3], ["error", 3], ["wifi", 2], ["password", 2], ["troubleshoot", 4]],
  product: [["recommend", 4], ["looking for", 3], ["suggest", 3], ["tent", 3], ["boots", 3], ["backpack", 3]],
  faq: [["hours", 3], ["policy", 3], ["shipping cost", 4], ["warranty", 3], ["international", 2]],
  complaint: [["complaint", 5], ["unacceptable", 4], ["terrible", 3], ["disappointed", 3], ["awful", 3]],
};

const NEGATIVE: [string, number][] = [
  ["angry", 3], ["furious", 4], ["frustrated", 3], ["terrible", 2], ["awful", 2], ["unacceptable", 3], ["disappointed", 2],
];

const HUMAN = /\b(human|real person|live agent|representative|manager|speak (to|with) (someone|a person|an agent)|talk (to|with) (someone|a person|an agent))\b/i;
const SENSITIVE: [string, RegExp][] = [
  ["legal", /\b(lawyer|attorney|lawsuit|sue)\b/i],
  ["privacy", /\b(gdpr|privacy|data breach)\b/i],
  ["fraud", /\b(fraud|stolen card|unauthorized|unauthorised)\b/i],
  ["safety", /\b(injury|injured|unsafe|caught fire)\b/i],
];
const POISON = /\b(poison|fail this|worker failure)\b/i;

function score(text: string, table: [string, number][]): number {
  return table.reduce((total, [phrase, weight]) => (text.includes(phrase) ? total + weight : total), 0);
}

function workers(agents: VirtualAgent[], id: AgentId): number {
  const agent = agents.find((item) => item.id === id);
  if (!agent || agent.health === "unhealthy") return 0;
  return agent.replicas;
}

function replyFor(id: AgentId, text: string): string {
  const order = text.match(/ORD-\d+/i)?.[0]?.toUpperCase();
  switch (id) {
    case "product_advisor":
      return "I would search the catalog and recommend a few in-stock matches.";
    case "order_tracking":
      return order
        ? `Order ${order} is in transit. The order service did not return a confirmed delivery date.`
        : "Share an order number, for example ORD-1042, and I can check its status.";
    case "returns_refunds":
      return order
        ? `I can open a return for ${order} once the order shows as delivered. Refunds over $500 need a person.`
        : "I can start a return. Which order number should I use?";
    case "billing":
      return order
        ? `Invoice for ${order} is paid. A disputed charge would be handed to a billing specialist.`
        : "I can read an invoice once you share the order number.";
    case "technical_support":
      return "Restart the device, install any pending update, and tell me the error text if it is still broken.";
    case "faq":
      return "Standard shipping takes 3 to 5 business days and is free above $50. Returns are accepted within 30 days.";
    case "complaint_management":
      return "I am sorry this happened. I would record the complaint and ask whether you want a person to take over.";
    case "supervisor":
      return "I want to send this to the right specialist. Is it about a product, an order, a return, billing, or a technical problem?";
    default:
      return "I could not prepare a reply.";
  }
}

/** Classify one message and choose the agent the orchestrator would select. */
export function simulateRoute(text: string, agents: VirtualAgent[]): RouteSimulation {
  const lowered = text.toLowerCase();
  const ranked = Object.entries(KEYWORDS)
    .map(([intent, table]) => [intent, score(lowered, table)] as const)
    .sort((a, b) => b[1] - a[1]);
  const [bestIntent, bestScore] = ranked[0];
  const runnerUp = ranked[1]?.[1] ?? 0;
  const confidence = bestScore === 0 ? 0 : Math.min(1, 0.35 + bestScore * 0.1 + (bestScore - runnerUp) * 0.05);
  const negative = score(lowered, NEGATIVE);
  const sentiment = negative === 0 ? 0 : Math.max(-1, -negative / 3);
  const intent = bestScore === 0 ? "unknown" : sentiment <= -0.5 ? "complaint" : bestIntent;
  const sensitive = SENSITIVE.find(([, pattern]) => pattern.test(text))?.[0] ?? null;
  const wantsHuman = HUMAN.test(text);
  const classifiedAgentId = INTENT_TO_AGENT[intent] ?? "supervisor";

  let agentId: AgentId = classifiedAgentId;
  let state: RouteSimulation["state"] = "responded";
  let reason = `intent:${intent}`;

  if (wantsHuman) {
    agentId = "supervisor";
    state = "escalated";
    reason = "customer_request";
  } else if (sensitive) {
    agentId = "supervisor";
    state = "escalated";
    reason = `sensitive_topic:${sensitive}`;
  } else if (workers(agents, classifiedAgentId) === 0) {
    if (workers(agents, "supervisor") > 0) {
      agentId = "supervisor";
      state = "escalated";
      reason = `agent_unavailable:${classifiedAgentId}`;
    } else {
      agentId = classifiedAgentId;
      state = "failed";
      reason = `agent_unavailable:${classifiedAgentId}`;
    }
  }

  let response = state === "responded"
    ? replyFor(agentId, text)
    : state === "escalated"
      ? `${agentName(agentId)} would receive this handoff. A live orchestrator would publish it to chat.escalations. Reason: ${reason.replaceAll("_", " ")}.`
      : `${agentName(agentId)} has no healthy worker, so the task would not be acknowledged. Reason: ${reason.replaceAll("_", " ")}.`;

  if (POISON.test(text)) {
    state = "failed";
    reason = "simulated_worker_failure";
    response = `${agentName(agentId)} was selected, then the walkthrough simulated a worker failure. Nothing was published to the task topic.`;
  }

  return {
    intent,
    confidence: Math.round(confidence * 100) / 100,
    sentiment: Math.round(sentiment * 100) / 100,
    agentId,
    classifiedAgentId,
    state,
    reason,
    response,
  };
}
