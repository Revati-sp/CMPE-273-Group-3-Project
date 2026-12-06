/**
 * The eight virtual agents from engagehub_common.topics.AGENT_TYPES.
 * Descriptions match the workers in virtual-agent-service. Counts are sample data:
 * the orchestrator only reports live worker heartbeats.
 */
import { agentName, topicFor } from "../format";
import type { AgentFilter, AgentHealth, AgentId, AgentStatus, VirtualAgent } from "../types";

interface Seed {
  id: AgentId;
  description: string;
  status: AgentStatus;
  health: AgentHealth;
  activeConversations: number;
  messagesProcessed: number;
  averageResponseMs: number;
  replicas: number;
  minutesAgo: number;
}

const SEEDS: Seed[] = [
  {
    id: "product_advisor",
    description: "Recommends products from the catalog and answers stock and price questions.",
    status: "available",
    health: "healthy",
    activeConversations: 3,
    messagesProcessed: 1284,
    averageResponseMs: 840,
    replicas: 2,
    minutesAgo: 2,
  },
  {
    id: "order_tracking",
    description: "Looks up order status, tracking numbers and delivery dates.",
    status: "busy",
    health: "healthy",
    activeConversations: 8,
    messagesProcessed: 2401,
    averageResponseMs: 610,
    replicas: 2,
    minutesAgo: 1,
  },
  {
    id: "returns_refunds",
    description: "Opens returns and explains refund rules, including the approval limit.",
    status: "available",
    health: "healthy",
    activeConversations: 2,
    messagesProcessed: 640,
    averageResponseMs: 1100,
    replicas: 2,
    minutesAgo: 6,
  },
  {
    id: "billing",
    description: "Reads invoices and payment status. Disputed charges are handed to a person.",
    status: "offline",
    health: "unhealthy",
    activeConversations: 0,
    messagesProcessed: 902,
    averageResponseMs: 980,
    replicas: 0,
    minutesAgo: 75,
  },
  {
    id: "technical_support",
    description: "Walks through device troubleshooting guides and escalates when those fail.",
    status: "available",
    health: "healthy",
    activeConversations: 1,
    messagesProcessed: 1540,
    averageResponseMs: 1300,
    replicas: 2,
    minutesAgo: 4,
  },
  {
    id: "faq",
    description: "Answers policy, shipping, warranty and hours questions.",
    status: "available",
    health: "healthy",
    activeConversations: 4,
    messagesProcessed: 3102,
    averageResponseMs: 420,
    replicas: 2,
    minutesAgo: 1,
  },
  {
    id: "complaint_management",
    description: "Records complaints and offers a path to a human agent.",
    status: "busy",
    health: "healthy",
    activeConversations: 6,
    messagesProcessed: 870,
    averageResponseMs: 1500,
    replicas: 2,
    minutesAgo: 3,
  },
  {
    id: "supervisor",
    description: "Clarifies unclear requests and places escalations on the human queue.",
    status: "available",
    health: "healthy",
    activeConversations: 1,
    messagesProcessed: 210,
    averageResponseMs: 700,
    replicas: 2,
    minutesAgo: 5,
  },
];

export function buildDemoAgents(now = Date.now()): VirtualAgent[] {
  return SEEDS.map((seed) => ({
    id: seed.id,
    name: agentName(seed.id),
    description: seed.description,
    topic: topicFor(seed.id),
    status: seed.status,
    statusSource: "sample",
    activeConversations: seed.activeConversations,
    messagesProcessed: seed.messagesProcessed,
    averageResponseMs: seed.averageResponseMs,
    replicas: seed.replicas,
    replicasSource: "sample",
    health: seed.health,
    healthSource: "sample",
    lastActivity: new Date(now - seed.minutesAgo * 60_000).toISOString(),
  }));
}

/** Heartbeats from GET /api/orchestrator/agents/availability replace replica count and health. */
export function applyLiveWorkers(agent: VirtualAgent, liveWorkers: number): VirtualAgent {
  const health = liveWorkers <= 0 ? "unhealthy" : liveWorkers === 1 ? "degraded" : "healthy";
  return {
    ...agent,
    replicas: liveWorkers,
    replicasSource: "live",
    health,
    healthSource: "live",
    status: liveWorkers <= 0 ? "offline" : agent.status,
    statusSource: liveWorkers <= 0 ? "live" : agent.statusSource,
  };
}

export function filterAgents(agents: VirtualAgent[], filter: AgentFilter): VirtualAgent[] {
  if (filter === "available") return agents.filter((agent) => agent.status === "available");
  if (filter === "busy") return agents.filter((agent) => agent.status === "busy");
  if (filter === "unhealthy") return agents.filter((agent) => agent.health === "unhealthy");
  if (filter === "highest_workload") {
    const max = Math.max(0, ...agents.map((agent) => agent.activeConversations));
    return agents.filter((agent) => agent.activeConversations === max && max > 0);
  }
  return agents;
}
