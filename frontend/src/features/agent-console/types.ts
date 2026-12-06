/** Shared types for the virtual-agent routing page and the human-agent console. */

export const AGENT_IDS = [
  "product_advisor",
  "order_tracking",
  "returns_refunds",
  "billing",
  "technical_support",
  "faq",
  "complaint_management",
  "supervisor",
] as const;

export type AgentId = (typeof AGENT_IDS)[number];

export type AgentStatus = "available" | "busy" | "offline";
export type AgentHealth = "healthy" | "degraded" | "unhealthy";
export type DataSource = "sample" | "live";

/** One virtual agent card. Activity totals are always sample data: no service exposes them. */
export interface VirtualAgent {
  id: AgentId;
  name: string;
  description: string;
  topic: string;
  status: AgentStatus;
  statusSource: DataSource;
  activeConversations: number;
  messagesProcessed: number;
  averageResponseMs: number;
  replicas: number;
  replicasSource: DataSource;
  health: AgentHealth;
  healthSource: DataSource;
  lastActivity: string;
}

export type AgentFilter = "all" | "available" | "busy" | "unhealthy" | "highest_workload";

export const ROUTING_STATES = [
  ["waiting", "Waiting"],
  ["classifying", "Classifying"],
  ["routed", "Routed"],
  ["processing", "Processing"],
  ["responded", "Responded"],
  ["escalated", "Escalated"],
  ["failed", "Failed"],
] as const;

export type RoutingState = (typeof ROUTING_STATES)[number][0];

export type TerminalState = "responded" | "escalated" | "failed";

/** Result of the in-browser walkthrough. It is never a claim that Kafka routed the message. */
export interface RouteSimulation {
  intent: string;
  confidence: number;
  sentiment: number;
  agentId: AgentId;
  classifiedAgentId: AgentId;
  state: TerminalState;
  reason: string;
  response: string;
}

export interface AgentBoard {
  mode: "demo" | "live";
  detail: string;
  agents: VirtualAgent[];
}

export type HumanStatus = "available" | "busy" | "offline";

export interface HumanAgentProfile {
  id: string;
  name: string;
  status: HumanStatus;
  languages: string[];
  skills: string[];
  max_concurrent?: number;
  active_conversations?: number;
}

export interface QueueEntry {
  conversation_id: string;
  customer_id: string;
  customerName?: string;
  status: string;
  priority: number;
  reason: string;
  intent: string;
  language: string;
  sentiment: number;
  tier: string;
  summary: string;
  handler: string;
  frustrated: boolean;
  position?: number;
  estimated_wait_seconds?: number;
  enqueued_at?: string | null;
  assigned_at?: string | null;
}

export interface TranscriptLine {
  id: string;
  sender: string;
  senderType: string;
  text: string;
}

export interface OrderInfo {
  id: string;
  status: string;
  total: number;
  payment_status?: string;
  estimated_delivery?: string | null;
  items?: { name: string; qty: number }[];
}

export interface ConversationDetail {
  customerName: string;
  tier: string;
  language: string;
  summary: string;
  messages: TranscriptLine[];
  orders: OrderInfo[];
  products: { name: string; detail: string }[];
}

export interface InternalNote {
  id: string;
  author: string;
  text: string;
  created_at: string;
}

export interface HumanBoard {
  mode: "demo" | "live";
  detail: string;
  me: HumanAgentProfile;
  colleagues: HumanAgentProfile[];
  waiting: QueueEntry[];
  offers: QueueEntry[];
  assigned: QueueEntry[];
  resolved: QueueEntry[];
  details: Record<string, ConversationDetail>;
  notes: Record<string, InternalNote[]>;
}
