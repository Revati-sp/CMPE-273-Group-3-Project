/**
 * Every page of the application shell, in navigation order. The sidebar, the breadcrumbs, the
 * page titles and the router all read this list (docs/frontend.md, "Adding a page").
 *
 * ``status: "planned"`` renders a placeholder that says which component branch will deliver
 * the page. To deliver one: build it under src/features/<area>/, register its component in
 * src/pages/registry.tsx, and set ``status: "available"`` here.
 */
import type { IconName } from "../components/icons/Icon";

export type RouteStatus = "available" | "planned";

export interface AppRoute {
  path: string;
  label: string;
  icon: IconName;
  section: "Workspace" | "Agents" | "Platform";
  description: string;
  status: RouteStatus;
  /** For planned pages: what the page will show. */
  planned?: string[];
  /** For planned pages: existing classic screens that cover part of it today. */
  classic?: { path: string; label: string }[];
}

export const ROUTES: AppRoute[] = [
  {
    path: "/overview",
    label: "Overview",
    icon: "overview",
    section: "Workspace",
    description: "Where each part of EngageHub lives, and the state of your session.",
    status: "available",
  },
  {
    path: "/customer-chat",
    label: "Customer chat",
    icon: "chat",
    section: "Workspace",
    description: "Talk to support live, with delivery, replay and recovery made visible.",
    status: "planned",
    planned: ["Live conversation over the Chat Service WebSocket", "Sequence numbers, delivery and acknowledgement states", "Reconnect, replay and session recovery status"],
    classic: [{ path: "/classic/support", label: "Classic support chat" }],
  },
  {
    path: "/agent-routing",
    label: "Agent routing",
    icon: "routing",
    section: "Agents",
    description: "How each customer message is routed to a virtual agent.",
    status: "planned",
    planned: ["Intent detection and routing decisions per message", "Virtual agent workers and their queues", "Escalations from virtual agents to people"],
  },
  {
    path: "/human-agent",
    label: "Human agent",
    icon: "headset",
    section: "Agents",
    description: "The support agent's queue and conversation workspace.",
    status: "planned",
    planned: ["Queue of conversations waiting for a person", "Accept, transfer and resolve", "Customer context and internal notes"],
    classic: [{ path: "/classic/agent", label: "Classic agent console" }],
  },
  {
    path: "/operations",
    label: "Operations",
    icon: "operations",
    section: "Platform",
    description: "Service health, Kafka consumers and replicas.",
    status: "planned",
    planned: ["Service health and readiness", "Kafka consumer lag and dead letters", "Chat Service replicas and their sessions"],
    classic: [{ path: "/classic/admin", label: "Classic administration" }],
  },
  {
    path: "/session-recovery",
    label: "Session recovery",
    icon: "recovery",
    section: "Platform",
    description: "Ownership handovers, replays and fencing across Chat Service pods.",
    status: "planned",
    planned: ["Handover timeline per conversation", "Replay and duplicate statistics", "Failure demonstrations"],
    classic: [{ path: "/classic/replay-demo", label: "Reply stream replay demo" }],
  },
  {
    path: "/architecture",
    label: "Architecture",
    icon: "architecture",
    section: "Platform",
    description: "How the services, Kafka, Redis and PostgreSQL fit together.",
    status: "planned",
    planned: ["Interactive service map", "Message flow from customer to agent and back", "Where each guarantee comes from"],
  },
  {
    path: "/analytics",
    label: "Analytics",
    icon: "analytics",
    section: "Platform",
    description: "Conversation volume, resolution and satisfaction.",
    status: "planned",
    planned: ["Conversations and messages over time", "Resolution and escalation rates", "Customer ratings"],
  },
];

export const SECTIONS: AppRoute["section"][] = ["Workspace", "Agents", "Platform"];

export function routeFor(pathname: string): AppRoute | undefined {
  return ROUTES.find((route) => pathname === route.path || pathname.startsWith(`${route.path}/`));
}
