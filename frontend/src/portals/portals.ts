/**
 * The separate EngageHub sites. Each has its own address, sign-in, session and layout, and
 * accepts only its own kind of account. Supervisors sign in with admin accounts: the backend
 * has no separate supervisor role, and admins already have staff access everywhere.
 */
import type { IconName } from "../components/icons/Icon";

export type PortalId = "customer" | "agent" | "supervisor";

export interface PortalNavItem {
  to: string;
  label: string;
  icon: IconName;
}

export interface Portal {
  id: PortalId;
  name: string;
  tagline: string;
  description: string;
  /** Where the site starts after sign-in. */
  base: string;
  /** The site's own sign-in address. */
  loginPath: string;
  roles: readonly string[];
  icon: IconName;
  storageKey: string;
  nav: PortalNavItem[];
  /** Mock accounts shown on the sign-in page (password engagehub-demo). */
  accounts: { email: string; label: string }[];
}

export const MOCK_PASSWORD = "engagehub-demo";

export const PORTALS: Record<PortalId, Portal> = {
  customer: {
    id: "customer",
    name: "Customer Support",
    tagline: "Get help from our assistants and support team",
    description: "Chat with the virtual assistants. If they cannot help, a human agent joins the same chat.",
    base: "/customer",
    loginPath: "/customer/login",
    roles: ["customer"],
    icon: "chat",
    storageKey: "engagehub.portal.customer",
    nav: [
      { to: "/customer", label: "Chat with support", icon: "chat" },
      { to: "/customer/orders", label: "My orders", icon: "package" },
    ],
    accounts: [
      { email: "customer1@acme.example", label: "Customer One" },
      { email: "customer2@acme.example", label: "Customer Two (VIP)" },
      { email: "dana@acme.example", label: "Dana Whitfield" },
      { email: "vic@acme.example", label: "Vic Sandoval (VIP)" },
    ],
  },
  agent: {
    id: "agent",
    name: "Human Agent Workspace",
    tagline: "For Alice and Bob, the human support agents",
    description: "Set your availability, accept conversations the virtual agents hand over, and chat live with the customer.",
    base: "/human-agent/dashboard",
    loginPath: "/human-agent/login",
    roles: ["agent"],
    icon: "headset",
    storageKey: "engagehub.portal.agent",
    nav: [{ to: "/human-agent/dashboard", label: "Dashboard", icon: "inbox" }],
    accounts: [
      { email: "alice@acme.example", label: "Alice Morgan" },
      { email: "bob@acme.example", label: "Bob Reyes" },
    ],
  },
  supervisor: {
    id: "supervisor",
    name: "Supervisor Console",
    tagline: "Monitor and manage virtual agents, human agents and the customer queue",
    description: "See that the virtual agents are working, manage Alice and Bob, and follow every customer conversation and the human queue.",
    base: "/supervisor",
    loginPath: "/supervisor/login",
    roles: ["admin"],
    icon: "shield",
    storageKey: "engagehub.portal.supervisor",
    nav: [
      { to: "/supervisor/virtual-agents", label: "Virtual Agents", icon: "routing" },
      { to: "/supervisor/human-agents", label: "Human Agents", icon: "headset" },
      { to: "/supervisor/conversations", label: "Customer Queue / Conversations", icon: "chat" },
    ],
    accounts: [{ email: "supervisor@acme.example", label: "Support Supervisor" }],
  },
};

export const PORTAL_LIST: Portal[] = [PORTALS.customer, PORTALS.agent, PORTALS.supervisor];
