/**
 * Page components for routes marked "available" in src/navigation/routes.ts. A route without
 * an entry here renders <PlaceholderPage>.
 */
import type { ComponentType } from "react";
import { AgentRoutingPage } from "../features/agent-console/pages/AgentRouting";
import { HumanAgentPage } from "../features/agent-console/pages/HumanAgent";
import { CustomerChatPage } from "../features/customer-chat/CustomerChatPage";
import { OperationsPage } from "../features/operations/pages/Operations";
import { SessionRecoveryPage } from "../features/operations/pages/SessionRecovery";
import { AnalyticsPage } from "../features/platform/pages/Analytics";
import { ArchitecturePage } from "../features/platform/pages/Architecture";
import { DemoCenterPage } from "../features/platform/pages/DemoCenter";
import { OverviewPage } from "./OverviewPage";

export const PAGES: Record<string, ComponentType> = {
  "/overview": OverviewPage,
  "/customer-chat": CustomerChatPage,
  "/agent-routing": AgentRoutingPage,
  "/human-agent": HumanAgentPage,
  "/operations": OperationsPage,
  "/session-recovery": SessionRecoveryPage,
  "/architecture": ArchitecturePage,
  "/analytics": AnalyticsPage,
  "/demo": DemoCenterPage,
};
