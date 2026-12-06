/**
 * Virtual-agent board.
 *
 * The only read API is GET /api/orchestrator/agents/availability, which returns
 * live worker heartbeats per agent type. Conversation counts, latency and the
 * routing walkthrough stay in the browser.
 */
import { ApiError, api } from "../../../api";
import type { AgentBoard, AgentId } from "../types";
import { applyLiveWorkers, buildDemoAgents } from "./agentCatalog";

const DEMO_DETAIL = "Demo Mode. The orchestrator was not called. Worker counts, health and activity on these cards are sample data.";
const LIVE_DETAIL = "Worker replica counts and health are from the agent orchestrator. Status, conversation counts, response times, last activity and the routing walkthrough are sample data, marked on each card.";
const UNREACHABLE_DETAIL = "Demo Mode. The orchestrator availability API is not reachable, so this board is sample data.";

export async function loadAgentBoard(demo: boolean, token: string): Promise<AgentBoard> {
  const agents = buildDemoAgents();
  if (demo) return { mode: "demo", detail: DEMO_DETAIL, agents };
  try {
    const availability = await api<Partial<Record<AgentId, { live_workers?: number }>>>("orchestrator/agents/availability", { token });
    return {
      mode: "live",
      detail: LIVE_DETAIL,
      agents: agents.map((agent) => {
        const live = availability[agent.id]?.live_workers;
        return typeof live === "number" ? applyLiveWorkers(agent, live) : agent;
      }),
    };
  } catch (error) {
    if (error instanceof ApiError && (error.status === 401 || error.status === 403)) throw error;
    return { mode: "demo", detail: UNREACHABLE_DETAIL, agents };
  }
}
