/**
 * Architecture board.
 *
 * Demo mode is entirely simulated, including one red Notification Service so the legend
 * is visible. Live mode marks a service healthy when its public API answers (including
 * 401/403, which still means the process is up) and failed on a network error or 5xx.
 * Kafka, Redis, PostgreSQL, and Kubernetes have no browser health route.
 */
import { ApiError, api } from "../../../api";
import type { ArchComponent, ArchitectureBoard, ArchStatus } from "../types";
import { demoComponents, EDGES } from "./architectureCatalog";

interface Probe {
  status: number;
}

const PATHS = {
  orchestrator: "orchestrator/agents/availability",
  human: "human/queue",
  notification: "notification/notifications/unread-count",
  analytics: "analytics/analytics/overview?days=1",
  audit: "audit/audit?limit=1",
  session: "session/conversations?limit=1",
} as const;

const PROBE_FOR: Record<string, keyof typeof PATHS> = {
  orchestrator: "orchestrator",
  "human-queue": "human",
  notification: "notification",
  analytics: "analytics",
  audit: "audit",
  chat: "session",
  postgresql: "session",
};

const DEMO_DETAIL = "Demo Mode. No service was called. Colours and the failed Notification Service are a sample for the legend. Kubernetes was not asked to stop anything.";
const UNREACHABLE_DETAIL = "Demo Mode. The service APIs were not reachable, so this map is simulated. Kubernetes was not asked to stop anything.";
const LIVE_DETAIL = "Services that answered an API call are marked running locally. Kafka, Redis, PostgreSQL, and Kubernetes have no health route through the gateway, so they stay unmarked. Nothing on this page stops a pod.";

async function probe(path: string, token: string): Promise<Probe> {
  try {
    await api(path, { token });
    return { status: 200 };
  } catch (error) {
    if (error instanceof ApiError) return { status: error.status };
    return { status: 0 };
  }
}

function statusFor(result: Probe | undefined): ArchStatus {
  if (!result) return "unknown";
  if (result.status === 0 || result.status >= 500) return "failed";
  if (result.status > 0) return "healthy";
  return "unknown";
}

export function applyProbes(components: ArchComponent[], probes: Record<string, Probe>): ArchComponent[] {
  return components.map((component) => {
    if (component.id === "customers" || component.id === "frontend") {
      return { ...component, status: "healthy", runtime: "local", runtimeNote: "Running in this browser." };
    }
    if (component.id === "gateway") {
      const answered = Object.values(probes).some((item) => item.status > 0);
      return answered
        ? { ...component, status: "healthy", runtime: "local", runtimeNote: "Running locally. API calls came back through the gateway." }
        : { ...component, status: "failed", runtime: "local", runtimeNote: "No API call got an HTTP response." };
    }
    const key = PROBE_FOR[component.id];
    if (!key) {
      return {
        ...component,
        status: "unknown",
        runtime: "not-exposed",
        runtimeNote: "Not exposed to the browser. The gateway does not forward this dependency's health.",
      };
    }
    const result = probes[key];
    const status = statusFor(result);
    return {
      ...component,
      status,
      runtime: "local",
      runtimeNote: status === "healthy"
        ? "Running locally. The service answered an API call."
        : status === "failed"
          ? "The API call failed. This page did not stop the pod."
          : "Not checked.",
    };
  });
}

export async function loadArchitecture(demo: boolean, token: string): Promise<ArchitectureBoard> {
  const components = demoComponents();
  if (demo) return { mode: "demo", detail: DEMO_DETAIL, components, edges: EDGES };
  const entries = await Promise.all(
    (Object.keys(PATHS) as (keyof typeof PATHS)[]).map(async (key) => [key, await probe(PATHS[key], token)] as const),
  );
  const probes = Object.fromEntries(entries) as Record<string, Probe>;
  const statuses = Object.values(probes).map((item) => item.status);
  if (statuses.every((status) => status === 0)) {
    return { mode: "demo", detail: UNREACHABLE_DETAIL, components, edges: EDGES };
  }
  if (statuses.every((status) => status === 401 || status === 403)) {
    throw new ApiError(403, "This account cannot read architecture status.");
  }
  return { mode: "live", detail: LIVE_DETAIL, components: applyProbes(components, probes), edges: EDGES };
}
