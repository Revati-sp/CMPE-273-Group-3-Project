import { useState } from "react";
import { PageHeader } from "../../../components/layout/PageHeader";
import { Alert } from "../../../components/ui/Alert";
import { Card } from "../../../components/ui/Card";
import { DemoControls, DemoResult, DemoTimeline } from "../components/demo/DemoControls";
import { applyDemoAction, DEMO_ACTIONS, INITIAL_DEMO } from "../services/demoControl";
import type { DemoAction, DemoState } from "../types";
import "../platform.css";

function pause(ms: number) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => window.setTimeout(resolve, ms));
}

/** Presentation controls at /demo. Every action is simulated in the browser. */
export function DemoCenterPage({ stepMs = 0 }: { stepMs?: number }) {
  const [pending, setPending] = useState<DemoAction | null>(null);
  const [state, setState] = useState<DemoState>(INITIAL_DEMO);

  async function run(action: DemoAction) {
    if (pending) return;
    setPending(action);
    await pause(stepMs);
    setState((current) => applyDemoAction(current, action));
    setPending(null);
  }

  return (
    <>
      <PageHeader
        title="Demo control center"
        description="A scripted walkthrough for the presentation. These buttons do not call the cluster."
        crumbs={[{ label: "EngageHub", to: "/overview" }, { label: "Platform" }, { label: "Demo" }]}
      />
      <div className="eh-stack">
        <Alert tone="demo" title="Simulation Mode">
          Every action on this page runs in the browser. Kubernetes was not asked to stop a pod, and no message was published to Kafka.
        </Alert>
        {state.failed && (
          <Alert tone="danger" title="Chat Service failed">
            Simulated failure. The map of this page marks Chat Service down until you reset. Kubernetes was not asked to stop a pod.
          </Alert>
        )}
        {pending && <p role="status">Running {DEMO_ACTIONS.find((action) => action.id === pending)?.label}…</p>}
        <Card title="Controls" id="demo-controls">
          <DemoControls pending={pending} onRun={run} />
        </Card>
        <div className="eh-grid">
          <Card title="Latest result" id="demo-latest">
            <DemoResult event={state.latest} />
          </Card>
          <Card title="Activity" id="demo-activity">
            <DemoTimeline events={state.events} />
          </Card>
        </div>
      </div>
    </>
  );
}
