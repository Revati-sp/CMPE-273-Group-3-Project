import type { DemoChatServer } from "../../chat/live/DemoChatServer";
import { Alert } from "../../components/ui/Alert";
import { Button } from "../../components/ui/Button";
import { Card } from "../../components/ui/Card";

/** Demo mode only: trigger the failures that the real system recovers from. */
export function DemoControls({ server }: { server: DemoChatServer }) {
  return (
    <Card title="Demo controls" subtitle="Simulate failures in the in-browser server">
      <div className="eh-stack-sm">
        <Alert tone="demo">These act on the simulated server only. To test the real platform, run scripts/chaos/live_chat_failover.py against the stack.</Alert>
        <Button icon="unplug" onClick={() => server.simulatePodFailure()}>Simulate a Chat Service pod failure</Button>
        <Button icon="copy" onClick={() => server.simulateDuplicateDelivery()}>Deliver the last message twice</Button>
      </div>
    </Card>
  );
}
