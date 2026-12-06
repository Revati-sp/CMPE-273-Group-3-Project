import { Card } from "../../../../components/ui/Card";
import { MESSAGE_FLOW } from "../../services/architectureCatalog";
import type { ArchComponent } from "../../types";

const STATUS = { healthy: "Healthy", failed: "Failed", unknown: "Not checked" };

/** Detail for the component the user clicked. */
export function ComponentDetail({ component }: { component: ArchComponent }) {
  return (
    <Card title={component.name} subtitle={STATUS[component.status]} id="architecture-detail">
      <dl className="eh-kv">
        <dt>What it does</dt>
        <dd>{component.summary}</dd>
        <dt>Technology</dt>
        <dd>{component.technology}</dd>
        <dt>Communicates with</dt>
        <dd>{component.talksTo.join(", ")}</dd>
        <dt>Example data</dt>
        <dd>{component.example}</dd>
        <dt>If it fails</dt>
        <dd>{component.failure}</dd>
        <dt>Where it is running</dt>
        <dd>{component.runtimeNote}</dd>
      </dl>
    </Card>
  );
}

/** The presentation walkthrough of one customer message. */
export function MessageFlow() {
  return (
    <section aria-labelledby="message-flow-title">
      <h2 id="message-flow-title">What happens when a customer sends a message?</h2>
      <ol className="eh-arch-flow">
        {MESSAGE_FLOW.map((step) => <li key={step}>{step}</li>)}
      </ol>
    </section>
  );
}
