import { StatusBadge } from "../../../../components/status/StatusBadge";
import { Card } from "../../../../components/ui/Card";
import { HEALTH_LABEL, sourceMark } from "../../format";
import type { HealthStatus, ServiceHealth } from "../../types";

const TONE: Record<HealthStatus, "success" | "warning" | "danger" | "neutral"> = {
  healthy: "success",
  warning: "warning",
  down: "danger",
  unavailable: "neutral",
};

/** One card per platform dependency. Colour repeats the status word. */
export function ServiceHealthGrid({ services }: { services: ServiceHealth[] }) {
  return (
    <div className="eh-ops-services">
      {services.map((service) => (
        <Card
          key={service.id}
          id={`service-${service.id}`}
          className={`eh-health eh-health--${service.status}`}
          title={service.name}
          actions={<StatusBadge tone={TONE[service.status]}>{HEALTH_LABEL[service.status]}</StatusBadge>}
        >
          <dl className="eh-kv">
            <dt>Replicas</dt>
            <dd>{service.replicas}</dd>
            <dt>Last heartbeat</dt>
            <dd>{service.lastHeartbeat}</dd>
            <dt>Request count</dt>
            <dd>{service.requestCount}</dd>
            <dt>Error count</dt>
            <dd>{service.errorCount}</dd>
            <dt>Current activity</dt>
            <dd>{service.activity}</dd>
            <dt>Restart count</dt>
            <dd>{service.restarts}</dd>
          </dl>
          <p className="eh-metric__hint">
            <span className={`eh-source eh-source--${service.source}`}>{sourceMark(service.source)}</span>
          </p>
        </Card>
      ))}
    </div>
  );
}
