import { sourceMark } from "../../format";
import type { SummaryMetric } from "../../types";

/** The twelve operations totals. Sample figures say so in the hint. */
export function SummaryCards({ metrics }: { metrics: SummaryMetric[] }) {
  return (
    <div className="eh-ops-summary">
      {metrics.map((metric) => (
        <article key={metric.id} className="eh-metric" id={`metric-${metric.id}`}>
          <p className="eh-metric__value">{metric.value}</p>
          <h3 className="eh-metric__label">{metric.label}</h3>
          <p className="eh-metric__hint">
            <span className={`eh-source eh-source--${metric.source}`}>{sourceMark(metric.source)}</span>
            {metric.hint}
          </p>
        </article>
      ))}
    </div>
  );
}
