import type { MetricChart } from "../../types";

/** Bar indicators for the operations series. Each bar is labelled, so colour is not the only signal. */
export function MetricCharts({ charts }: { charts: MetricChart[] }) {
  return (
    <div className="eh-ops-charts">
      {charts.map((chart) => {
        const max = Math.max(1, ...chart.points.map((point) => point.value));
        return (
          <section key={chart.id} className="eh-chart" aria-labelledby={`chart-${chart.id}`}>
            <h3 id={`chart-${chart.id}`} className="eh-chart__title">{chart.label}</h3>
            <p className="eh-muted eh-small">
              {chart.source === "live" ? "From the operations APIs." : "Sample series. Not read from a metrics API."}
            </p>
            <ul className="eh-chart__bars">
              {chart.points.map((point) => (
                <li key={point.label} className="eh-chart__row">
                  <span className="eh-chart__name">{point.label}</span>
                  <span className="eh-meter-track">
                    <span
                      className={`eh-meter ${point.tone ? `eh-meter--${point.tone}` : ""}`}
                      style={{ width: `${(point.value / max) * 100}%` }}
                    />
                  </span>
                  <span className="eh-chart__value">{point.value} {chart.unit}</span>
                </li>
              ))}
            </ul>
          </section>
        );
      })}
    </div>
  );
}
