import { dataLabel } from "../../services/analyticsApi";
import type { AnalyticsPanel } from "../../types";

/** Numbers, bars, and tables. Each panel names where its figures came from. */
export function AnalyticsCharts({ panels }: { panels: AnalyticsPanel[] }) {
  return (
    <div className="eh-platform-panels">
      {panels.map((panel) => {
        const max = Math.max(1, ...(panel.points ?? []).map((point) => point.value));
        return (
          <section key={panel.id} className="eh-chart" aria-labelledby={`panel-${panel.id}-title`} id={`panel-${panel.id}`}>
            <h3 id={`panel-${panel.id}-title`} className="eh-chart__title">{panel.title}</h3>
            <p className={`eh-source eh-source--${panel.label}`}>{dataLabel(panel.label)}</p>
            <p className="eh-muted eh-small">{panel.hint}</p>
            {panel.value && <p className="eh-metric__value">{panel.value}</p>}
            {panel.points && panel.points.length > 0 && (
              <ul className="eh-chart__bars">
                {panel.points.map((point) => (
                  <li key={point.label} className="eh-chart__row">
                    <span className="eh-chart__name">{point.label}</span>
                    <span className="eh-meter-track"><span className="eh-meter" style={{ width: `${(point.value / max) * 100}%` }} /></span>
                    <span className="eh-chart__value">{point.value}</span>
                  </li>
                ))}
              </ul>
            )}
            {panel.rows && panel.rows.length > 0 && (
              <table className="eh-platform-table">
                <caption className="eh-sr">{panel.title}</caption>
                <thead><tr><th>Name</th><th>Count</th></tr></thead>
                <tbody>
                  {panel.rows.map((row) => (
                    <tr key={row.label}><td>{row.label}</td><td>{row.value}</td></tr>
                  ))}
                </tbody>
              </table>
            )}
            {panel.empty && <p>No rows for this filter.</p>}
          </section>
        );
      })}
    </div>
  );
}
