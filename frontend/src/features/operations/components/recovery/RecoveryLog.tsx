/** Event log for the handover walkthrough. */
export function RecoveryLog({ events }: { events: string[] }) {
  return (
    <div role="log" aria-label="Recovery activity" aria-live="polite">
      <h3 className="eh-chart__title">Live recovery activity</h3>
      {events.length === 0 ? (
        <p className="eh-muted">No recovery events yet. Start the demo to connect the customer.</p>
      ) : (
        <ul className="eh-activity">
          {events.map((event) => (
            <li key={event} className="eh-activity__item eh-activity__item--info">{event}</li>
          ))}
        </ul>
      )}
    </div>
  );
}
