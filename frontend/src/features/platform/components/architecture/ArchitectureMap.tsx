import type { ArchComponent } from "../../types";

const KIND = { ui: "User interface", application: "Application service", infrastructure: "Infrastructure" };
const STATUS = { healthy: "Healthy", failed: "Failed", unknown: "Not checked" };

/** One node on the architecture map. */
export function ArchitectureMap({ components, selectedId, onSelect, layout }: {
  components: ArchComponent[];
  selectedId: string;
  onSelect: (id: string) => void;
  layout: "stacked" | "wide";
}) {
  return (
    <div className="eh-arch-map" id="architecture-map" data-layout={layout}>
      {components.map((component) => (
        <button
          key={component.id}
          type="button"
          className={`eh-arch-node eh-arch-node--${component.kind} eh-arch-node--${component.status} ${component.id === selectedId ? "eh-arch-node--selected" : ""}`}
          aria-pressed={component.id === selectedId}
          onClick={() => onSelect(component.id)}
        >
          <span className="eh-arch-node__name">{component.name}</span>
          <span className="eh-arch-node__meta">{KIND[component.kind]} · {STATUS[component.status]}</span>
        </button>
      ))}
    </div>
  );
}
