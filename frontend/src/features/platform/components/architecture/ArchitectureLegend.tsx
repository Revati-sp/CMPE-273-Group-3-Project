import { LEGEND } from "../../services/architectureCatalog";
import type { ArchEdge } from "../../types";

/** Colour and line key for the map. */
export function ArchitectureLegend() {
  return (
    <ul className="eh-arch-legend" aria-label="Architecture legend">
      {LEGEND.map((item) => (
        <li key={item.id}>
          <span className={`eh-arch-swatch eh-arch-swatch--${item.swatch}`} aria-hidden="true" />
          {item.text}
        </li>
      ))}
    </ul>
  );
}

/** How the components talk, using the same line styles as the legend. */
export function ArchitectureEdges({ edges }: { edges: ArchEdge[] }) {
  return (
    <ul className="eh-arch-edges" aria-label="Communication types">
      {edges.map((edge) => (
        <li key={`${edge.from}-${edge.to}-${edge.via}`} className={edge.async ? "eh-arch-edge--async" : "eh-arch-edge--sync"}>
          <span>{edge.from}</span>
          <span className="eh-arch-edge__via">{edge.via}</span>
          <span>{edge.to}</span>
        </li>
      ))}
    </ul>
  );
}
