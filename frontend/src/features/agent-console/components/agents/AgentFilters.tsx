import { Button } from "../../../../components/ui/Button";
import type { AgentFilter } from "../../types";

const FILTERS: { id: AgentFilter; label: string }[] = [
  { id: "all", label: "All agents" },
  { id: "available", label: "Available agents" },
  { id: "busy", label: "Busy agents" },
  { id: "unhealthy", label: "Unhealthy agents" },
  { id: "highest_workload", label: "Highest workload" },
];

/** One-at-a-time filters for the virtual-agent board. */
export function AgentFilters({ value, counts, onChange }: {
  value: AgentFilter;
  counts: Record<AgentFilter, number>;
  onChange: (filter: AgentFilter) => void;
}) {
  return (
    <div className="eh-row" role="group" aria-label="Filter agents">
      {FILTERS.map((filter) => (
        <Button
          key={filter.id}
          size="sm"
          variant={value === filter.id ? "primary" : "secondary"}
          aria-pressed={value === filter.id}
          onClick={() => onChange(filter.id)}
        >
          {filter.label} ({counts[filter.id]})
        </Button>
      ))}
    </div>
  );
}
