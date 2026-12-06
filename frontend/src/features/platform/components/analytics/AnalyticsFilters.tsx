import { SelectField } from "../../../../components/ui/Field";
import type { AnalyticsFilter } from "../../types";

const RANGES: { value: AnalyticsFilter["range"]; label: string }[] = [
  { value: "15m", label: "Last 15 minutes" },
  { value: "1h", label: "Last hour" },
  { value: "24h", label: "Last 24 hours" },
  { value: "7d", label: "Last 7 days" },
];

const AGENTS = [
  ["all", "All agents"],
  ["product_advisor", "Product Advisor"],
  ["order_tracking", "Order Tracking"],
  ["returns_refunds", "Returns and Refunds"],
  ["billing", "Billing"],
  ["technical_support", "Technical Support"],
  ["faq", "FAQ"],
  ["complaint_management", "Complaint Management"],
  ["supervisor", "Supervisor"],
] as const;

const EVENTS = [
  ["all", "All events"],
  ["customer_message", "Customer message"],
  ["agent_message", "Agent message"],
  ["human_message", "Human message"],
  ["system_message", "System message"],
] as const;

const SERVICES = [
  ["all", "All services"],
  ["analytics", "Analytics Service"],
  ["orchestrator", "Agent Orchestrator"],
  ["human-agent", "Human-Agent Service"],
  ["kafka", "Kafka"],
  ["chat", "Chat Service"],
  ["virtual-agent", "Virtual-Agent Service"],
  ["gateway", "API Gateway"],
  ["audit", "Audit Service"],
] as const;

/** Time, tenant, agent, event, and service filters. */
export function AnalyticsFilters({ filter, tenants, onChange }: {
  filter: AnalyticsFilter;
  tenants: { id: string; name: string }[];
  onChange: (next: AnalyticsFilter) => void;
}) {
  return (
    <div className="eh-platform-filters">
      <SelectField label="Time range" value={filter.range} onChange={(event) => onChange({ ...filter, range: event.target.value as AnalyticsFilter["range"] })}>
        {RANGES.map((range) => <option key={range.value} value={range.value}>{range.label}</option>)}
      </SelectField>
      <SelectField label="Tenant" value={filter.tenant} onChange={(event) => onChange({ ...filter, tenant: event.target.value })}>
        {tenants.map((tenant) => <option key={tenant.id} value={tenant.id}>{tenant.name}</option>)}
      </SelectField>
      <SelectField label="Agent type" value={filter.agent} onChange={(event) => onChange({ ...filter, agent: event.target.value })}>
        {AGENTS.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </SelectField>
      <SelectField label="Event type" value={filter.event} onChange={(event) => onChange({ ...filter, event: event.target.value })}>
        {EVENTS.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </SelectField>
      <SelectField label="Service" value={filter.service} onChange={(event) => onChange({ ...filter, service: event.target.value })}>
        {SERVICES.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
      </SelectField>
    </div>
  );
}
