import { type ReactNode, useMemo } from "react";
import { StatusBadge } from "../../components/status/StatusBadge";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import type { Tone } from "../../types/connection";
import { staffApi } from "../shared/staffApi";
import { usePolling } from "../shared/usePolling";

export function TabHeading({ title, text, actions }: { title: string; text: ReactNode; actions?: ReactNode }) {
  useDocumentTitle(title);
  return (
    <div className="eh-portal-heading eh-portal-heading--row">
      <div>
        <h1>{title}</h1>
        <p>{text}</p>
      </div>
      {actions && <div className="eh-row eh-wrap">{actions}</div>}
    </div>
  );
}

export interface Kpi {
  label: string;
  value: ReactNode;
  hint?: ReactNode;
  tone?: Tone;
}

/** A row of headline numbers the supervisor reads first. */
export function KpiStrip({ items, label }: { items: Kpi[]; label: string }) {
  return (
    <ul className="eh-kpis" aria-label={label}>
      {items.map((item) => (
        <li key={item.label} className={`eh-kpi eh-kpi--${item.tone ?? "neutral"}`}>
          <span className="eh-kpi__label">{item.label}</span>
          <span className="eh-kpi__value">{item.value}</span>
          {item.hint && <span className="eh-kpi__hint">{item.hint}</span>}
        </li>
      ))}
    </ul>
  );
}

export function Flag({ on, yes, no, toneOn = "warning", toneOff = "success" }: { on: boolean; yes: string; no: string; toneOn?: Tone; toneOff?: Tone }) {
  return <StatusBadge tone={on ? toneOn : toneOff}>{on ? yes : no}</StatusBadge>;
}

/** Customer ID -> name, from customer-service (staff can list the tenant's customers). */
export function useCustomerNames(token: string) {
  const customers = usePolling(() => staffApi.customers(token), 60_000, [token]);
  return useMemo(() => {
    const names = new Map((customers.data ?? []).map((c) => [c.id, c.name]));
    return (id: string) => names.get(id) ?? id;
  }, [customers.data]);
}

export function epochAgo(seconds: number | null | undefined): string {
  if (!seconds) return "never";
  const ago = Math.max(0, Math.round(Date.now() / 1000 - seconds));
  if (ago < 60) return `${ago}s ago`;
  if (ago < 3600) return `${Math.round(ago / 60)}m ago`;
  return `${Math.round(ago / 3600)}h ago`;
}
