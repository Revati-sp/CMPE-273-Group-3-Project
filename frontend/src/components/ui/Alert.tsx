import type { ReactNode } from "react";
import { Icon, type IconName } from "../icons/Icon";

export type AlertTone = "info" | "success" | "warning" | "danger" | "demo";

const ICON: Record<AlertTone, IconName> = { info: "info", success: "check", warning: "alert", danger: "alert", demo: "layers" };

/** Inline banner. Danger alerts are announced immediately (role="alert"), others politely. */
export function Alert({ tone = "info", title, children, actions }: { tone?: AlertTone; title?: ReactNode; children?: ReactNode; actions?: ReactNode }) {
  return (
    <div className={`eh-alert eh-alert--${tone}`} role={tone === "danger" ? "alert" : "status"}>
      <Icon name={ICON[tone]} />
      <div className="eh-spacer">
        {title && <div className="eh-alert__title">{title}</div>}
        {children}
      </div>
      {actions}
    </div>
  );
}
