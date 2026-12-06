import type { ReactNode } from "react";
import { Icon, type IconName } from "../icons/Icon";

/** Nothing to show yet, with an explanation and optionally a next step. */
export function EmptyState({ icon = "inbox", title, children, action }: { icon?: IconName; title: string; children?: ReactNode; action?: ReactNode }) {
  return (
    <div className="eh-state">
      <span className="eh-state__icon"><Icon name={icon} size={26} /></span>
      <h3 className="eh-state__title">{title}</h3>
      {children && <p className="eh-state__text">{children}</p>}
      {action}
    </div>
  );
}

/** Something is loading. Announced to screen readers once. */
export function LoadingState({ label = "Loading…", lines = 0 }: { label?: string; lines?: number }) {
  return (
    <div className="eh-state" role="status" aria-live="polite">
      <span className="eh-spinner" aria-hidden="true" />
      <span className="eh-muted">{label}</span>
      {lines > 0 && (
        <div style={{ width: "min(420px, 100%)" }} className="eh-stack-sm" aria-hidden="true">
          {Array.from({ length: lines }, (_, index) => <div key={index} className="eh-skeleton" style={{ width: `${90 - index * 12}%` }} />)}
        </div>
      )}
    </div>
  );
}

/** Something failed. Says what happened and offers a retry when one can help. */
export function ErrorState({ title = "Something went wrong", children, onRetry, retryLabel = "Try again" }: {
  title?: string;
  children?: ReactNode;
  onRetry?: () => void;
  retryLabel?: string;
}) {
  return (
    <div className="eh-state eh-state--error" role="alert">
      <span className="eh-state__icon"><Icon name="alert" size={26} /></span>
      <h3 className="eh-state__title">{title}</h3>
      {children && <p className="eh-state__text">{children}</p>}
      {onRetry && (
        <button type="button" className="eh-btn eh-btn--secondary" onClick={onRetry}>
          <Icon name="refresh" size={17} />
          {retryLabel}
        </button>
      )}
    </div>
  );
}
