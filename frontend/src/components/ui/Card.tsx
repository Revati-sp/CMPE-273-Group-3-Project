import type { HTMLAttributes, ReactNode } from "react";

export interface CardProps extends Omit<HTMLAttributes<HTMLElement>, "title"> {
  title?: ReactNode;
  subtitle?: ReactNode;
  /** Rendered at the right of the header, for example buttons or a badge. */
  actions?: ReactNode;
  footer?: ReactNode;
  /** Body without padding, for tables and lists that run edge to edge. */
  flush?: boolean;
  interactive?: boolean;
  as?: "section" | "article" | "div" | "aside";
}

/** Rounded surface with an optional header, body and footer. Titled cards are labelled regions. */
export function Card({ title, subtitle, actions, footer, flush, interactive, as: Tag = "section", className = "", children, ...rest }: CardProps) {
  const headingId = rest.id ? `${rest.id}-title` : undefined;
  return (
    <Tag
      className={`eh-card ${interactive ? "eh-card--interactive" : ""} ${className}`}
      aria-labelledby={title && headingId ? headingId : undefined}
      {...rest}
    >
      {(title || actions) && (
        <header className="eh-card__header">
          <div className="eh-spacer">
            {title && <h2 id={headingId} className="eh-card__title">{title}</h2>}
            {subtitle && <p className="eh-card__subtitle">{subtitle}</p>}
          </div>
          {actions}
        </header>
      )}
      <div className={`eh-card__body ${flush ? "eh-card__body--flush" : ""}`}>{children}</div>
      {footer && <footer className="eh-card__footer">{footer}</footer>}
    </Tag>
  );
}
