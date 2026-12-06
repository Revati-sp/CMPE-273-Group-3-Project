import type { ReactNode } from "react";
import { useLocation } from "react-router-dom";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import { routeFor } from "../../navigation/routes";
import { Breadcrumbs, type Crumb } from "./Breadcrumbs";

/**
 * Page title block: breadcrumbs, the page's <h1>, a description and actions. Without props it
 * takes the title, section and description from the current route in routes.ts.
 */
export function PageHeader({ title, description, actions, crumbs }: { title?: string; description?: ReactNode; actions?: ReactNode; crumbs?: Crumb[] }) {
  const { pathname } = useLocation();
  const route = routeFor(pathname);
  const heading = title ?? route?.label ?? "EngageHub";
  useDocumentTitle(heading);
  const trail = crumbs ?? [
    { label: "EngageHub", to: "/overview" },
    ...(route ? [{ label: route.section }] : []),
    { label: heading },
  ];
  return (
    <div className="eh-page-header">
      <div className="eh-page-header__text">
        <Breadcrumbs items={trail} />
        <h1 className="eh-page-header__title">{heading}</h1>
        {(description ?? route?.description) && <p className="eh-page-header__description">{description ?? route?.description}</p>}
      </div>
      {actions && <div className="eh-row">{actions}</div>}
    </div>
  );
}
