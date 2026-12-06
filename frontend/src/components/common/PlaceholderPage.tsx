import { Link } from "react-router-dom";
import type { AppRoute } from "../../navigation/routes";
import { Icon } from "../icons/Icon";
import { PageHeader } from "../layout/PageHeader";
import { StatusBadge } from "../status/StatusBadge";
import { Card } from "../ui/Card";
import { EmptyState } from "./States";

/** A page that another component branch will deliver. Says so plainly; shows no fake data. */
export function PlaceholderPage({ route }: { route: AppRoute }) {
  return (
    <>
      <PageHeader actions={<StatusBadge tone="neutral">Coming in a later branch</StatusBadge>} />
      <Card>
        <EmptyState icon={route.icon} title={`${route.label} is not built yet`}>
          This page will be added by another component branch. The navigation, layout and shared components it will use are
          already in place.
        </EmptyState>
        {route.planned && (
          <div className="eh-stack-sm" style={{ maxWidth: 560, margin: "0 auto" }}>
            <h2 className="eh-card__title">Planned for this page</h2>
            <ul className="eh-stack-sm" style={{ margin: 0, paddingLeft: 20 }}>
              {route.planned.map((item) => <li key={item}>{item}</li>)}
            </ul>
            {route.classic && (
              <p className="eh-muted eh-small" style={{ marginTop: 8 }}>
                Available today:{" "}
                {route.classic.map((link, index) => (
                  <span key={link.path}>
                    {index > 0 && ", "}
                    <Link to={link.path}>
                      {link.label} <Icon name="layers" size={13} />
                    </Link>
                  </span>
                ))}
              </p>
            )}
          </div>
        )}
      </Card>
    </>
  );
}
