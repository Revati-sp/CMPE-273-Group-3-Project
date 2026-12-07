import type { ReactNode } from "react";
import { Link, NavLink } from "react-router-dom";
import { useAuth } from "../auth/AuthContext";
import { Icon } from "../components/icons/Icon";
import { StatusBadge } from "../components/status/StatusBadge";
import { Button } from "../components/ui/Button";
import { ThemeToggle } from "../theme/ThemeToggle";
import type { Portal } from "./portals";

const ROLE_LABEL: Record<string, string> = { customer: "Customer", agent: "Human agent", admin: "Supervisor" };

/** The frame of one site: its own header, navigation and signed-in user. */
export function PortalShell({ portal, children }: { portal: Portal; children: ReactNode }) {
  const { session, tenant, demo, logout } = useAuth();
  const user = session?.user;
  return (
    <div className={`eh-portal eh-portal--${portal.id}`} data-portal={portal.id}>
      <a className="eh-skip-link" href="#eh-portal-main">Skip to content</a>
      <header className="eh-portal__bar">
        <Link to={portal.base} className="eh-portal__brand" aria-label={`${portal.name} home`}>
          <span className="eh-portal__brand-icon" aria-hidden="true"><Icon name={portal.icon} size={20} /></span>
          <span className="eh-portal__brand-text">
            <span className="eh-portal__brand-eyebrow">EngageHub</span>
            <span className="eh-portal__brand-name">{portal.name}</span>
          </span>
        </Link>
        <nav className="eh-portal__nav" aria-label={`${portal.name} navigation`}>
          {portal.nav.map((item) => (
            <NavLink key={item.to} to={item.to} end={item.to === portal.base} className={({ isActive }) => `eh-portal__tab${isActive ? " is-active" : ""}`}>
              <Icon name={item.icon} size={16} />
              <span>{item.label}</span>
            </NavLink>
          ))}
        </nav>
        <div className="eh-portal__user">
          {demo && <StatusBadge tone="demo" dot={false}>Demo mode</StatusBadge>}
          {user && (
            <span className="eh-portal__who">
              <span className="eh-portal__who-name">{user.name}</span>
              <span className="eh-portal__who-role">{ROLE_LABEL[user.role] ?? user.role} · {tenant?.name ?? user.tenant_id}</span>
            </span>
          )}
          <ThemeToggle />
          <Button size="sm" variant="ghost" icon="logout" onClick={logout}>Sign out</Button>
        </div>
      </header>
      <main id="eh-portal-main" className="eh-portal__main" tabIndex={-1}>{children}</main>
    </div>
  );
}
