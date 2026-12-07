import type { ReactNode } from "react";
import { Link, Navigate, useLocation } from "react-router-dom";
import { AuthProvider, useAuth } from "../auth/AuthContext";
import { EmptyState } from "../components/common/States";
import { Button } from "../components/ui/Button";
import { PortalLogin, portalForRole } from "./PortalLogin";
import { PortalShell } from "./PortalShell";
import { PORTALS, type PortalId } from "./portals";
import "./portals.css";

/**
 * One EngageHub site: its own sign-in page (at ``portal.loginPath``) and its own session (kept
 * under ``portal.storageKey``), then its shell and pages. Signed-out visitors are sent to the
 * sign-in page and come back to the page they asked for. ``allowDemo`` lets the customer site
 * fall back to the clearly labelled in-browser chat simulation.
 */
export function PortalApp({ id, children, allowDemo = false }: { id: PortalId; children?: ReactNode; allowDemo?: boolean }) {
  const portal = PORTALS[id];
  return (
    <AuthProvider storageKey={portal.storageKey}>
      <PortalGate id={id} allowDemo={allowDemo}>{children}</PortalGate>
    </AuthProvider>
  );
}

function PortalGate({ id, children, allowDemo }: { id: PortalId; children?: ReactNode; allowDemo: boolean }) {
  const portal = PORTALS[id];
  const { session, demo, login, logout, startDemo } = useAuth();
  const location = useLocation();
  const onLoginPage = location.pathname === portal.loginPath;
  const from = (location.state as { from?: string } | null)?.from;

  if (onLoginPage) {
    const returnTo = from && from.startsWith(portal.base) ? from : portal.base;
    if (session) return <Navigate to={returnTo} replace />;
    return <PortalLogin portal={portal} returnTo={returnTo} onLogin={login} onDemo={allowDemo ? () => startDemo("acme") : undefined} />;
  }
  if (!session) return <Navigate to={portal.loginPath} replace state={{ from: location.pathname }} />;
  if (!demo && !portal.roles.includes(session.user.role)) {
    const other = portalForRole(session.user.role);
    return (
      <PortalShell portal={portal}>
        <EmptyState icon="shield" title={`This account cannot use the ${portal.name}`} action={<Button onClick={logout}>Sign in with another account</Button>}>
          {session.user.email} is signed in as {session.user.role}. {other && <Link to={other.base}>Open the {other.name}</Link>}
        </EmptyState>
      </PortalShell>
    );
  }
  return <PortalShell portal={portal}>{children}</PortalShell>;
}
