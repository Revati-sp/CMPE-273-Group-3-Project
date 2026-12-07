/**
 * Who is signed in, and whether the app runs against the real backend or in demo mode.
 *
 * A real session comes from the sign-in service (Authorization Code + PKCE, src/auth/oidc.ts)
 * or, when that is not configured, from POST /api/auth/login. Either way it is kept in
 * sessionStorage. Demo mode needs no backend: it signs in a fictional customer and every page
 * that would talk to the backend uses clearly labelled simulated data instead.
 */
import { createContext, type ReactNode, useCallback, useContext, useEffect, useMemo, useState } from "react";
import { api, type Session, type Tenant } from "../api";
import { endSessionUrl, oidcEnabled } from "./oidc";

export const STORAGE_KEY = "engagehub.session";

export const DEMO_TENANTS: Tenant[] = [
  { id: "acme", name: "Acme Outdoor", description: "Outdoor gear (demo data)", brand_color: "#0f766e" },
  { id: "globex", name: "Globex Electronics", description: "Consumer electronics (demo data)", brand_color: "#0f766e" },
];

export interface AuthState {
  session: Session | null;
  /** True when no backend is used: data on screen is simulated. */
  demo: boolean;
  tenants: Tenant[];
  tenant: Tenant | null;
  login(session: Session): void;
  logout(): void;
  startDemo(tenantId?: string): void;
  /** Demo mode only: switch tenant without signing in again. */
  switchDemoTenant(tenantId: string): void;
  /** Tenant to preselect on the sign-in form (after switching tenants). */
  preferredTenant: string;
  setPreferredTenant(tenantId: string): void;
}

const AuthContext = createContext<AuthState | null>(null);

interface Stored {
  session: Session;
  demo: boolean;
  /** Set when the session came from the sign-in service, so signing out ends that session too. */
  oidc?: boolean;
  expiresAt?: number;
  idToken?: string;
}

function load(key: string): Stored | null {
  try {
    const raw = JSON.parse(sessionStorage.getItem(key) ?? "null");
    if (!raw) return null;
    const stored: Stored = "session" in raw ? raw : { session: raw, demo: false }; // older builds stored the session alone
    if (typeof stored.expiresAt === "number" && stored.expiresAt <= Date.now()) {
      save(key, null);
      return null;
    }
    return stored;
  } catch {
    return null;
  }
}

function save(key: string, value: Stored | null) {
  try {
    if (value) sessionStorage.setItem(key, JSON.stringify(value));
    else sessionStorage.removeItem(key);
  } catch {
    // Storage is optional: the session then lasts until the page reloads.
  }
}

export function demoSession(tenantId = "acme"): Session {
  const tenant = DEMO_TENANTS.find((t) => t.id === tenantId) ?? DEMO_TENANTS[0];
  return {
    token: "",
    user: { id: `demo-customer-${tenant.id}`, tenant_id: tenant.id, email: `dana@${tenant.id}.example`, name: "Dana Whitfield", role: "customer" },
  };
}

/**
 * ``storageKey`` keeps separate sign-ins apart: each portal (customer, agent, supervisor) uses
 * its own key, so one browser tab can hold a different user per site.
 */
export function AuthProvider({ children, initial, storageKey = STORAGE_KEY }: { children: ReactNode; initial?: Stored | null; storageKey?: string }) {
  const [state, setState] = useState<Stored | null>(() => (initial === undefined ? load(storageKey) : initial));
  const [tenants, setTenants] = useState<Tenant[]>([]);
  const [preferredTenant, setPreferredTenant] = useState("");
  const demo = state?.demo ?? false;

  useEffect(() => {
    if (demo) {
      setTenants(DEMO_TENANTS);
      return;
    }
    let cancelled = false;
    api<Tenant[]>("tenant/tenants")
      .then((list) => !cancelled && setTenants(list))
      .catch(() => !cancelled && setTenants([]));
    return () => {
      cancelled = true;
    };
  }, [demo]);

  const login = useCallback((session: Session) => {
    const next = { session, demo: false };
    save(storageKey, next);
    setState(next);
  }, [storageKey]);
  const logout = useCallback(() => {
    const current = state;
    save(storageKey, null);
    setState(null);
    if (current?.oidc && current.idToken && oidcEnabled()) {
      window.location.assign(endSessionUrl(current.idToken, `${window.location.origin}${window.location.pathname}`));
    }
  }, [state, storageKey]);
  const startDemo = useCallback((tenantId?: string) => {
    const next = { session: demoSession(tenantId), demo: true };
    save(storageKey, next);
    setState(next);
  }, [storageKey]);
  const switchDemoTenant = useCallback((tenantId: string) => {
    const next = { session: demoSession(tenantId), demo: true };
    save(storageKey, next);
    setState(next);
  }, [storageKey]);

  const value = useMemo<AuthState>(() => {
    const session = state?.session ?? null;
    const known = tenants.find((t) => t.id === session?.user.tenant_id);
    const tenant = session ? known ?? { id: session.user.tenant_id, name: session.user.tenant_id, description: "", brand_color: "" } : null;
    return { session, demo, tenants, tenant, login, logout, startDemo, switchDemoTenant, preferredTenant, setPreferredTenant };
  }, [state, demo, tenants, login, logout, startDemo, switchDemoTenant, preferredTenant]);

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthState {
  const value = useContext(AuthContext);
  if (!value) throw new Error("useAuth must be used inside <AuthProvider>");
  return value;
}
