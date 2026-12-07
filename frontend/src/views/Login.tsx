import { type FormEvent, useEffect, useState } from "react";
import { api, type Session, type Tenant } from "../api";
import { STORAGE_KEY } from "../auth/AuthContext";
import { oidcEnabled } from "../auth/oidc";
import { SsoSignIn } from "../auth/SsoSignIn";
import { Logo } from "../components/layout/Logo";
import { Alert } from "../components/ui/Alert";
import { Button } from "../components/ui/Button";
import { Card } from "../components/ui/Card";
import { SelectField, TextField } from "../components/ui/Field";
import { ThemeToggle } from "../theme/ThemeToggle";

const DEMO_ACCOUNTS: Record<string, [string, string][]> = {
  acme: [["Customer", "dana@acme.example"], ["VIP customer", "vic@acme.example"], ["Agent", "alice@acme.example"], ["Agent", "bob@acme.example"], ["Admin", "admin@acme.example"]],
  globex: [["Customer", "sam@globex.example"], ["VIP customer", "val@globex.example"], ["Agent", "carol@globex.example"], ["Agent", "dave@globex.example"], ["Admin", "admin@globex.example"]],
};

const CONSOLE_ACCOUNTS = Object.entries(DEMO_ACCOUNTS).flatMap(([tenant, rows]) =>
  rows.map(([role, email]) => ({ email, label: `${tenant} · ${role}` })),
);

/**
 * Sign in. With a sign-in service configured, this continues there (Authorization Code + PKCE)
 * and the password is typed on that page. Otherwise it uses POST /api/auth/login and
 * /api/auth/register. "Explore in demo mode" needs no backend; it is offered prominently when
 * the backend cannot be reached.
 */
export function Login({ onLogin, onDemo, preferredTenant = "" }: { onLogin: (session: Session) => void; onDemo: (tenantId?: string) => void; preferredTenant?: string }) {
  const [tenants, setTenants] = useState<Tenant[]>([]);
  const [tenantId, setTenantId] = useState(preferredTenant);
  const [mode, setMode] = useState<"login" | "register">("login");
  const [email, setEmail] = useState("");
  const [name, setName] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [backendDown, setBackendDown] = useState(false);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    api<Tenant[]>("tenant/tenants")
      .then((list) => {
        setTenants(list);
        setTenantId((current) => current || list[0]?.id || "");
      })
      .catch(() => setBackendDown(true));
  }, []);

  async function submit(event: FormEvent) {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      const body = mode === "login" ? { tenant_id: tenantId, email, password } : { tenant_id: tenantId, email, password, name };
      const result = await api(`auth/${mode}`, { body });
      onLogin({ token: result.access_token, user: result.user });
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="eh-auth">
      <section className="eh-auth__hero">
        <Logo tagline />
        <div className="eh-stack">
          <h1 className="eh-auth__headline">Customer conversations that survive server failures.</h1>
          <p style={{ maxWidth: 460, color: "#b8e6df" }}>
            Every message is sequenced, stored before it is acknowledged, and replayed after a reconnect, whichever Chat Service pod
            picks the conversation up.
          </p>
        </div>
        <p className="eh-small" style={{ color: "#7fb9b2" }}>CMPE-273 · Distributed Systems</p>
      </section>
      <section className="eh-auth__panel">
        <div className="eh-auth__form eh-stack">
          <div className="eh-theme-row"><ThemeToggle /></div>
          {backendDown && (
            <Alert tone="warning" title="The EngageHub backend is not reachable">
              Start it with <code>docker compose up</code>, or explore the interface in demo mode with simulated data.
            </Alert>
          )}
          {oidcEnabled() ? (
            <Card title="Sign in" subtitle={<>Continues to the EngageHub sign-in service. The demo password there is <code>engagehub-demo</code>.</>}>
              <SsoSignIn storageKey={STORAGE_KEY} returnTo="/overview" accounts={CONSOLE_ACCOUNTS} />
            </Card>
          ) : (
          <Card title={mode === "login" ? "Sign in" : "Create an account"} subtitle="Use your EngageHub account">
            <form className="eh-stack" onSubmit={submit}>
              <SelectField label="Business" value={tenantId} onChange={(e) => setTenantId(e.target.value)} required disabled={tenants.length === 0}>
                {tenants.length === 0 && <option value="">No tenants available</option>}
                {tenants.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
              </SelectField>
              {mode === "register" && <TextField label="Name" value={name} onChange={(e) => setName(e.target.value)} required autoComplete="name" />}
              <TextField label="Email" type="email" value={email} onChange={(e) => setEmail(e.target.value)} required autoComplete="username" />
              <TextField
                label="Password"
                type="password"
                value={password}
                minLength={mode === "register" ? 8 : undefined}
                onChange={(e) => setPassword(e.target.value)}
                required
                autoComplete={mode === "login" ? "current-password" : "new-password"}
              />
              {error && <Alert tone="danger">{error}</Alert>}
              <Button type="submit" variant="primary" loading={busy} disabled={!tenantId}>{mode === "login" ? "Sign in" : "Create account"}</Button>
              <Button variant="ghost" onClick={() => { setMode(mode === "login" ? "register" : "login"); setError(""); }}>
                {mode === "login" ? "New customer? Create an account" : "Already registered? Sign in"}
              </Button>
            </form>
          </Card>
          )}
          <Card title="Explore without a backend" subtitle="Simulated data, clearly labelled as demo">
            <Button variant={backendDown ? "primary" : "secondary"} icon="layers" onClick={() => onDemo(tenantId || "acme")}>Explore in demo mode</Button>
          </Card>
          {!oidcEnabled() && DEMO_ACCOUNTS[tenantId] && (
            <Card title="Demo accounts" subtitle={<>Password <code>engagehub-demo</code>. Select one to fill the form.</>}>
              <ul className="eh-stack-sm" style={{ margin: 0, padding: 0, listStyle: "none" }}>
                {DEMO_ACCOUNTS[tenantId].map(([role, address]) => (
                  <li key={address} className="eh-row" style={{ justifyContent: "space-between" }}>
                    <Button variant="ghost" size="sm" onClick={() => { setMode("login"); setEmail(address); setPassword("engagehub-demo"); }}>{address}</Button>
                    <span className="eh-muted eh-small">{role}</span>
                  </li>
                ))}
              </ul>
            </Card>
          )}
        </div>
      </section>
    </div>
  );
}
