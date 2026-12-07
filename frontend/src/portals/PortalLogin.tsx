import { type FormEvent, useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { api, type Session, type Tenant } from "../api";
import { oidcEnabled } from "../auth/oidc";
import { SsoSignIn } from "../auth/SsoSignIn";
import { Icon } from "../components/icons/Icon";
import { Alert } from "../components/ui/Alert";
import { Button } from "../components/ui/Button";
import { Card } from "../components/ui/Card";
import { SelectField, TextField } from "../components/ui/Field";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { ThemeToggle } from "../theme/ThemeToggle";
import { MOCK_PASSWORD, PORTAL_LIST, type Portal } from "./portals";

/** Which site an account belongs to, for the "wrong site" message. */
export function portalForRole(role: string): Portal | undefined {
  return PORTAL_LIST.find((p) => p.roles.includes(role));
}

/**
 * The sign-in page of one site. With a sign-in service configured, the password is typed there
 * and this page only accepts that site's kind of account. Otherwise it posts to /api/auth/login.
 * Anyone signed in as the wrong kind of account is pointed to their own site.
 */
export function PortalLogin({ portal, onLogin, onDemo, returnTo }: { portal: Portal; onLogin: (session: Session) => void; onDemo?: () => void; returnTo?: string }) {
  useDocumentTitle(`Sign in · ${portal.name}`);
  const [tenants, setTenants] = useState<Tenant[]>([]);
  const [tenantId, setTenantId] = useState("");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<{ text: string; other?: Portal } | null>(null);
  const [backendDown, setBackendDown] = useState(false);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    api<Tenant[]>("tenant/tenants")
      .then((list) => {
        setTenants(list);
        setTenantId((current) => current || list.find((t) => t.id === "acme")?.id || list[0]?.id || "");
      })
      .catch(() => setBackendDown(true));
  }, []);

  async function submit(event: FormEvent) {
    event.preventDefault();
    setBusy(true);
    setError(null);
    try {
      const result = await api("auth/login", { body: { tenant_id: tenantId, email, password } });
      const session: Session = { token: result.access_token, user: result.user };
      if (!portal.roles.includes(session.user.role)) {
        const other = portalForRole(session.user.role);
        setError({ text: `${session.user.email} is ${article(session.user.role)} ${session.user.role} account and cannot use the ${portal.name}.`, other });
        return;
      }
      onLogin(session);
    } catch (e) {
      setError({ text: (e as Error).message });
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className={`eh-portal-login eh-portal--${portal.id}`} data-portal={portal.id}>
      <section className="eh-portal-login__hero">
        <Link to="/" className="eh-portal-login__home"><Icon name="layers" size={16} /> EngageHub sites</Link>
        <div className="eh-portal-login__brand">
          <span className="eh-portal-login__icon" aria-hidden="true"><Icon name={portal.icon} size={28} /></span>
          <div>
            <p className="eh-portal-login__eyebrow">EngageHub</p>
            <h1 className="eh-portal-login__title">{portal.name}</h1>
          </div>
        </div>
        <p className="eh-portal-login__text">{portal.description}</p>
      </section>
      <section className="eh-portal-login__panel">
        <div className="eh-portal-login__form eh-stack">
          <div className="eh-theme-row"><ThemeToggle /></div>
          {backendDown && (
            <Alert tone="warning" title="The EngageHub backend is not reachable">
              Start it with <code>docker compose up --build -d</code>.{onDemo && " You can also try the chat in demo mode with simulated replies."}
            </Alert>
          )}
          {oidcEnabled() ? (
            <Card title={`Sign in to the ${portal.name}`} subtitle={<>Continues to the EngageHub sign-in service. The demo password there is <code>{MOCK_PASSWORD}</code>.</>}>
              <SsoSignIn storageKey={portal.storageKey} returnTo={returnTo || portal.base} accounts={portal.accounts} listClassName="eh-stack-sm eh-portal-accounts" />
            </Card>
          ) : (
          <Card title={`Sign in to the ${portal.name}`} subtitle={portal.tagline}>
            <form className="eh-stack" onSubmit={submit}>
              <SelectField label="Business" value={tenantId} onChange={(e) => setTenantId(e.target.value)} required disabled={tenants.length === 0}>
                {tenants.length === 0 && <option value="">No businesses available</option>}
                {tenants.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
              </SelectField>
              <TextField label="Email" type="email" value={email} onChange={(e) => setEmail(e.target.value)} required autoComplete="username" />
              <TextField label="Password" type="password" value={password} onChange={(e) => setPassword(e.target.value)} required autoComplete="current-password" />
              {error && (
                <Alert tone="danger">
                  {error.text}
                  {error.other && <> Use the <Link to={error.other.base}>{error.other.name}</Link> instead.</>}
                </Alert>
              )}
              <Button type="submit" variant="primary" loading={busy} disabled={!tenantId}>Sign in</Button>
            </form>
          </Card>
          )}
          {onDemo && (
            <Card title="No backend running?" subtitle="Simulated replies, clearly labelled as demo">
              <Button variant={backendDown ? "primary" : "secondary"} icon="layers" onClick={onDemo}>Try the chat in demo mode</Button>
            </Card>
          )}
          {!oidcEnabled() && (
          <Card title="Mock accounts" subtitle={<>Business Acme Outdoors, password <code>{MOCK_PASSWORD}</code>. Select one to fill the form.</>}>
            <ul className="eh-stack-sm eh-portal-accounts">
              {portal.accounts.map((account) => (
                <li key={account.email}>
                  <Button variant="ghost" size="sm" onClick={() => { setEmail(account.email); setPassword(MOCK_PASSWORD); setError(null); }}>{account.email}</Button>
                  <span className="eh-muted eh-small">{account.label}</span>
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

function article(role: string): string {
  return /^[aeiou]/i.test(role) ? "an" : "a";
}
