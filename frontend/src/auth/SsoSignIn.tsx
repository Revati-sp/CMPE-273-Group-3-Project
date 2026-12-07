import { useState } from "react";
import { Alert } from "../components/ui/Alert";
import { Button } from "../components/ui/Button";
import { beginSignIn } from "./oidc";

/**
 * The sign-in action used when a sign-in service is configured. The password is typed on that
 * service's page, not here. An account button only pre-fills the email (`login_hint`).
 */
export function SsoSignIn({
  storageKey,
  returnTo,
  accounts,
  listClassName = "eh-stack-sm",
}: {
  storageKey: string;
  returnTo: string;
  accounts: { email: string; label: string }[];
  listClassName?: string;
}) {
  const [error, setError] = useState("");

  function start(loginHint?: string) {
    setError("");
    beginSignIn({ storageKey, returnTo, loginHint }).catch((error: unknown) => setError(error instanceof Error ? error.message : "Sign-in could not be started."));
  }

  return (
    <div className="eh-stack">
      <Button variant="primary" onClick={() => start()}>Sign in</Button>
      {error && <Alert tone="danger">{error}</Alert>}
      {accounts.length > 0 && (
        <ul className={listClassName} style={{ margin: 0, padding: 0, listStyle: "none" }}>
          {accounts.map((account) => (
            <li key={account.email} className="eh-row" style={{ justifyContent: "space-between" }}>
              <Button variant="ghost" size="sm" onClick={() => start(account.email)}>{account.email}</Button>
              <span className="eh-muted eh-small">{account.label}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
