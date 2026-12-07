import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { Alert } from "../components/ui/Alert";
import { Card } from "../components/ui/Card";
import { finishSignIn, type SignInResult } from "./oidc";

/**
 * Where the sign-in service sends the browser back. On success the session is stored for the
 * site that started the sign-in, then the browser loads that site fresh so it reads the session.
 */
export function OAuthCallback() {
  const [result, setResult] = useState<Extract<SignInResult, { ok: false }> | null>(null);

  useEffect(() => {
    let active = true;
    finishSignIn(new URLSearchParams(window.location.search)).then((next) => {
      if (!active) return;
      if (next.ok) {
        window.location.replace(next.returnTo);
        return;
      }
      setResult(next);
    });
    return () => {
      active = false;
    };
  }, []);

  return (
    <div className="eh-auth">
      <section className="eh-auth__panel">
        <div className="eh-auth__form eh-stack">
          <Card title="Sign in" subtitle="EngageHub">
            {result ? (
              <div className="eh-stack">
                <Alert tone="danger">
                  {result.message}
                  {result.other && <> Use the <Link to={result.other.base}>{result.other.name}</Link> instead.</>}
                </Alert>
                <Link to="/">Back to EngageHub sites</Link>
              </div>
            ) : (
              <p>Signing you in…</p>
            )}
          </Card>
        </div>
      </section>
    </div>
  );
}
