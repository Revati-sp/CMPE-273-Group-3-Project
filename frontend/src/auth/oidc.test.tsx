import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { renderApp, stubFetch } from "../test/render";
import { AuthProvider, STORAGE_KEY, useAuth } from "./AuthContext";
import {
  PENDING_KEY,
  authorizationUrl,
  base64url,
  codeChallenge,
  endSessionUrl,
  finishSignIn,
  navigation,
  safeReturnTo,
  sessionFromTokens,
  type PendingSignIn,
} from "./oidc";

const VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
const CHALLENGE = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
const AUTHORITY = "http://localhost:18081/realms/engagehub";

afterEach(() => {
  vi.unstubAllEnvs();
});

function jwt(payload: Record<string, unknown>): string {
  const encode = (value: object) => base64url(new TextEncoder().encode(JSON.stringify(value)));
  return `${encode({ alg: "none" })}.${encode(payload)}.sig`;
}

function tokens(role: string, nonce = "nonce-1") {
  const exp = Math.floor(Date.now() / 1000) + 3600;
  const access = { sub: "cust-acme-dana", tenant_id: "acme", email: "dana@acme.example", name: "Dana Whitfield", role, exp };
  return { access_token: jwt(access), id_token: jwt({ ...access, nonce }) };
}

function pending(overrides: Partial<PendingSignIn> = {}): PendingSignIn {
  return {
    state: "state-1",
    nonce: "nonce-1",
    verifier: "verifier-1",
    storageKey: "engagehub.portal.customer",
    returnTo: "/customer",
    ...overrides,
  };
}

function Probe() {
  const { session } = useAuth();
  return <div>{session ? "in" : "out"}</div>;
}

describe("PKCE and the authorization request", () => {
  it("computes the S256 challenge from RFC 7636", async () => {
    expect(await codeChallenge(VERIFIER)).toBe(CHALLENGE);
  });

  it("asks the sign-in service to authenticate again and carries the challenge", () => {
    const url = new URL(authorizationUrl({
      authority: AUTHORITY,
      clientId: "engagehub-web",
      redirectUri: "http://localhost:18080/oauth/callback",
      state: "state-1",
      nonce: "nonce-1",
      challenge: CHALLENGE,
      loginHint: "alice@acme.example",
    }));
    expect(url.pathname).toBe("/realms/engagehub/protocol/openid-connect/auth");
    expect(url.searchParams.get("code_challenge_method")).toBe("S256");
    expect(url.searchParams.get("code_challenge")).toBe(CHALLENGE);
    expect(url.searchParams.get("prompt")).toBe("login");
    expect(url.searchParams.get("login_hint")).toBe("alice@acme.example");
    expect(url.searchParams.get("response_type")).toBe("code");
  });

  it("refuses a return path that would leave the site", () => {
    expect(safeReturnTo("/overview")).toBe("/overview");
    expect(safeReturnTo("//evil.example")).toBe("/");
    expect(safeReturnTo("https://evil.example")).toBe("/");
  });

  it("builds the end-session URL from the id token", () => {
    vi.stubEnv("VITE_OIDC_AUTHORITY", AUTHORITY);
    const url = new URL(endSessionUrl("id-token", "http://localhost:18080/customer"));
    expect(url.pathname).toBe("/realms/engagehub/protocol/openid-connect/logout");
    expect(url.searchParams.get("id_token_hint")).toBe("id-token");
    expect(url.searchParams.get("post_logout_redirect_uri")).toBe("http://localhost:18080/customer");
    expect(url.searchParams.get("client_id")).toBe("engagehub-web");
  });
});

describe("the callback", () => {
  it("rejects a callback whose state does not match, and does not store a session", async () => {
    sessionStorage.setItem(PENDING_KEY, JSON.stringify(pending()));
    const result = await finishSignIn(new URLSearchParams("code=abc&state=other"));
    expect(result).toMatchObject({ ok: false });
    expect(sessionStorage.getItem("engagehub.portal.customer")).toBeNull();
    expect(sessionStorage.getItem(PENDING_KEY)).toBeNull();
  });

  it("reports the sign-in service's error and keeps the person signed out", async () => {
    sessionStorage.setItem(PENDING_KEY, JSON.stringify(pending()));
    const result = await finishSignIn(new URLSearchParams("error=access_denied&error_description=Cancelled"));
    expect(result).toEqual({ ok: false, message: "Cancelled" });
  });

  it("stores the session and returns to the site that started sign-in", async () => {
    vi.stubEnv("VITE_OIDC_AUTHORITY", AUTHORITY);
    sessionStorage.setItem(PENDING_KEY, JSON.stringify(pending()));
    const fetchImpl = vi.fn(async (_url: string, init?: RequestInit) => {
      expect(String(init?.body)).toContain("code_verifier=verifier-1");
      return new Response(JSON.stringify(tokens("customer")), { status: 200 });
    });
    const result = await finishSignIn(new URLSearchParams("code=the-code&state=state-1"), fetchImpl as typeof fetch);
    expect(result).toEqual({ ok: true, returnTo: "/customer" });
    const stored = JSON.parse(sessionStorage.getItem("engagehub.portal.customer") ?? "null");
    expect(stored.session.user).toMatchObject({ id: "cust-acme-dana", role: "customer", tenant_id: "acme" });
    expect(stored.oidc).toBe(true);
    expect(fetchImpl).toHaveBeenCalledOnce();
  });

  it("does not sign a customer in to the agent site", async () => {
    vi.stubEnv("VITE_OIDC_AUTHORITY", AUTHORITY);
    sessionStorage.setItem(PENDING_KEY, JSON.stringify(pending({ storageKey: "engagehub.portal.agent", returnTo: "/human-agent/dashboard" })));
    const fetchImpl = vi.fn(async () => new Response(JSON.stringify(tokens("customer")), { status: 200 }));
    const result = await finishSignIn(new URLSearchParams("code=agent-code&state=state-1"), fetchImpl as typeof fetch);
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.message).toMatch(/customer account and cannot use the Human Agent Workspace/);
      expect(result.other?.id).toBe("customer");
    }
    expect(sessionStorage.getItem("engagehub.portal.agent")).toBeNull();
  });

  it("rejects an id token whose nonce was not the one we sent", async () => {
    vi.stubEnv("VITE_OIDC_AUTHORITY", AUTHORITY);
    sessionStorage.setItem(PENDING_KEY, JSON.stringify(pending()));
    const fetchImpl = async () => new Response(JSON.stringify(tokens("customer", "other-nonce")), { status: 200 });
    const result = await finishSignIn(new URLSearchParams("code=nonce-code&state=state-1"), fetchImpl);
    expect(result).toMatchObject({ ok: false, message: "Sign-in could not be verified. Start again." });
  });

  it("reads a known role, tenant and subject out of the access token", () => {
    const built = sessionFromTokens(tokens("agent"), "nonce-1");
    expect(built.session.user.role).toBe("agent");
    expect(built.expiresAt).toBeGreaterThan(Date.now());
  });
});

describe("the sign-in pages", () => {
  it("keeps the password form when no sign-in service is configured", async () => {
    stubFetch({ "tenant/tenants": [{ id: "acme", name: "Acme", description: "", brand_color: "" }] });
    renderApp("/human-agent/login");
    expect(await screen.findByLabelText("Password")).toBeInTheDocument();
    expect(screen.getByLabelText("Email")).toBeInTheDocument();
  });

  it("hides the password form and still offers demo mode when sign-in is configured", async () => {
    vi.stubEnv("VITE_OIDC_AUTHORITY", AUTHORITY);
    stubFetch({ "tenant/tenants": [] });
    renderApp("/overview");
    expect(await screen.findByRole("button", { name: "Sign in" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "alice@acme.example" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Explore in demo mode" })).toBeInTheDocument();
    expect(screen.queryByLabelText("Password")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Create an account/ })).not.toBeInTheDocument();
  });

  it("hides the portal password form and pre-fills the chosen account", async () => {
    vi.stubEnv("VITE_OIDC_AUTHORITY", AUTHORITY);
    const assign = vi.fn();
    vi.spyOn(navigation, "assign").mockImplementation(assign);
    stubFetch({ "tenant/tenants": [] });
    renderApp("/human-agent/login");
    expect(await screen.findByRole("button", { name: "Sign in" })).toBeInTheDocument();
    expect(screen.queryByLabelText("Password")).not.toBeInTheDocument();
    await userEvent.setup().click(screen.getByRole("button", { name: "alice@acme.example" }));
    expect(assign).toHaveBeenCalled();
    const url = new URL(String(assign.mock.calls[0][0]));
    expect(url.searchParams.get("login_hint")).toBe("alice@acme.example");
    expect(url.searchParams.get("prompt")).toBe("login");
    const saved = JSON.parse(sessionStorage.getItem(PENDING_KEY) ?? "null");
    expect(saved.storageKey).toBe("engagehub.portal.agent");
    expect(saved.returnTo).toBe("/human-agent/dashboard");
  });
});

describe("a stored sign-in", () => {
  it("drops a session whose access token has expired", () => {
    stubFetch({ "tenant/tenants": [] });
    sessionStorage.setItem(STORAGE_KEY, JSON.stringify({
      session: { token: "old", user: { id: "cust-acme-dana", tenant_id: "acme", email: "dana@acme.example", name: "Dana", role: "customer" } },
      demo: false,
      oidc: true,
      expiresAt: Date.now() - 1000,
    }));
    render(<AuthProvider><Probe /></AuthProvider>);
    expect(screen.getByText("out")).toBeInTheDocument();
    expect(sessionStorage.getItem(STORAGE_KEY)).toBeNull();
  });
});
