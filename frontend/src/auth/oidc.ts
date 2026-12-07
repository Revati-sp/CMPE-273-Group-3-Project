/**
 * Authorization Code + PKCE (RFC 7636, S256) against the EngageHub sign-in service.
 *
 * The authority is baked in at build time (`VITE_OIDC_AUTHORITY`). When it is empty the
 * sign-in pages keep the email and password form, which is how the Kubernetes build and a
 * plain `npm run dev` behave. The password API itself is unchanged either way.
 */
import type { Session, User } from "../api";
import { PORTAL_LIST, type Portal } from "../portals/portals";

export const PENDING_KEY = "engagehub.oidc.pending";

const ROLES = new Set<User["role"]>(["customer", "agent", "admin"]);

export interface PendingSignIn {
  state: string;
  nonce: string;
  verifier: string;
  storageKey: string;
  returnTo: string;
}

export interface TokenResponse {
  access_token: string;
  id_token?: string;
}

export type SignInResult = { ok: true; returnTo: string } | { ok: false; message: string; other?: Portal };

export function authority(): string {
  return (import.meta.env.VITE_OIDC_AUTHORITY ?? "").replace(/\/$/, "");
}

export function clientId(): string {
  return import.meta.env.VITE_OIDC_CLIENT_ID || "engagehub-web";
}

export function oidcEnabled(): boolean {
  return authority().length > 0;
}

export function redirectUri(): string {
  return `${window.location.origin}/oauth/callback`;
}

/** Only same-site paths. Anything else would be an open redirect back from the sign-in service. */
export function safeReturnTo(path: string): string {
  if (!path.startsWith("/") || path.startsWith("//") || path.includes("\\") || path.includes("://")) return "/";
  return path;
}

export function base64url(bytes: Uint8Array): string {
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}

export async function codeChallenge(verifier: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier));
  return base64url(new Uint8Array(digest));
}

export function decodeJwt(token: string): Record<string, unknown> {
  const part = token.split(".")[1] ?? "";
  const padded = part.replaceAll("-", "+").replaceAll("_", "/") + "=".repeat((4 - (part.length % 4)) % 4);
  return JSON.parse(atob(padded)) as Record<string, unknown>;
}

export function authorizationUrl(input: {
  authority: string;
  clientId: string;
  redirectUri: string;
  state: string;
  nonce: string;
  challenge: string;
  loginHint?: string;
}): string {
  const url = new URL(`${input.authority.replace(/\/$/, "")}/protocol/openid-connect/auth`);
  const params: Record<string, string> = {
    response_type: "code",
    client_id: input.clientId,
    redirect_uri: input.redirectUri,
    scope: "openid profile email",
    state: input.state,
    nonce: input.nonce,
    code_challenge: input.challenge,
    code_challenge_method: "S256",
    // Always ask again, so a second tab can sign in as a different person.
    prompt: "login",
  };
  if (input.loginHint) params.login_hint = input.loginHint;
  for (const [key, value] of Object.entries(params)) url.searchParams.set(key, value);
  return url.toString();
}

export function endSessionUrl(idToken: string, postLogoutRedirectUri: string): string {
  const url = new URL(`${authority()}/protocol/openid-connect/logout`);
  url.searchParams.set("id_token_hint", idToken);
  url.searchParams.set("post_logout_redirect_uri", postLogoutRedirectUri);
  url.searchParams.set("client_id", clientId());
  return url.toString();
}

/** Indirection so tests can watch the redirect without replacing window.location. */
export const navigation = {
  assign(url: string) {
    window.location.assign(url);
  },
};

function randomToken(bytes: number): string {
  const raw = new Uint8Array(bytes);
  crypto.getRandomValues(raw);
  return base64url(raw);
}

export async function beginSignIn(input: { storageKey: string; returnTo: string; loginHint?: string }): Promise<void> {
  if (!oidcEnabled()) throw new Error("Single sign-on is not configured.");
  const verifier = randomToken(48);
  const pending: PendingSignIn = {
    state: randomToken(16),
    nonce: randomToken(16),
    verifier,
    storageKey: input.storageKey,
    returnTo: safeReturnTo(input.returnTo),
  };
  sessionStorage.setItem(PENDING_KEY, JSON.stringify(pending));
  navigation.assign(
    authorizationUrl({
      authority: authority(),
      clientId: clientId(),
      redirectUri: redirectUri(),
      state: pending.state,
      nonce: pending.nonce,
      challenge: await codeChallenge(verifier),
      loginHint: input.loginHint,
    }),
  );
}

export function sessionFromTokens(tokens: TokenResponse, nonce: string): { session: Session; expiresAt: number; idToken: string } {
  if (tokens.id_token && decodeJwt(tokens.id_token).nonce !== nonce) {
    throw new Error("Sign-in could not be verified. Start again.");
  }
  const claims = decodeJwt(tokens.access_token);
  const role = String(claims.role ?? "");
  if (!ROLES.has(role as User["role"]) || !claims.sub || !claims.tenant_id || !claims.exp) {
    throw new Error("This account is not set up for EngageHub.");
  }
  return {
    session: {
      token: tokens.access_token,
      user: {
        id: String(claims.sub),
        tenant_id: String(claims.tenant_id),
        email: String(claims.email ?? claims.preferred_username ?? ""),
        name: String(claims.name ?? ""),
        role: role as User["role"],
      },
    },
    expiresAt: Number(claims.exp) * 1000,
    idToken: tokens.id_token ?? "",
  };
}

function portalForReturn(returnTo: string): Portal | undefined {
  return PORTAL_LIST.find((portal) => returnTo === portal.base || returnTo.startsWith(`${portal.base}/`) || returnTo === portal.loginPath);
}

function article(role: string): string {
  return /^[aeiou]/i.test(role) ? "an" : "a";
}

/** One exchange per query string, so React's development double-render does not spend the code twice. */
const inflight = new Map<string, Promise<SignInResult>>();

export function finishSignIn(query: URLSearchParams, fetchImpl: typeof fetch = fetch): Promise<SignInResult> {
  const key = query.toString();
  const existing = inflight.get(key);
  if (existing) return existing;
  const promise = exchange(query, fetchImpl).finally(() => inflight.delete(key));
  inflight.set(key, promise);
  return promise;
}

async function exchange(query: URLSearchParams, fetchImpl: typeof fetch): Promise<SignInResult> {
  const described = query.get("error_description");
  if (query.get("error")) return { ok: false, message: described || "Sign-in was cancelled." };
  const raw = sessionStorage.getItem(PENDING_KEY);
  sessionStorage.removeItem(PENDING_KEY);
  if (!raw) return { ok: false, message: "This sign-in link has already been used. Start again." };
  let pending: PendingSignIn;
  try {
    pending = JSON.parse(raw) as PendingSignIn;
  } catch {
    return { ok: false, message: "Sign-in could not be verified. Start again." };
  }
  const code = query.get("code");
  if (!code || query.get("state") !== pending.state) return { ok: false, message: "Sign-in could not be verified. Start again." };
  let tokens: TokenResponse;
  try {
    const response = await fetchImpl(`${authority()}/protocol/openid-connect/token`, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({
        grant_type: "authorization_code",
        code,
        redirect_uri: redirectUri(),
        client_id: clientId(),
        code_verifier: pending.verifier,
      }),
    });
    if (!response.ok) return { ok: false, message: "Sign-in could not be completed. Start again." };
    tokens = (await response.json()) as TokenResponse;
  } catch {
    return { ok: false, message: "Sign-in could not be completed. Start again." };
  }
  let built: ReturnType<typeof sessionFromTokens>;
  try {
    built = sessionFromTokens(tokens, pending.nonce);
  } catch (error) {
    return { ok: false, message: (error as Error).message };
  }
  const returnTo = safeReturnTo(pending.returnTo);
  const portal = portalForReturn(returnTo);
  if (portal && !portal.roles.includes(built.session.user.role)) {
    const other = PORTAL_LIST.find((candidate) => candidate.roles.includes(built.session.user.role));
    const { email, role } = built.session.user;
    return { ok: false, message: `${email} is ${article(role)} ${role} account and cannot use the ${portal.name}.`, other };
  }
  sessionStorage.setItem(
    pending.storageKey,
    JSON.stringify({ session: built.session, demo: false, oidc: true, expiresAt: built.expiresAt, idToken: built.idToken }),
  );
  return { ok: true, returnTo };
}
