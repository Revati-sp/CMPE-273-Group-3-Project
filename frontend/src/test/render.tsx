/** Render helpers: the app's providers around a MemoryRouter, with a chosen session. */
import { render } from "@testing-library/react";
import type { ReactElement } from "react";
import { MemoryRouter } from "react-router-dom";
import { AppProviders, AppRoutes } from "../App";
import type { Session } from "../api";
import { demoSession } from "../auth/AuthContext";

export const CUSTOMER: Session = {
  token: "jwt-customer",
  user: { id: "cust-acme-dana", tenant_id: "acme", email: "dana@acme.example", name: "Dana Whitfield", role: "customer" },
};

export function signIn(session: Session | null, demo = false): void {
  if (session) sessionStorage.setItem("engagehub.session", JSON.stringify({ session, demo }));
}

export function signInDemo(tenantId = "acme"): void {
  signIn(demoSession(tenantId), true);
}

/** The whole application at ``path`` (routes, shell and providers). */
export function renderApp(path = "/overview") {
  return render(
    <AppProviders>
      <MemoryRouter initialEntries={[path]}>
        <AppRoutes />
      </MemoryRouter>
    </AppProviders>,
  );
}

/** One element inside the providers and a router at ``path``. */
export function renderWithProviders(ui: ReactElement, path = "/") {
  return render(
    <AppProviders>
      <MemoryRouter initialEntries={[path]}>{ui}</MemoryRouter>
    </AppProviders>,
  );
}

/** A fetch stub answering by path suffix; anything else is a 404. */
export function stubFetch(routes: Record<string, unknown | ((init?: RequestInit) => unknown)>, fallbackStatus = 404) {
  const calls: { url: string; init?: RequestInit }[] = [];
  const fetchMock = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    calls.push({ url, init });
    const key = Object.keys(routes).find((suffix) => url.endsWith(suffix) || url.includes(`${suffix}?`));
    if (key === undefined) return new Response(JSON.stringify({ detail: "not found" }), { status: fallbackStatus });
    const value = routes[key];
    const body = typeof value === "function" ? (value as (init?: RequestInit) => unknown)(init) : value;
    if (body instanceof Response) return body;
    return new Response(JSON.stringify(body), { status: 200, headers: { "Content-Type": "application/json" } });
  };
  globalThis.fetch = fetchMock as typeof fetch;
  return calls;
}

/** Every request fails as if the gateway were down. */
export function stubFetchOffline(): void {
  globalThis.fetch = (async () => {
    throw new TypeError("Failed to fetch");
  }) as typeof fetch;
}
