import type { ReactNode } from "react";
import { BrowserRouter, Navigate, Route, Routes } from "react-router-dom";
import { AuthProvider, useAuth } from "./auth/AuthContext";
import { OAuthCallback } from "./auth/OAuthCallback";
import { PlaceholderPage } from "./components/common/PlaceholderPage";
import { AppShell } from "./components/layout/AppShell";
import { ToastProvider } from "./components/ui/Toast";
import { ConnectionStatusProvider } from "./context/ConnectionStatus";
import { ROUTES } from "./navigation/routes";
import { ClassicPage } from "./pages/ClassicPage";
import { NotFoundPage } from "./pages/NotFoundPage";
import { PAGES } from "./pages/registry";
import { AgentSite } from "./portals/agent/AgentSite";
import { CustomerSite } from "./portals/customer/CustomerSite";
import { PortalApp } from "./portals/PortalApp";
import { PortalHome } from "./portals/PortalHome";
import { SupervisorSite } from "./portals/supervisor/SupervisorSite";
import { Login } from "./views/Login";

/**
 * The EngageHub sites. "/" lets people choose one; the customer site (/customer), the human-agent
 * site (/human-agent/login, /human-agent/dashboard) and the supervisor console (/supervisor) each
 * have their own sign-in, session and layout. Every other address belongs to the platform
 * console (overview, architecture, analytics, operations and the classic views).
 */
export function AppRoutes() {
  return (
    <Routes>
      <Route path="/" element={<PortalHome />} />
      <Route path="/oauth/callback" element={<OAuthCallback />} />
      <Route path="/customer/*" element={<PortalApp id="customer" allowDemo><CustomerSite /></PortalApp>} />
      <Route path="/human-agent/login" element={<PortalApp id="agent" />} />
      <Route path="/human-agent/dashboard/*" element={<PortalApp id="agent"><AgentSite /></PortalApp>} />
      <Route path="/supervisor/*" element={<PortalApp id="supervisor"><SupervisorSite /></PortalApp>} />
      <Route path="*" element={<ConsoleRoutes />} />
    </Routes>
  );
}

/** The platform console. Unauthenticated visitors see its sign-in screen. */
export function ConsoleRoutes() {
  const { session, login, startDemo, preferredTenant } = useAuth();
  if (!session) return <Login onLogin={login} onDemo={startDemo} preferredTenant={preferredTenant} />;
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route index element={<Navigate to="/overview" replace />} />
        {ROUTES.map((route) => {
          const Page = route.status === "available" ? PAGES[route.path] : undefined;
          return <Route key={route.path} path={`${route.path}/*`} element={Page ? <Page /> : <PlaceholderPage route={route} />} />;
        })}
        <Route path="/classic/:view" element={<ClassicPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}

/** Providers shared by every page. Tests render <AppProviders> with a MemoryRouter instead. */
export function AppProviders({ children }: { children: ReactNode }) {
  return (
    <AuthProvider>
      <ToastProvider>
        <ConnectionStatusProvider>{children}</ConnectionStatusProvider>
      </ToastProvider>
    </AuthProvider>
  );
}

export function App() {
  return (
    <AppProviders>
      <BrowserRouter>
        <AppRoutes />
      </BrowserRouter>
    </AppProviders>
  );
}
