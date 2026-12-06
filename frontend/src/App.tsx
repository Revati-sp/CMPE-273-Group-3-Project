import type { ReactNode } from "react";
import { BrowserRouter, Navigate, Route, Routes } from "react-router-dom";
import { AuthProvider, useAuth } from "./auth/AuthContext";
import { PlaceholderPage } from "./components/common/PlaceholderPage";
import { AppShell } from "./components/layout/AppShell";
import { ToastProvider } from "./components/ui/Toast";
import { ConnectionStatusProvider } from "./context/ConnectionStatus";
import { ROUTES } from "./navigation/routes";
import { ClassicPage } from "./pages/ClassicPage";
import { NotFoundPage } from "./pages/NotFoundPage";
import { PAGES } from "./pages/registry";
import { Login } from "./views/Login";

/** Routes of the signed-in application. Unauthenticated visitors see the sign-in screen. */
export function AppRoutes() {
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
