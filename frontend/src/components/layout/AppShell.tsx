import { useEffect, useState } from "react";
import { Outlet, useLocation } from "react-router-dom";
import { useAuth } from "../../auth/AuthContext";
import { useIsMobile } from "../../hooks/useMediaQuery";
import { Sidebar } from "./Sidebar";
import { TopBar } from "./TopBar";

const SIDEBAR_ID = "eh-sidebar";

/**
 * The application frame: sidebar, top bar and the routed page. Pages render inside <main>.
 * On narrow screens the sidebar is a drawer that closes on navigation and on Escape.
 */
export function AppShell() {
  const mobile = useIsMobile();
  const { demo } = useAuth();
  const [menuOpen, setMenuOpen] = useState(false);
  const { pathname } = useLocation();

  useEffect(() => setMenuOpen(false), [pathname, mobile]);
  useEffect(() => {
    if (!menuOpen) return;
    const onKey = (event: KeyboardEvent) => event.key === "Escape" && setMenuOpen(false);
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [menuOpen]);

  return (
    <div className="eh-app">
      <a className="eh-skip-link" href="#eh-main">Skip to content</a>
      <Sidebar id={SIDEBAR_ID} open={menuOpen} mobile={mobile} onClose={() => setMenuOpen(false)} demo={demo} />
      <div className="eh-main">
        <TopBar mobile={mobile} menuOpen={menuOpen} onMenu={() => setMenuOpen(true)} sidebarId={SIDEBAR_ID} />
        <main id="eh-main" className="eh-content" tabIndex={-1}>
          <Outlet />
        </main>
      </div>
    </div>
  );
}
