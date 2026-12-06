import { useEffect, useRef } from "react";
import { NavLink } from "react-router-dom";
import { ROUTES, SECTIONS } from "../../navigation/routes";
import { Icon } from "../icons/Icon";
import { IconButton } from "../ui/Button";
import { Logo } from "./Logo";

/**
 * Primary navigation, built from src/navigation/routes.ts. On wide screens it is always shown;
 * on narrow screens it is a drawer (``open``), and it is hidden from assistive technology while
 * closed.
 */
export function Sidebar({ id, open, mobile, onClose, demo }: { id: string; open: boolean; mobile: boolean; onClose: () => void; demo: boolean }) {
  const hidden = mobile && !open;
  const aside = useRef<HTMLElement>(null);
  useEffect(() => {
    // A closed drawer must not be reachable by Tab (React 18 has no typed ``inert`` prop).
    if (hidden) aside.current?.setAttribute("inert", "");
    else aside.current?.removeAttribute("inert");
  }, [hidden]);
  return (
    <>
      <div className={`eh-drawer-backdrop ${mobile && open ? "eh-drawer-backdrop--open" : ""}`} onClick={onClose} aria-hidden="true" />
      <aside
        ref={aside}
        id={id}
        className={`eh-sidebar ${open ? "eh-sidebar--open" : ""}`}
        aria-label="Primary"
        aria-hidden={hidden || undefined}
      >
        <div className="eh-sidebar__brand eh-row">
          <NavLink to="/overview" className="eh-logo" aria-label="EngageHub home">
            <Logo tagline />
          </NavLink>
          {mobile && <span className="eh-spacer" />}
          {mobile && <IconButton icon="close" label="Close navigation" onClick={onClose} style={{ color: "#cbe7e2" }} />}
        </div>
        <nav aria-label="Main navigation">
          {SECTIONS.map((section) => (
            <div key={section}>
              <div className="eh-sidebar__section">{section}</div>
              <ul className="eh-nav">
                {ROUTES.filter((route) => route.section === section).map((route) => (
                  <li key={route.path}>
                    <NavLink to={route.path} className="eh-nav__link" onClick={mobile ? onClose : undefined}>
                      <Icon name={route.icon} />
                      <span>{route.label}</span>
                      {route.status === "planned" && <span className="eh-nav__tag">Soon</span>}
                    </NavLink>
                  </li>
                ))}
              </ul>
            </div>
          ))}
        </nav>
        <div className="eh-sidebar__footer">{demo ? "Demo mode: simulated data" : "Connected to the EngageHub gateway"}</div>
      </aside>
    </>
  );
}
