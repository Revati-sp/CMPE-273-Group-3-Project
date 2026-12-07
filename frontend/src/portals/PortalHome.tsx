import { Link } from "react-router-dom";
import { Logo } from "../components/layout/Logo";
import { Icon } from "../components/icons/Icon";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { MOCK_PASSWORD, PORTAL_LIST } from "./portals";
import "./portals.css";

/** The front door: one card per EngageHub site. */
export function PortalHome() {
  useDocumentTitle("Choose a site");
  return (
    <div className="eh-portal-home">
      <header className="eh-portal-home__header">
        <Logo tagline />
      </header>
      <main className="eh-portal-home__main">
        <h1 className="eh-portal-home__title">Choose your EngageHub site</h1>
        <p className="eh-portal-home__lead">
          Customers, human agents and supervisors each have their own site, sign-in and session. Open them in separate tabs to see a
          conversation move from a virtual agent to a person.
        </p>
        <ul className="eh-portal-home__grid">
          {PORTAL_LIST.map((portal) => (
            <li key={portal.id}>
              <Link to={portal.base} className={`eh-portal-card eh-portal--${portal.id}`}>
                <span className="eh-portal-card__icon" aria-hidden="true"><Icon name={portal.icon} size={26} /></span>
                <span className="eh-portal-card__name">{portal.name}</span>
                <span className="eh-portal-card__text">{portal.description}</span>
                <span className="eh-portal-card__accounts">
                  {portal.accounts.slice(0, 2).map((a) => <code key={a.email}>{a.email}</code>)}
                </span>
                <span className="eh-portal-card__go">Open <Icon name="send" size={14} /></span>
              </Link>
            </li>
          ))}
        </ul>
        <p className="eh-muted eh-small">
          Mock accounts use the password <code>{MOCK_PASSWORD}</code> in the Acme Outdoors business. The platform console (architecture,
          analytics, operations) is still at <Link to="/overview">/overview</Link>.
        </p>
      </main>
    </div>
  );
}
