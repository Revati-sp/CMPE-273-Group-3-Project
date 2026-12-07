import { Link } from "react-router-dom";
import { Logo } from "../components/layout/Logo";
import { Icon } from "../components/icons/Icon";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { MOCK_PASSWORD, PORTAL_LIST } from "./portals";
import "./portals.css";

const PREVIEW = [
  { who: "Dana, a customer", text: "Where is order 1001?" },
  { who: "Order specialist", text: "It was delivered. Tracking number TRK-ACME-1001." },
  { who: "Dana", text: "I also want to return it." },
  { who: "Returns specialist", text: "I can start that return for the same order." },
  { who: "Dana", text: "This is unacceptable. Get me a manager." },
  { who: "EngageHub", text: "Alice from the support team has joined this chat." },
];

/** The front door: what the product does, then a door into each site. */
export function PortalHome() {
  useDocumentTitle("EngageHub");
  return (
    <div className="eh-portal-home">
      <header className="eh-portal-home__header">
        <Logo tagline />
      </header>
      <main className="eh-portal-home__main">
        <h1 className="eh-portal-home__title">One help desk for two stores.</h1>
        <p className="eh-portal-home__lead">
          A customer types one sentence. EngageHub gives that sentence to one specialist: orders, returns, or a human.
          Acme Outdoors and Globex Electronics share the desk, and a customer from one store cannot see the other store’s orders.
        </p>
        <section className="eh-preview" aria-labelledby="preview-title">
          <div>
            <h2 id="preview-title">A conversation, before you sign in</h2>
            <p>This is the path a shopper walks. Nothing here requires an account.</p>
            <ol className="eh-preview__steps">
              <li>Ask where an order is.</li>
              <li>Ask to return it. The desk still knows which order “it” means.</li>
              <li>Ask for a person. A human joins the same chat.</li>
            </ol>
          </div>
          <ol className="eh-preview__chat">
            {PREVIEW.map((line) => (
              <li key={line.text}>
                <span>{line.who}</span>
                <p>{line.text}</p>
              </li>
            ))}
          </ol>
        </section>
        <h2 className="eh-portal-home__title eh-portal-home__title--next">Step in when you are ready</h2>
        <p className="eh-portal-home__lead">
          Customers, human agents and supervisors each have their own site. Sign-in is on the next page.
        </p>
        <ul className="eh-portal-home__grid">
          {PORTAL_LIST.map((portal) => (
            <li key={portal.id}>
              <Link to={portal.base} className={`eh-portal-card eh-portal--${portal.id}`}>
                <span className="eh-portal-card__icon" aria-hidden="true"><Icon name={portal.icon} size={26} /></span>
                <span className="eh-portal-card__name">{portal.name}</span>
                <span className="eh-portal-card__text">{portal.description}</span>
                <span className="eh-portal-card__go">Continue <Icon name="send" size={14} /></span>
              </Link>
            </li>
          ))}
        </ul>
        <p className="eh-muted eh-small">
          Demo accounts, including the password <code>{MOCK_PASSWORD}</code>, are listed on each sign-in page. The platform console
          is at <Link to="/overview">/overview</Link>.
        </p>
      </main>
    </div>
  );
}
