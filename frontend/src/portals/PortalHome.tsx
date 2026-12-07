import { Link } from "react-router-dom";
import { Logo } from "../components/layout/Logo";
import { Icon } from "../components/icons/Icon";
import { useDocumentTitle } from "../hooks/useDocumentTitle";
import { ThemeToggle } from "../theme/ThemeToggle";
import { PORTAL_LIST } from "./portals";
import "./portals.css";

const CAPABILITIES = [
  {
    title: "Conversations that continue",
    text: "If the server holding a chat stops, another one picks it up. The customer keeps their place in the thread.",
  },
  {
    title: "Each business stays private",
    text: "Several companies run on one platform. A customer of one business cannot see another business’s orders.",
  },
  {
    title: "The right specialist",
    text: "Each message goes to one specialist: orders, returns, or a person. A human can join the same conversation.",
  },
  {
    title: "Capacity when the line grows",
    text: "Work is shared across copies of each service, and the desk can add capacity as more customers arrive.",
  },
];

const DESKS = [
  { id: "customer", text: "Customers ask for help and stay in one conversation, from a specialist through to a person." },
  { id: "agent", text: "Support staff take the conversations a specialist hands over and talk with the customer live." },
  { id: "supervisor", text: "See the specialists, the people on the desk, and every conversation waiting in the queue." },
] as const;

const PREVIEW = [
  { who: "Customer", text: "Where is order 1001?" },
  { who: "Orders", text: "It was delivered. Tracking number TRK-ACME-1001." },
  { who: "Customer", text: "I also want to return it." },
  { who: "Returns", text: "I can start that return on the same order." },
  { who: "Customer", text: "This is unacceptable. Get me a manager." },
  { who: "EngageHub", text: "A support specialist has joined this chat." },
];

/** Product front door. Sign-in lives on the next page. */
export function PortalHome() {
  useDocumentTitle("EngageHub");
  return (
    <div className="eh-portal-home">
      <header className="eh-product__bar">
        <Logo tagline tone="dark" />
        <div className="eh-product__tools">
          <ThemeToggle />
          <Link to="/customer" className="eh-btn eh-btn--primary">Open the customer desk</Link>
        </div>
      </header>
      <main>
        <section className="eh-product__hero">
          <p className="eh-product__kicker">Customer engagement platform</p>
          <h1>Support that stays up for every business you run.</h1>
          <p className="eh-product__lead">
            EngageHub is the desk your customers talk to. The right specialist answers, each business keeps its own
            customers and orders, and the conversation continues if a server fails.
          </p>
          <div className="eh-product__actions">
            <Link to="/customer" className="eh-btn eh-product__cta">Open the customer desk</Link>
            <Link to="/human-agent/dashboard" className="eh-product__textlink">Agent workspace</Link>
            <Link to="/supervisor" className="eh-product__textlink">Supervisor console</Link>
          </div>
        </section>

        <section className="eh-product__section" aria-labelledby="capabilities-title">
          <h2 id="capabilities-title">What the desk guarantees</h2>
          <ul className="eh-product__caps">
            {CAPABILITIES.map((item) => (
              <li key={item.title}>
                <h3>{item.title}</h3>
                <p>{item.text}</p>
              </li>
            ))}
          </ul>
        </section>

        <section className="eh-product__section eh-product__section--band" aria-labelledby="preview-title">
          <div className="eh-product__split">
            <div>
              <h2 id="preview-title">One conversation, from question to a person</h2>
              <p>
                A customer asks about an order, then a return, then a manager. EngageHub keeps that as one thread and
                hands it to the specialist who should answer.
              </p>
            </div>
            <ol className="eh-product__thread">
              {PREVIEW.map((line) => (
                <li key={line.text}>
                  <span>{line.who}</span>
                  <p>{line.text}</p>
                </li>
              ))}
            </ol>
          </div>
        </section>

        <section className="eh-product__section" aria-labelledby="desks-title">
          <h2 id="desks-title">Three desks, one platform</h2>
          <ul className="eh-portal-home__grid">
            {PORTAL_LIST.map((portal) => (
              <li key={portal.id}>
                <Link to={portal.base} className={`eh-portal-card eh-portal--${portal.id}`}>
                  <span className="eh-portal-card__icon" aria-hidden="true"><Icon name={portal.icon} size={26} /></span>
                  <span className="eh-portal-card__name">{portal.name}</span>
                  <span className="eh-portal-card__text">{DESKS.find((desk) => desk.id === portal.id)?.text}</span>
                  <span className="eh-portal-card__go">Open <Icon name="send" size={14} /></span>
                </Link>
              </li>
            ))}
          </ul>
        </section>
      </main>
    </div>
  );
}
