import { Link } from "react-router-dom";
import { useAuth } from "../auth/AuthContext";
import { Icon } from "../components/icons/Icon";
import { PageHeader } from "../components/layout/PageHeader";
import { StatusBadge } from "../components/status/StatusBadge";
import { Alert } from "../components/ui/Alert";
import { Card } from "../components/ui/Card";
import { Table } from "../components/ui/Table";
import { ROUTES } from "../navigation/routes";

/** Landing page: what each area does and whether it is available yet. No metrics are invented here. */
export function OverviewPage() {
  const { session, tenant, demo } = useAuth();
  const available = ROUTES.filter((route) => route.status === "available" && route.path !== "/overview");
  return (
    <>
      <PageHeader title={`Welcome, ${session?.user.name.split(" ")[0] ?? "there"}`} description="EngageHub keeps customer conversations going through pod failures, reconnects and handovers." />
      <div className="eh-stack">
        {demo && (
          <Alert tone="demo" title="Demo mode">
            You are exploring without a backend. Pages that need live data either simulate it, clearly labelled, or say that they need
            the backend.
          </Alert>
        )}
        <div className="eh-grid">
          {available.map((route) => (
            <Link key={route.path} to={route.path} style={{ textDecoration: "none", color: "inherit" }}>
              <Card interactive as="article" title={<span className="eh-row" style={{ gap: 8 }}><Icon name={route.icon} />{route.label}</span>}>
                <p className="eh-muted">{route.description}</p>
              </Card>
            </Link>
          ))}
          <Card as="article" title="Your session">
            <dl className="eh-kv">
              <dt>Tenant</dt>
              <dd>{tenant?.name}</dd>
              <dt>Signed in as</dt>
              <dd>{session?.user.email}</dd>
              <dt>Mode</dt>
              <dd>{demo ? <StatusBadge tone="demo" dot={false}>Demo</StatusBadge> : <StatusBadge tone="success">Live backend</StatusBadge>}</dd>
            </dl>
          </Card>
        </div>
        <Card title="All areas" subtitle="Pages marked as coming are delivered by other component branches." flush>
          <Table
            caption="EngageHub areas and their availability"
            rows={ROUTES}
            rowKey={(route) => route.path}
            columns={[
              { key: "area", header: "Area", render: (route) => <Link to={route.path}>{route.label}</Link> },
              { key: "section", header: "Section", render: (route) => route.section },
              { key: "about", header: "About", render: (route) => <span className="eh-muted">{route.description}</span> },
              {
                key: "status",
                header: "Status",
                render: (route) => (route.status === "available" ? <StatusBadge tone="success">Available</StatusBadge> : <StatusBadge tone="neutral">Coming</StatusBadge>),
              },
            ]}
          />
        </Card>
      </div>
    </>
  );
}
