import { Navigate, useParams } from "react-router-dom";
import { useAuth } from "../auth/AuthContext";
import { EmptyState } from "../components/common/States";
import { PageHeader } from "../components/layout/PageHeader";
import { Card } from "../components/ui/Card";
import { AdminView } from "../views/AdminView";
import { AgentView } from "../views/AgentView";
import { CustomerView } from "../views/CustomerView";
import { ReplayDemoView } from "../views/ReplayDemoView";

const VIEWS = {
  support: { title: "Classic support chat", roles: ["customer"], render: CustomerView },
  "replay-demo": { title: "Reply stream replay demo", roles: ["customer"], render: ReplayDemoView },
  agent: { title: "Classic agent console", roles: ["agent"], render: AgentView },
  admin: { title: "Classic administration", roles: ["admin"], render: AdminView },
} as const;

/**
 * The screens that existed before the application shell, kept working unchanged under
 * /classic/* until the component branches replace them. They need the real backend.
 */
export function ClassicPage() {
  const { view = "" } = useParams();
  const { session, demo } = useAuth();
  const entry = VIEWS[view as keyof typeof VIEWS];
  if (!entry || !session) return <Navigate to="/overview" replace />;
  const crumbs = [{ label: "EngageHub", to: "/overview" }, { label: "Classic screens" }, { label: entry.title }];
  if (demo || !(entry.roles as readonly string[]).includes(session.user.role)) {
    return (
      <>
        <PageHeader title={entry.title} crumbs={crumbs} description="A screen from before the new application shell." />
        <Card>
          <EmptyState icon="shield" title={demo ? "Needs the real backend" : "Not available for your role"}>
            {demo
              ? "Classic screens talk to the EngageHub services directly and have no demo mode. Sign in with a demo account while the stack is running."
              : `This screen is for ${entry.roles.join(" or ")} accounts.`}
          </EmptyState>
        </Card>
      </>
    );
  }
  const View = entry.render;
  return (
    <>
      <PageHeader title={entry.title} crumbs={crumbs} description="A screen from before the new application shell, kept until its replacement is built." />
      <div className="eh-classic">
        <View session={session} />
      </div>
    </>
  );
}
