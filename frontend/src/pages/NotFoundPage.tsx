import { Link } from "react-router-dom";
import { EmptyState } from "../components/common/States";
import { PageHeader } from "../components/layout/PageHeader";
import { Card } from "../components/ui/Card";

export function NotFoundPage() {
  return (
    <>
      <PageHeader title="Page not found" description="There is no page at this address." />
      <Card>
        <EmptyState icon="alert" title="We could not find that page" action={<Link className="eh-btn eh-btn--primary" to="/overview">Go to the overview</Link>}>
          Check the address, or use the navigation to find what you need.
        </EmptyState>
      </Card>
    </>
  );
}
