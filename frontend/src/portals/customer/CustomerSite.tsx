import { Route, Routes } from "react-router-dom";
import { api } from "../../api";
import { useAuth } from "../../auth/AuthContext";
import { EmptyState, ErrorState, LoadingState } from "../../components/common/States";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Card } from "../../components/ui/Card";
import { Table } from "../../components/ui/Table";
import { CustomerChatPage } from "../../features/customer-chat/CustomerChatPage";
import { useDocumentTitle } from "../../hooks/useDocumentTitle";
import { humanize } from "../shared/staffApi";
import { usePolling } from "../shared/usePolling";

/** Pages of the customer site (/customer). */
export function CustomerSite() {
  return (
    <Routes>
      <Route index element={<CustomerChat />} />
      <Route path="orders" element={<CustomerOrders />} />
      <Route path="*" element={<CustomerChat />} />
    </Routes>
  );
}

function SiteHeading({ title, text }: { title: string; text: string }) {
  useDocumentTitle(title);
  return (
    <div className="eh-portal-heading">
      <h1>{title}</h1>
      <p>{text}</p>
    </div>
  );
}

function CustomerChat() {
  return (
    <CustomerChatPage
      header={
        <SiteHeading
          title="Chat with support"
          text="Our virtual assistants answer first. If they can't help, or you ask for a person, a human agent joins this chat."
        />
      }
    />
  );
}

interface Order {
  id: string;
  status: string;
  total: number;
  payment_status?: string;
  tracking_number?: string | null;
  estimated_delivery?: string | null;
  items?: { name: string; qty: number }[];
}

function CustomerOrders() {
  const { session, demo } = useAuth();
  const orders = usePolling(() => api<Order[]>("order/orders", { token: session?.token ?? "" }), 30_000, [session?.token], !demo);
  return (
    <div className="eh-stack">
      <SiteHeading title="My orders" text="The orders the assistants can look up for you, by order number." />
      {demo ? (
        <EmptyState icon="package" title="Orders need the real backend">Demo mode has no order history.</EmptyState>
      ) : orders.loading && !orders.data ? (
        <LoadingState label="Loading your orders…" lines={3} />
      ) : orders.error && !orders.data ? (
        <ErrorState title="Could not load your orders" onRetry={orders.refresh}>{orders.error}</ErrorState>
      ) : (
        <Card flush>
          <Table
            caption="Your orders"
            rowKey={(o: Order) => o.id}
            rows={orders.data ?? []}
            empty="You have no orders yet."
            columns={[
              { key: "id", header: "Order", render: (o: Order) => <code>{o.id}</code> },
              { key: "items", header: "Items", render: (o: Order) => (o.items ?? []).map((i) => `${i.qty} × ${i.name}`).join(", ") },
              { key: "status", header: "Status", render: (o: Order) => <StatusBadge tone={o.status === "delivered" ? "success" : "info"}>{humanize(o.status)}</StatusBadge> },
              { key: "total", header: "Total", render: (o: Order) => `$${o.total.toFixed(2)}` },
              { key: "tracking", header: "Tracking", render: (o: Order) => o.tracking_number ?? "—" },
            ]}
          />
        </Card>
      )}
    </div>
  );
}
