import { useEffect, useState } from "react";
import { api } from "../../api";
import { LoadingState } from "../../components/common/States";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Card } from "../../components/ui/Card";
import type { Tone } from "../../types/connection";

interface Order {
  id: string;
  status: string;
  total: number;
  estimated_delivery?: string;
  tracking_number?: string;
  items: { name: string; qty?: number }[];
}

interface Product {
  id: string;
  name: string;
  price: number;
  stock?: number;
}

const SAMPLE_ORDERS: Order[] = [
  { id: "ORD-1002", status: "in_transit", total: 149, estimated_delivery: "in 2 days", tracking_number: "TRK-ACME-1002", items: [{ name: "Summit Hiking Boots", qty: 1 }] },
  { id: "ORD-1001", status: "delivered", total: 189, estimated_delivery: "delivered", tracking_number: "TRK-ACME-1001", items: [{ name: "Trailhead 2-Person Tent", qty: 1 }] },
];
const SAMPLE_PRODUCTS: Product[] = [
  { id: "p1", name: "Trail Running Vest", price: 79 },
  { id: "p2", name: "Insulated Water Bottle", price: 32 },
];

const ORDER_TONE: Record<string, Tone> = { delivered: "success", in_transit: "info", shipped: "info", processing: "warning", cancelled: "neutral", returned: "neutral" };

/** The customer's orders and suggested products, for context while chatting. */
export function ContextPanel({ token, demo }: { token: string; demo: boolean }) {
  const [orders, setOrders] = useState<Order[] | null>(demo ? SAMPLE_ORDERS : null);
  const [products, setProducts] = useState<Product[]>(demo ? SAMPLE_PRODUCTS : []);
  const [error, setError] = useState("");

  useEffect(() => {
    if (demo) {
      setOrders(SAMPLE_ORDERS);
      setProducts(SAMPLE_PRODUCTS);
      return;
    }
    let cancelled = false;
    Promise.all([api<Order[]>("order/orders", { token }), api<Product[]>("product/products/recommendations?limit=3", { token }).catch(() => [])])
      .then(([o, p]) => {
        if (cancelled) return;
        setOrders(o);
        setProducts(p);
      })
      .catch((e: Error) => !cancelled && setError(e.message));
    return () => {
      cancelled = true;
    };
  }, [token, demo]);

  return (
    <Card title="Orders and products" subtitle="Context for this conversation" actions={demo ? <StatusBadge tone="demo" dot={false}>Sample data</StatusBadge> : undefined}>
      {error && <p className="eh-muted eh-small">Orders are unavailable: {error}</p>}
      {!error && orders === null && <LoadingState label="Loading your orders…" />}
      {orders && orders.length === 0 && <p className="eh-muted eh-small">You have no orders yet.</p>}
      {orders && orders.length > 0 && (
        <ul className="eh-orders">
          {orders.slice(0, 3).map((order) => (
            <li key={order.id} className="eh-order">
              <div className="eh-row" style={{ justifyContent: "space-between" }}>
                <strong className="eh-mono">{order.id}</strong>
                <StatusBadge tone={ORDER_TONE[order.status] ?? "neutral"}>{order.status.replace(/_/g, " ")}</StatusBadge>
              </div>
              <div className="eh-small">{order.items.map((item) => `${item.name}${item.qty && item.qty > 1 ? ` × ${item.qty}` : ""}`).join(", ")}</div>
              <div className="eh-small eh-muted">
                ${order.total.toFixed(2)}
                {order.estimated_delivery ? ` · ${order.status === "delivered" ? "delivered" : `arrives ${order.estimated_delivery}`}` : ""}
              </div>
            </li>
          ))}
        </ul>
      )}
      {products.length > 0 && (
        <div className="eh-stack-sm" style={{ marginTop: 16 }}>
          <h3 className="eh-small" style={{ fontWeight: 700 }}>Suggested for you</h3>
          {products.map((product) => (
            <div key={product.id} className="eh-row eh-small" style={{ justifyContent: "space-between" }}>
              <span>{product.name}</span>
              <span className="eh-muted">${product.price.toFixed(2)}</span>
            </div>
          ))}
        </div>
      )}
    </Card>
  );
}
