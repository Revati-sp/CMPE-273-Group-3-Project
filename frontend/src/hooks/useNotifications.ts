import { useCallback, useEffect, useState } from "react";
import { api } from "../api";
import { useAuth } from "../auth/AuthContext";

export interface AppNotification {
  id: string;
  title: string;
  body: string;
  read: boolean;
  created_at?: string;
}

const DEMO_NOTIFICATIONS: AppNotification[] = [
  { id: "demo-1", title: "Welcome to the EngageHub demo", body: "Everything you see in demo mode is simulated in your browser.", read: false },
  { id: "demo-2", title: "Order ORD-1002 is on its way", body: "Sample notification: estimated delivery in 2 days.", read: false },
];

/** The signed-in user's notifications (GET /api/notification/notifications), refreshed every 15 s. */
export function useNotifications() {
  const { session, demo } = useAuth();
  const [items, setItems] = useState<AppNotification[]>(demo ? DEMO_NOTIFICATIONS : []);
  const [unavailable, setUnavailable] = useState(false);
  const token = session?.token ?? "";

  const load = useCallback(async () => {
    if (demo || !token) return;
    try {
      setItems(await api<AppNotification[]>("notification/notifications", { token }));
      setUnavailable(false);
    } catch {
      setUnavailable(true);
    }
  }, [demo, token]);

  useEffect(() => {
    if (demo) {
      setItems(DEMO_NOTIFICATIONS);
      return;
    }
    void load();
    const timer = setInterval(load, 15_000);
    return () => clearInterval(timer);
  }, [demo, load]);

  const markRead = useCallback(
    async (id: string) => {
      setItems((list) => list.map((item) => (item.id === id ? { ...item, read: true } : item)));
      if (!demo && token) await api(`notification/notifications/${id}/read`, { token, method: "POST" }).catch(() => undefined);
    },
    [demo, token],
  );

  return { items, unread: items.filter((item) => !item.read).length, unavailable, markRead };
}
