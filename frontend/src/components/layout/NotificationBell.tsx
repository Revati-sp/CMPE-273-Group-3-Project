import { useEffect, useId, useRef, useState } from "react";
import { useNotifications } from "../../hooks/useNotifications";
import { IconButton } from "../ui/Button";

/** Bell with an unread count; opens a list of recent notifications. */
export function NotificationBell() {
  const { items, unread, unavailable, markRead } = useNotifications();
  const [open, setOpen] = useState(false);
  const panelId = useId();
  const root = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    function onPointer(event: MouseEvent) {
      if (!root.current?.contains(event.target as Node)) setOpen(false);
    }
    function onKey(event: KeyboardEvent) {
      if (event.key === "Escape") setOpen(false);
    }
    document.addEventListener("mousedown", onPointer);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onPointer);
      document.removeEventListener("keydown", onKey);
    };
  }, [open]);

  const label = unread ? `Notifications, ${unread} unread` : "Notifications";
  return (
    <div className="eh-relative" ref={root}>
      <IconButton icon="bell" label={label} aria-expanded={open} aria-controls={panelId} onClick={() => setOpen((value) => !value)} />
      {unread > 0 && <span className="eh-count" aria-hidden="true">{unread > 9 ? "9+" : unread}</span>}
      {open && (
        <div id={panelId} className="eh-popover" role="region" aria-label="Notifications">
          {unavailable && <p className="eh-notification eh-muted">Notifications are unavailable right now.</p>}
          {!unavailable && items.length === 0 && <p className="eh-notification eh-muted">You are all caught up.</p>}
          {items.slice(0, 6).map((item) => (
            <div key={item.id} className="eh-notification">
              <div className="eh-row" style={{ gap: 6 }}>
                <strong className={item.read ? "eh-muted" : ""}>{item.title}</strong>
              </div>
              <div className="eh-small eh-muted">{item.body}</div>
              {!item.read && (
                <button type="button" className="eh-btn eh-btn--ghost eh-btn--sm" onClick={() => markRead(item.id)}>Mark as read</button>
              )}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
