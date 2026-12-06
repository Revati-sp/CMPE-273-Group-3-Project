import { createContext, type ReactNode, useCallback, useContext, useMemo, useRef, useState } from "react";
import { IconButton } from "./Button";
import { Icon } from "../icons/Icon";

export type ToastTone = "info" | "success" | "warning" | "danger";

export interface Toast {
  id: number;
  title: string;
  description?: string;
  tone: ToastTone;
}

interface ToastApi {
  /** Show a toast. It disappears after ``durationMs`` (default 5 s; 0 keeps it until dismissed). */
  notify(toast: Omit<Toast, "id" | "tone"> & { tone?: ToastTone; durationMs?: number }): number;
  dismiss(id: number): void;
}

const ToastContext = createContext<ToastApi | null>(null);

const ICONS = { info: "info", success: "check", warning: "alert", danger: "alert" } as const;

/** Holds the toasts and renders them in a polite live region at the bottom right. */
export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([]);
  const next = useRef(1);

  const dismiss = useCallback((id: number) => setToasts((list) => list.filter((toast) => toast.id !== id)), []);
  const notify = useCallback<ToastApi["notify"]>(
    ({ durationMs = 5000, tone = "info", ...toast }) => {
      const id = next.current++;
      setToasts((list) => [...list.slice(-3), { ...toast, tone, id }]);
      if (durationMs > 0) setTimeout(() => dismiss(id), durationMs);
      return id;
    },
    [dismiss],
  );
  const api = useMemo(() => ({ notify, dismiss }), [notify, dismiss]);

  return (
    <ToastContext.Provider value={api}>
      {children}
      <div className="eh-toasts" role="status" aria-live="polite" aria-label="Notifications">
        {toasts.map((toast) => (
          <div key={toast.id} className={`eh-toast eh-toast--${toast.tone}`}>
            <Icon name={ICONS[toast.tone]} />
            <div className="eh-toast__body">
              <div className="eh-toast__title">{toast.title}</div>
              {toast.description && <div className="eh-muted">{toast.description}</div>}
            </div>
            <IconButton icon="close" label="Dismiss notification" variant="ghost" size="sm" onClick={() => dismiss(toast.id)} />
          </div>
        ))}
      </div>
    </ToastContext.Provider>
  );
}

export function useToast(): ToastApi {
  const api = useContext(ToastContext);
  if (!api) throw new Error("useToast must be used inside <ToastProvider>");
  return api;
}
