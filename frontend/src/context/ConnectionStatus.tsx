/**
 * The top bar's connection indicator. A page that owns a live connection (customer chat now,
 * the agent workspace later) publishes its state here; when it unmounts, the indicator falls
 * back to "Not connected".
 */
import { createContext, type ReactNode, useContext, useEffect, useMemo, useState } from "react";
import type { ConnectionSummary } from "../types/connection";

interface ConnectionStatusApi {
  summary: ConnectionSummary | null;
  publish(summary: ConnectionSummary | null): void;
}

const ConnectionStatusContext = createContext<ConnectionStatusApi | null>(null);

export function ConnectionStatusProvider({ children }: { children: ReactNode }) {
  const [summary, publish] = useState<ConnectionSummary | null>(null);
  const value = useMemo(() => ({ summary, publish }), [summary]);
  return <ConnectionStatusContext.Provider value={value}>{children}</ConnectionStatusContext.Provider>;
}

export function useConnectionStatus(): ConnectionStatusApi {
  const value = useContext(ConnectionStatusContext);
  if (!value) throw new Error("useConnectionStatus must be used inside <ConnectionStatusProvider>");
  return value;
}

/** Publish ``summary`` while the calling component is mounted. */
export function usePublishConnection(summary: ConnectionSummary | null): void {
  const { publish } = useConnectionStatus();
  const key = summary ? `${summary.state}|${summary.source}|${summary.pod ?? ""}|${summary.demo ?? false}` : "";
  useEffect(() => {
    publish(summary);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- ``key`` captures every field of summary
  }, [key, publish]);
  useEffect(() => () => publish(null), [publish]);
}
