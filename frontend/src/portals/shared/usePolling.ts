import { useCallback, useEffect, useRef, useState } from "react";

export interface Polled<T> {
  data: T | undefined;
  error: string;
  loading: boolean;
  /** Fetch again now (after an action), without waiting for the next tick. */
  refresh(): void;
}

/**
 * Runs ``load`` now and every ``intervalMs`` while the component is mounted and ``enabled``.
 * Keeps the last good data when a refresh fails, and reports the error alongside it.
 */
export function usePolling<T>(load: () => Promise<T>, intervalMs: number, deps: unknown[], enabled = true): Polled<T> {
  const [data, setData] = useState<T | undefined>(undefined);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const loader = useRef(load);
  loader.current = load;
  const generation = useRef(0);

  const run = useCallback(() => {
    const mine = ++generation.current;
    loader.current()
      .then((value) => {
        if (mine !== generation.current) return;
        setData(value);
        setError("");
      })
      .catch((reason: Error) => {
        if (mine !== generation.current) return;
        setError(reason.message || "Request failed");
      })
      .finally(() => mine === generation.current && setLoading(false));
  }, []);

  useEffect(() => {
    if (!enabled) return;
    setLoading(true);
    setData(undefined);
    run();
    const timer = setInterval(run, intervalMs);
    return () => {
      clearInterval(timer);
      // Not a DOM ref: bumping it makes any response still in flight ignored after unmount.
      // eslint-disable-next-line react-hooks/exhaustive-deps
      generation.current++;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [enabled, intervalMs, run, ...deps]);

  return { data, error, loading, refresh: run };
}
