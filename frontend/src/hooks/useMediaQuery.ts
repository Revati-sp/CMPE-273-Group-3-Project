import { useSyncExternalStore } from "react";

/** True while the CSS media query matches; updates on resize. False where matchMedia is missing. */
export function useMediaQuery(query: string): boolean {
  return useSyncExternalStore(
    (onChange) => {
      if (typeof window === "undefined" || !window.matchMedia) return () => undefined;
      const list = window.matchMedia(query);
      list.addEventListener("change", onChange);
      return () => list.removeEventListener("change", onChange);
    },
    () => (typeof window !== "undefined" && window.matchMedia ? window.matchMedia(query).matches : false),
    () => false,
  );
}

/** The breakpoint where the sidebar becomes a drawer (layout.css uses the same value). */
export const MOBILE_QUERY = "(max-width: 960px)";

export function useIsMobile(): boolean {
  return useMediaQuery(MOBILE_QUERY);
}
