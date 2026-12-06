/** Test environment: DOM matchers, and browser APIs jsdom does not implement. */
import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";
import { afterEach, vi } from "vitest";

afterEach(() => {
  cleanup();
  sessionStorage.clear();
  // Some Node builds expose a localStorage object whose clear is not a function.
  if (typeof localStorage?.clear === "function") localStorage.clear();
});

/** Viewport width used by the matchMedia stub; tests change it with ``setViewport``. */
let viewportWidth = 1280;
const listeners = new Set<() => void>();

export function setViewport(width: number): void {
  viewportWidth = width;
  for (const listener of listeners) listener();
}

function matches(query: string): boolean {
  const max = /max-width:\s*(\d+)px/.exec(query);
  const min = /min-width:\s*(\d+)px/.exec(query);
  return (!max || viewportWidth <= Number(max[1])) && (!min || viewportWidth >= Number(min[1]));
}

Object.defineProperty(window, "matchMedia", {
  writable: true,
  value: (query: string) => ({
    get matches() {
      return matches(query);
    },
    media: query,
    onchange: null,
    addEventListener: (_: string, listener: () => void) => listeners.add(listener),
    removeEventListener: (_: string, listener: () => void) => listeners.delete(listener),
    addListener: (listener: () => void) => listeners.add(listener),
    removeListener: (listener: () => void) => listeners.delete(listener),
    dispatchEvent: () => false,
  }),
});

Element.prototype.scrollIntoView = vi.fn();
afterEach(() => setViewport(1280));
