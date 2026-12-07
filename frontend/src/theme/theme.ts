export type Theme = "light" | "dark";

const KEY = "eh-theme";

export function currentTheme(): Theme {
  if (typeof document !== "undefined" && document.documentElement.dataset.theme === "dark") return "dark";
  try {
    return localStorage.getItem(KEY) === "dark" ? "dark" : "light";
  } catch {
    return "light";
  }
}

/** Apply a theme to the whole document and remember it on this browser. */
export function applyTheme(theme: Theme) {
  document.documentElement.dataset.theme = theme;
  try {
    localStorage.setItem(KEY, theme);
  } catch {
    /* Private browsing can reject storage; the attribute still applies. */
  }
  window.dispatchEvent(new Event("eh-theme"));
}
