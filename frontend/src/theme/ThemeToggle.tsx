import { useEffect, useState } from "react";
import { applyTheme, currentTheme, type Theme } from "./theme";

/** Light/dark switch. Every copy on the page stays in step. */
export function ThemeToggle() {
  const [theme, setTheme] = useState<Theme>(currentTheme);

  useEffect(() => {
    const sync = () => setTheme(currentTheme());
    window.addEventListener("eh-theme", sync);
    return () => window.removeEventListener("eh-theme", sync);
  }, []);

  const next: Theme = theme === "light" ? "dark" : "light";
  return (
    <button
      type="button"
      className="eh-theme-toggle"
      aria-pressed={theme === "dark"}
      onClick={() => applyTheme(next)}
    >
      {theme === "light" ? "Dark" : "Light"}
    </button>
  );
}
