import { useConnectionStatus } from "../../context/ConnectionStatus";
import { ConnectionIndicator } from "../status/ConnectionIndicator";
import { IconButton } from "../ui/Button";
import { NotificationBell } from "./NotificationBell";
import { TenantSelector } from "./TenantSelector";
import { ThemeToggle } from "../../theme/ThemeToggle";
import { UserMenu } from "./UserMenu";

/** Top navigation bar: menu button (narrow screens), tenant, live connection, notifications, user. */
export function TopBar({ mobile, menuOpen, onMenu, sidebarId }: { mobile: boolean; menuOpen: boolean; onMenu: () => void; sidebarId: string }) {
  const { summary } = useConnectionStatus();
  return (
    <header className="eh-topbar">
      {mobile && (
        <IconButton icon="menu" label="Open navigation" className="eh-topbar__menu" aria-expanded={menuOpen} aria-controls={sidebarId} onClick={onMenu} />
      )}
      <TenantSelector />
      <span className="eh-spacer" />
      <span className="eh-row" style={{ gap: 6 }} title={summary?.source ? `${summary.source} connection` : "No live connection"}>
        <span className="eh-small eh-muted eh-hide-mobile">{summary?.source ?? "Live connection"}</span>
        <ConnectionIndicator state={summary?.state ?? "idle"} pod={summary?.pod} demo={summary?.demo} compact={mobile} />
      </span>
      <ThemeToggle />
      <NotificationBell />
      <UserMenu />
    </header>
  );
}
