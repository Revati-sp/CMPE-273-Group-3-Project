import { useAuth } from "../../auth/AuthContext";
import { IconButton } from "../ui/Button";

const ROLE_LABEL = { customer: "Customer", agent: "Support agent", admin: "Administrator" } as const;

function initials(name: string): string {
  return name.split(/\s+/).filter(Boolean).slice(0, 2).map((part) => part[0]?.toUpperCase()).join("") || "?";
}

/** Avatar, name and role of the signed-in user, with sign out. */
export function UserMenu() {
  const { session, demo, logout } = useAuth();
  if (!session) return null;
  const { user } = session;
  return (
    <div className="eh-user">
      <span className="eh-avatar" aria-hidden="true">{initials(user.name)}</span>
      <span className="eh-user__text eh-hide-mobile">
        <strong>{user.name}</strong>
        <span className="eh-user__role">{ROLE_LABEL[user.role]}{demo ? " · demo" : ""}</span>
      </span>
      <IconButton icon="logout" label={demo ? "Leave demo mode" : "Sign out"} onClick={logout} />
    </div>
  );
}
