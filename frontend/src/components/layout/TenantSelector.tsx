import { useState } from "react";
import { useAuth } from "../../auth/AuthContext";
import { Button } from "../ui/Button";
import { Modal } from "../ui/Modal";

/**
 * Tenant (business) switcher. A signed-in user belongs to one tenant, so switching to another
 * signs out first (after a confirmation) and preselects the new tenant on the sign-in form.
 * In demo mode it switches at once.
 */
export function TenantSelector() {
  const { tenant, tenants, demo, switchDemoTenant, logout, setPreferredTenant } = useAuth();
  const [pending, setPending] = useState<string | null>(null);
  if (!tenant) return null;
  const options = tenants.some((t) => t.id === tenant.id) ? tenants : [tenant, ...tenants];
  const target = options.find((t) => t.id === pending);

  function choose(id: string) {
    if (id === tenant?.id) return;
    if (demo) switchDemoTenant(id);
    else setPending(id);
  }

  return (
    <div className="eh-tenant-select">
      <label htmlFor="eh-tenant" className="eh-small eh-muted eh-hide-mobile">Tenant</label>
      <select id="eh-tenant" className="eh-select" value={tenant.id} onChange={(event) => choose(event.target.value)} aria-label="Tenant">
        {options.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}
      </select>
      <Modal
        open={pending !== null}
        title="Switch tenant?"
        onClose={() => setPending(null)}
        footer={
          <>
            <Button onClick={() => setPending(null)}>Stay in {tenant.name}</Button>
            <Button
              variant="primary"
              onClick={() => {
                setPreferredTenant(pending ?? "");
                setPending(null);
                logout();
              }}
            >
              Sign out and switch
            </Button>
          </>
        }
      >
        <p>
          Your account belongs to <strong>{tenant.name}</strong>. To use <strong>{target?.name}</strong>, sign out and sign in with an
          account of that tenant.
        </p>
      </Modal>
    </div>
  );
}
