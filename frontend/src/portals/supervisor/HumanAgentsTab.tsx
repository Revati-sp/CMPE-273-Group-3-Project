import { type FormEvent, useState } from "react";
import { useAuth } from "../../auth/AuthContext";
import { oidcEnabled } from "../../auth/oidc";
import { EmptyState, ErrorState, LoadingState } from "../../components/common/States";
import { StatusBadge } from "../../components/status/StatusBadge";
import { Alert } from "../../components/ui/Alert";
import { Button } from "../../components/ui/Button";
import { TextField } from "../../components/ui/Field";
import { Modal } from "../../components/ui/Modal";
import { useToast } from "../../components/ui/Toast";
import { AGENT_STATUS_LABEL, agentLimit, agentLoad, humanize, type HumanAgent, relativeTime, staffApi } from "../shared/staffApi";
import { usePolling } from "../shared/usePolling";
import { KpiStrip, TabHeading, useCustomerNames } from "./shared";

const STATUS_TONE: Record<string, "success" | "warning" | "neutral"> = { available: "success", busy: "warning", unavailable: "neutral", offline: "neutral" };

/**
 * Tab 2: the human agents (Alice and Bob in the demo). Status is the agent's own choice and
 * follows their conversations: the supervisor can see it but not change it, so an agent who is
 * chatting can never be made Available behind their back. The supervisor can add, edit, enable
 * and disable agents.
 */
export function HumanAgentsTab() {
  const { session } = useAuth();
  const token = session?.token ?? "";
  const { notify } = useToast();
  const name = useCustomerNames(token);
  const agents = usePolling(() => staffApi.agents(token), 2500, [token]);
  const [editing, setEditing] = useState<HumanAgent | null>(null);
  const [adding, setAdding] = useState(false);
  const [busy, setBusy] = useState("");
  const list = agents.data ?? [];

  async function toggle(agent: HumanAgent) {
    setBusy(agent.id);
    try {
      await staffApi.updateAgent(token, agent.id, { enabled: agent.enabled === false });
      notify({ title: agent.enabled === false ? `${agent.name} enabled` : `${agent.name} disabled`, tone: "success" });
      agents.refresh();
    } catch (e) {
      notify({ title: "Could not change the agent", description: (e as Error).message, tone: "danger" });
    } finally {
      setBusy("");
    }
  }

  const count = (status: string) => list.filter((a) => a.enabled !== false && a.status === status).length;

  return (
    <div className="eh-stack">
      <TabHeading
        title="Human Agents"
        text="Who is online, who is Available or Busy, and what each agent is working on. Updates every few seconds."
        actions={<Button variant="primary" icon="user" onClick={() => setAdding(true)}>Add human agent</Button>}
      />
      {agents.loading && !agents.data ? (
        <LoadingState label="Loading the human agents…" lines={3} />
      ) : agents.error && !agents.data ? (
        <ErrorState title="The human-agent service is not reachable" onRetry={agents.refresh}>{agents.error}</ErrorState>
      ) : (
        <>
          <KpiStrip
            label="Human agent summary"
            items={[
              { label: "Available", value: count("available"), tone: count("available") ? "success" : "warning" },
              { label: "Busy", value: count("busy"), tone: count("busy") ? "warning" : "neutral" },
              { label: "Unavailable", value: count("unavailable"), tone: "neutral" },
              { label: "Offline", value: count("offline"), tone: "neutral" },
              { label: "Online now", value: list.filter((a) => a.online).length, tone: "info" },
            ]}
          />
          <Alert tone="info">
            Status is set by each agent. They become Busy only when their open conversations fill their capacity, and Available again once a slot frees.
            Supervisors cannot change status.
          </Alert>
          {list.length === 0 ? (
            <EmptyState icon="headset" title="No human agents yet" action={<Button onClick={() => setAdding(true)}>Add human agent</Button>} />
          ) : (
            <ul className="eh-ha-grid" aria-label="Human agents">
              {list.map((agent) => (
                <li key={agent.id} className={`eh-ha-card${agent.enabled === false ? " is-disabled" : ""}`} aria-label={`${agent.name} human agent`}>
                  <div className="eh-va-card__head">
                    <div>
                      <h2 className="eh-va-card__name">{agent.name}</h2>
                      <span className="eh-small eh-muted">{agent.email || agent.id}</span>
                    </div>
                    <StatusBadge tone={agent.online ? "success" : "neutral"}>{agent.online ? "Online" : "Offline"}</StatusBadge>
                  </div>
                  <div className="eh-row eh-wrap">
                    {agent.enabled === false ? (
                      <StatusBadge tone="danger">Disabled</StatusBadge>
                    ) : (
                      <StatusBadge tone={STATUS_TONE[agent.status] ?? "neutral"}>{AGENT_STATUS_LABEL[agent.status] ?? agent.status}</StatusBadge>
                    )}
                    <StatusBadge tone="neutral" dot={false}>Workload {agentLoad(agent)} of {agentLimit(agent)}</StatusBadge>
                  </div>
                  <dl className="eh-kv">
                    <dt>Current conversation</dt>
                    <dd>{agent.current_conversation ? `${name(agent.current_conversation.customer_id)} (${humanize(agent.current_conversation.reason.split(":")[0]) || "chat"})` : "None"}</dd>
                    <dt>Queue assignment</dt>
                    <dd>{agent.pending_offer ? <>Offered {name(agent.pending_offer.customer_id)}, <strong>awaiting acceptance</strong></> : "None"}</dd>
                    <dt>Handled</dt>
                    <dd>{agent.handled_count ?? 0} resolved</dd>
                    <dt>Accepted / rejected</dt>
                    <dd>{agent.accepted_count ?? 0} / {agent.rejected_count ?? 0}</dd>
                    <dt>Last active</dt>
                    <dd>{agent.last_active_at ? relativeTime(agent.last_active_at) : "Never signed in"}</dd>
                    <dt>Skills</dt>
                    <dd>{(agent.skills ?? []).map(humanize).join(", ") || "—"}</dd>
                  </dl>
                  <div className="eh-row eh-wrap">
                    <Button size="sm" variant="secondary" onClick={() => setEditing(agent)}>Edit</Button>
                    <Button size="sm" variant={agent.enabled === false ? "primary" : "ghost"} loading={busy === agent.id}
                      disabled={agent.enabled !== false && !!agent.current_conversation}
                      title={agent.enabled !== false && agent.current_conversation ? "Reassign the conversation before disabling" : undefined}
                      onClick={() => toggle(agent)}>
                      {agent.enabled === false ? "Enable" : "Disable"}
                    </Button>
                  </div>
                </li>
              ))}
            </ul>
          )}
        </>
      )}
      {editing && <EditAgent token={token} agent={editing} onClose={() => setEditing(null)} onSaved={() => { setEditing(null); agents.refresh(); }} />}
      {adding && <AddAgent token={token} onClose={() => setAdding(false)} onSaved={() => { setAdding(false); agents.refresh(); }} />}
    </div>
  );
}

function skillsFrom(text: string): string[] {
  return text.split(",").map((s) => s.trim().toLowerCase()).filter(Boolean);
}

function EditAgent({ token, agent, onClose, onSaved }: { token: string; agent: HumanAgent; onClose: () => void; onSaved: () => void }) {
  const [name, setName] = useState(agent.name);
  const [email, setEmail] = useState(agent.email ?? "");
  const [skills, setSkills] = useState((agent.skills ?? []).join(", "));
  const [capacity, setCapacity] = useState(String(agentLimit(agent)));
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);

  async function save(event: FormEvent) {
    event.preventDefault();
    setSaving(true);
    try {
      await staffApi.updateAgent(token, agent.id, { name, email, skills: skillsFrom(skills), max_concurrent: Number(capacity) });
      onSaved();
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <Modal open title={`Edit ${agent.name}`} onClose={onClose}>
      <form className="eh-stack" onSubmit={save}>
        <TextField label="Name" value={name} onChange={(e) => setName(e.target.value)} required maxLength={128} />
        <TextField label="Email" type="email" value={email} onChange={(e) => setEmail(e.target.value)} maxLength={254} />
        <TextField label="Skills" hint="Comma separated, for example orders, returns, billing" value={skills} onChange={(e) => setSkills(e.target.value)} />
        <TextField label="Capacity" type="number" min={1} max={20} hint="How many conversations this agent can hold at once" value={capacity} onChange={(e) => setCapacity(e.target.value)} required />
        {error && <Alert tone="danger">{error}</Alert>}
        <div className="eh-row">
          <Button type="submit" variant="primary" loading={saving}>Save</Button>
          <Button variant="ghost" onClick={onClose}>Cancel</Button>
        </div>
      </form>
    </Modal>
  );
}

function AddAgent({ token, onClose, onSaved }: { token: string; onClose: () => void; onSaved: () => void }) {
  const [name, setName] = useState("");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [skills, setSkills] = useState("orders, returns");
  const [capacity, setCapacity] = useState("3");
  const [error, setError] = useState("");
  const [saving, setSaving] = useState(false);
  const { notify } = useToast();

  async function save(event: FormEvent) {
    event.preventDefault();
    setSaving(true);
    setError("");
    try {
      await staffApi.createAgent(token, { name, email, password, skills: skillsFrom(skills), maxConcurrent: Number(capacity) || 3 });
      notify({
        title: `${name} added`,
        description: oidcEnabled()
          ? "Their EngageHub profile is ready. They can sign in once the same email exists in the sign-in service."
          : "They can sign in to the Human Agent Workspace now.",
        tone: "success",
      });
      onSaved();
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setSaving(false);
    }
  }

  return (
    <Modal open title="Add a human agent" onClose={onClose}>
      <form className="eh-stack" onSubmit={save}>
        <TextField label="Name" value={name} onChange={(e) => setName(e.target.value)} required maxLength={128} />
        <TextField label="Email (their sign-in)" type="email" value={email} onChange={(e) => setEmail(e.target.value)} required maxLength={254} />
        <TextField label="Initial password" type="password" hint="At least 8 characters. Share it with the agent privately." value={password}
          onChange={(e) => setPassword(e.target.value)} required minLength={8} maxLength={128} autoComplete="new-password" />
        {oidcEnabled() && (
          <Alert tone="warning" title="Single sign-on">
            This adds the agent to EngageHub only. They can sign in once the same email exists in the sign-in service.
          </Alert>
        )}
        <TextField label="Skills" hint="Comma separated" value={skills} onChange={(e) => setSkills(e.target.value)} />
        <TextField label="Capacity" type="number" min={1} max={20} hint="Conversations they can handle at the same time. The default is 3." value={capacity} onChange={(e) => setCapacity(e.target.value)} required />
        {error && <Alert tone="danger">{error}</Alert>}
        <div className="eh-row">
          <Button type="submit" variant="primary" loading={saving}>Add agent</Button>
          <Button variant="ghost" onClick={onClose}>Cancel</Button>
        </div>
      </form>
    </Modal>
  );
}
