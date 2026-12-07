import { Navigate, Route, Routes } from "react-router-dom";
import { ConversationsTab } from "./ConversationsTab";
import { HumanAgentsTab } from "./HumanAgentsTab";
import { VirtualAgentsTab } from "./VirtualAgentsTab";

/**
 * The supervisor/admin console (/supervisor) with three tabs. The virtual-agent monitoring
 * lives here: there is no separate site per virtual agent.
 */
export function SupervisorSite() {
  return (
    <Routes>
      <Route index element={<Navigate to="virtual-agents" replace />} />
      <Route path="virtual-agents" element={<VirtualAgentsTab />} />
      <Route path="human-agents" element={<HumanAgentsTab />} />
      <Route path="conversations" element={<ConversationsTab />} />
      <Route path="*" element={<Navigate to="virtual-agents" replace />} />
    </Routes>
  );
}
