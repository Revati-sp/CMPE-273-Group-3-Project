-- Bring a database created by an older build up to the baseline, then create every index.
-- Idempotent: on a database created by 0001 the column statements and updates change nothing.

-- Columns added after the first release (previously added at start-up with ADD COLUMN IF NOT EXISTS).
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS enabled BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS email VARCHAR(254) NOT NULL DEFAULT '';
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS last_active_at TIMESTAMP WITH TIME ZONE;
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS assignment_order INTEGER NOT NULL DEFAULT 100;
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS active_conversation_id VARCHAR(64);
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now();
ALTER TABLE human_agents ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now();
ALTER TABLE queue_entries ADD COLUMN IF NOT EXISTS handoff JSON;
ALTER TABLE queue_entries ADD COLUMN IF NOT EXISTS handler VARCHAR(64) NOT NULL DEFAULT '';
ALTER TABLE queue_entries ADD COLUMN IF NOT EXISTS frustrated BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE queue_entries ADD COLUMN IF NOT EXISTS timed_out BOOLEAN NOT NULL DEFAULT FALSE;

-- "offline" was how older builds stored the agent's own "unavailable".
UPDATE human_agents SET status = 'unavailable' WHERE status = 'offline';

-- At most one open queue entry per conversation. Older builds could queue a conversation twice;
-- keep the newest open entry and release the others, so the unique index can be created.
UPDATE queue_entries SET status = 'released'
WHERE status IN ('waiting', 'offered', 'assigned', 'escalated')
  AND id NOT IN (
      SELECT DISTINCT ON (tenant_id, conversation_id) id FROM queue_entries
      WHERE status IN ('waiting', 'offered', 'assigned', 'escalated')
      ORDER BY tenant_id, conversation_id, enqueued_at DESC, id DESC
  );

-- Agent references. NOT VALID: enforced for new rows without failing on rows that point to an
-- agent an older build deleted; VALIDATE CONSTRAINT can be run once they are cleaned up.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'queue_entries_offered_to_fkey') THEN
        ALTER TABLE queue_entries ADD CONSTRAINT queue_entries_offered_to_fkey
            FOREIGN KEY (offered_to) REFERENCES human_agents (id) ON DELETE SET NULL NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'queue_entries_assigned_to_fkey') THEN
        ALTER TABLE queue_entries ADD CONSTRAINT queue_entries_assigned_to_fkey
            FOREIGN KEY (assigned_to) REFERENCES human_agents (id) ON DELETE SET NULL NOT VALID;
    END IF;
END $$;

-- Indexes (scripts/db/render_baseline.py --indexes), including tenant-scoped ones.
CREATE INDEX IF NOT EXISTS ix_human_agents_tenant_enabled ON human_agents (tenant_id, enabled);
CREATE INDEX IF NOT EXISTS ix_human_agents_tenant_id ON human_agents (tenant_id);
CREATE INDEX IF NOT EXISTS ix_internal_notes_conversation_id ON internal_notes (conversation_id);
CREATE INDEX IF NOT EXISTS ix_internal_notes_tenant_id ON internal_notes (tenant_id);
CREATE INDEX IF NOT EXISTS ix_agent_status_changes_tenant_agent ON agent_status_changes (tenant_id, agent_id, created_at);
CREATE INDEX IF NOT EXISTS ix_queue_entries_conversation_id ON queue_entries (conversation_id);
CREATE INDEX IF NOT EXISTS ix_queue_tenant_status ON queue_entries (tenant_id, status);
CREATE INDEX IF NOT EXISTS ix_queue_tenant_status_enqueued ON queue_entries (tenant_id, status, enqueued_at);
CREATE UNIQUE INDEX IF NOT EXISTS uq_queue_open_conversation ON queue_entries (tenant_id, conversation_id)
    WHERE status IN ('waiting', 'offered', 'assigned', 'escalated');
CREATE INDEX IF NOT EXISTS ix_agent_assignments_tenant_agent ON agent_assignments (tenant_id, agent_id, created_at);
CREATE INDEX IF NOT EXISTS ix_agent_assignments_tenant_conversation ON agent_assignments (tenant_id, conversation_id, created_at);
