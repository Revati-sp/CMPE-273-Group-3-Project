-- Bring a database created by an older build up to the baseline, then create every index.
-- Idempotent: on a database created by 0001 the column statements and backfills change nothing.

-- Columns added to chat_messages after it first shipped (previously applied at start-up).
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT '';
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS customer_id VARCHAR(128) NOT NULL DEFAULT '';
UPDATE chat_messages AS m SET tenant_id = c.tenant_id, customer_id = c.customer_id
FROM chat_conversations AS c WHERE m.conversation_id = c.conversation_id AND m.tenant_id = '';
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS client_message_id VARCHAR(64);
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS event_type VARCHAR(32) NOT NULL DEFAULT '';
UPDATE chat_messages SET event_type = CASE sender_type WHEN 'customer' THEN 'customer_message'
    WHEN 'human_agent' THEN 'human_message' WHEN 'system' THEN 'system_message' ELSE 'agent_message' END
WHERE event_type = '';
-- On a database created by 0001 this index already backs the unique constraint.
CREATE UNIQUE INDEX IF NOT EXISTS uq_chat_messages_conversation_client ON chat_messages (conversation_id, client_message_id);

-- Every message belongs to a conversation. NOT VALID: enforced for new rows without failing
-- on rows an older build may have left; VALIDATE CONSTRAINT can be run once they are checked.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_chat_messages_conversation') THEN
        ALTER TABLE chat_messages ADD CONSTRAINT fk_chat_messages_conversation
            FOREIGN KEY (conversation_id) REFERENCES chat_conversations (conversation_id) ON DELETE CASCADE NOT VALID;
    END IF;
END $$;

-- Indexes (scripts/db/render_baseline.py --indexes), including tenant-scoped ones.
CREATE INDEX IF NOT EXISTS ix_chat_conversations_customer_id ON chat_conversations (customer_id);
CREATE INDEX IF NOT EXISTS ix_chat_conversations_tenant_id ON chat_conversations (tenant_id);
CREATE INDEX IF NOT EXISTS ix_chat_session_handovers_conversation ON chat_session_handovers (conversation_id, started_at);
CREATE INDEX IF NOT EXISTS ix_chat_session_handovers_tenant ON chat_session_handovers (tenant_id, conversation_id);
CREATE INDEX IF NOT EXISTS ix_chat_messages_conversation_sequence ON chat_messages (conversation_id, sequence_number);
CREATE INDEX IF NOT EXISTS ix_chat_messages_tenant_conversation ON chat_messages (tenant_id, conversation_id, sequence_number);
