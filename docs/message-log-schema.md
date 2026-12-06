# Conversation message log: schema and migrations

Chat Service keeps every accepted chat message of the customer reply stream in an append-only PostgreSQL log. That covers agent replies from `agent.responses` and `chat.replies`, and customer messages on `/ws/customer/{conversation_id}`. Each message gets a sequence number that strictly increases within its conversation. The log is the durable source for replay after a reconnect or a pod failure.

Code: `services/chat-service/app/replies/models.py` (tables and migrations) and `app/replies/log.py` (the `MessageLog` repository). Database: `eh_chat`.

Messages on the support-chat sockets (`/ws`, `/ws/customer/{tenant_id}/{conversation_id}`, `/ws/agent/{tenant_id}/{conversation_id}`) are sequenced in Redis and published to Kafka topic `chat.messages`. Their durable copy is session-service's `transcript_messages` table, which has the same uniqueness guarantees.

## Tables

```sql
-- One row per conversation. last_sequence is the conversation's counter.
CREATE TABLE chat_conversations (
  conversation_id VARCHAR(64)  PRIMARY KEY,
  tenant_id       VARCHAR(64)  NOT NULL,
  customer_id     VARCHAR(128) NOT NULL,
  last_sequence   BIGINT       NOT NULL DEFAULT 0,
  created_at      TIMESTAMPTZ  NOT NULL
);

-- One row per accepted message. Rows are inserted, never updated or deleted.
CREATE TABLE chat_messages (
  id                BIGSERIAL    PRIMARY KEY,
  tenant_id         VARCHAR(64)  NOT NULL DEFAULT '',
  conversation_id   VARCHAR(64)  NOT NULL,
  sequence_number   BIGINT       NOT NULL,         -- 1, 2, 3, ... per conversation
  message_id        VARCHAR(64)  NOT NULL,         -- server-wide message identity
  client_message_id VARCHAR(64),                   -- sender's idempotency key; NULL for agent replies
  sender_id         VARCHAR(128) NOT NULL,
  sender_type       VARCHAR(32)  NOT NULL,         -- customer, virtual_agent, human_agent, system
  sender_name       VARCHAR(128) NOT NULL DEFAULT '',
  content           TEXT         NOT NULL,         -- the message text ("message_text")
  event_type        VARCHAR(32)  NOT NULL DEFAULT '', -- customer_message, agent_message, human_message, system_message
  customer_id       VARCHAR(128) NOT NULL DEFAULT '',
  correlation_id    VARCHAR(64)  NOT NULL DEFAULT '',
  timestamp         TIMESTAMPTZ  NOT NULL,         -- when the producer created the message
  created_at        TIMESTAMPTZ  NOT NULL,         -- when it was appended to the log
  CONSTRAINT uq_chat_messages_conversation_sequence UNIQUE (conversation_id, sequence_number),
  CONSTRAINT uq_chat_messages_conversation_client   UNIQUE (conversation_id, client_message_id),
  CONSTRAINT uq_chat_messages_message_id            UNIQUE (message_id)
);
CREATE INDEX ix_chat_messages_conversation_sequence ON chat_messages (conversation_id, sequence_number);
```

The message text is stored in the column `content`. `MessageLog.messages_after` returns it as `message_text`. The column keeps its original name so that pods still running the previous version keep working during a rolling update.

## How a message is appended

`MessageLog.append(...)`, in one transaction:

1. `SELECT ... FROM chat_conversations WHERE conversation_id = $1 FOR UPDATE` locks the conversation's row. Another writer for the same conversation, on any replica, waits here until this transaction ends. Writers for other conversations are not blocked.
2. If `client_message_id` is set and already stored for this conversation, return the stored message (`duplicate=True`). Do the same if `message_id` is already stored.
3. Otherwise set `sequence = last_sequence + 1`, update `last_sequence`, insert the row and commit.

Results:

- **No conflicting numbers.** Writers take turns through the row lock, and each reads the counter the previous one committed. `UNIQUE (conversation_id, sequence_number)` rejects a conflicting row even if a code path skipped the lock.
- **No gaps.** A transaction that fails rolls back the counter together with the row.
- **Idempotent retries.** A client that resends with the same `client_message_id`, or a Kafka redelivery with the same `message_id`, gets the original row and does not consume a number. Two retries racing each other hit the unique constraint, and the loser returns the winner's row.
- **Order.** Messages from one writer are numbered in the order it appends them. Across writers, the order is the order in which they obtain the lock.

The same `client_message_id` in two different conversations is two different messages.

## Reading

| Method | Returns |
|---|---|
| `MessageLog.messages_after(tenant_id, conversation_id, after_sequence, limit=1000)` | `LogEntry` objects (every column above) with `sequence_number > after_sequence`, ascending, scoped to the tenant |
| `MessageLog.after(conversation_id, after_sequence, limit)` | The same messages in the delivery format used by the WebSocket replay |
| `GET /api/chat/conversations/{conversation_id}/messages?after_sequence=N` | The REST form, for the conversation's customer or staff of its tenant |

## Migrations

There is no separate migration tool. At startup each Chat Service replica:

1. creates the `eh_chat` database if it is missing (`ensure_database`);
2. creates missing tables (`Base.metadata.create_all`, under a PostgreSQL advisory lock so replicas do not race);
3. on PostgreSQL, applies these idempotent statements, under advisory lock `7219005` (`models.migrate`):

```sql
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS tenant_id VARCHAR(64) NOT NULL DEFAULT '';
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS customer_id VARCHAR(128) NOT NULL DEFAULT '';
UPDATE chat_messages AS m SET tenant_id = c.tenant_id, customer_id = c.customer_id
  FROM chat_conversations AS c WHERE m.conversation_id = c.conversation_id AND m.tenant_id = '';
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS client_message_id VARCHAR(64);
ALTER TABLE chat_messages ADD COLUMN IF NOT EXISTS event_type VARCHAR(32) NOT NULL DEFAULT '';
UPDATE chat_messages SET event_type = CASE sender_type
    WHEN 'customer' THEN 'customer_message' WHEN 'human_agent' THEN 'human_message'
    WHEN 'system' THEN 'system_message' ELSE 'agent_message' END
  WHERE event_type = '';
CREATE UNIQUE INDEX IF NOT EXISTS uq_chat_messages_conversation_client
  ON chat_messages (conversation_id, client_message_id);
```

Every statement can run any number of times. On a new database the unique index already exists, because it backs the table's constraint, so the last statement does nothing. Rows written before `client_message_id` existed keep `NULL` there: their original client IDs cannot be recovered. Customer messages from that period remain idempotent through their `message_id`, which was derived from the client ID.

To add a column later, add it to the model, then append an `ADD COLUMN IF NOT EXISTS` statement (and any backfill) to `_MIGRATIONS`. Do not rename or drop a column in one step: pods running the previous version would fail during a rolling update. Add the new column first, and remove the old one in a later release.

## Tests

`services/chat-service/tests/test_message_log.py` covers sequential and concurrent appends, two replicas writing at once, duplicate and racing `client_message_id`s, replay after a sequence number, independent conversations and constraint failures. `tests/test_reply_log_postgres.py` covers the migration on an old-schema table. Run them on SQLite, or on PostgreSQL:

```bash
cd services/chat-service
../../.venv/bin/python -m pytest tests/test_message_log.py
TEST_POSTGRES_URL=postgresql+asyncpg://user:pass@localhost:5432/eh_chat_test \
  ../../.venv/bin/python -m pytest tests/test_message_log.py tests/test_reply_log_postgres.py
```
