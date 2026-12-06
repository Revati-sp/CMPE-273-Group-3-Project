# Chat Kafka event contracts

This document lists the Kafka topics used by chat, their record keys, the consumer groups that read them, and the schemas of the records. It also explains how live chat recovers from Kafka without duplicates. Topic names and partition counts are defined in `libs/common/engagehub_common/topics.py` (`TOPIC_SPECS`), which the topic provisioning job reads.

## Topics

| Topic | Key | Partitions | Cleanup | Schema | Producer |
|---|---|---|---|---|---|
| `chat.messages` | `conversation_id` | 12 | delete, 14 days | `EventEnvelope` (message types) | `ConversationLog`: chat-service, virtual-agent-service, human-agent-service |
| `chat.conversation-events` | `<tenant_id>:<conversation_id>` | 12 | delete, 14 days | `ConversationEvent` | `ConversationLog`, with every `chat.messages` message |
| `chat.conversation-events.dlq` | as the source record | 3 | delete, 30 days | `EventEnvelope`, type `dead_letter` | chat-service consumer runner |
| `chat.live-session-state` | `<tenant_id>:<conversation_id>` | 12 | **compact** | `LiveSessionSnapshot` | chat-service live endpoints |
| `chat.session-state` | `conversation_id` | 12 | **compact** | `SessionStateUpdated` | chat-service reply stream |
| `chat.session-state.dlq` | as the source record | 3 | delete, 30 days | `EventEnvelope`, type `dead_letter` | chat-service consumer runner |
| `chat.session-events` | `conversation_id` | 6 | delete, 7 days | `EventEnvelope` | chat-service, human-agent-service |
| `chat.replies` | `conversation_id` | 12 | delete, 14 days | `VirtualAgentReplyProduced` | fake reply producer |
| `agent.responses` | `conversation_id` | 12 | delete, 14 days | `EventEnvelope`, type `agent_response` | virtual-agent-service |
| `chat.replies.delivery` | `conversation_id` | 12 | delete, 1 day | `SequencedMessage` | chat-service reply consumers |
| `chat.replies.dlq` | as the source record | 3 | delete, 30 days | `EventEnvelope`, type `dead_letter` | chat-service consumer runner |
| `chat.dead-letter-events` | as the source record | 3 | delete, 30 days | `EventEnvelope`, type `dead_letter` | every other consumer |

Every key keeps one conversation in one partition, so the records of a conversation are read in the order they were written. Every topic requires `min.insync.replicas=2`, and producers wait for `acks=all`.

`chat.messages` is unchanged. Its `EventEnvelope` schema rejects unknown fields, so adding fields would break consumers still running the previous version during a rolling update. The fields that live chat needs for idempotent recovery are therefore published on the new topic `chat.conversation-events`.

## Consumer groups

| Group | Topics | Service | Commit | Duplicate protection | Failures |
|---|---|---|---|---|---|
| `chat-conversation-events` | `chat.conversation-events` | chat-service (all pods share it) | after the record is stored or dead-lettered | Redis `eh:dedupe:chat-conversation-events:<event_id>`, plus unique constraints | database outage: retried until it clears; other errors: 4 attempts with backoff, then `chat.conversation-events.dlq` |
| `chat-replies-consumer` | `chat.replies` | chat-service | after append or dead-letter | unique `message_id` in `chat_messages` | outage retried; otherwise `chat.replies.dlq` |
| `chat-agent-responses-consumer` | `agent.responses` | chat-service | same | same | same |
| (none: every pod reads) | `chat.messages`, `chat.session-events`, `chat.agent-events`, `chat.escalations` | chat-service | no commit, starts at latest | sockets drop repeats by sequence number | logged |
| (none: every pod reads) | `chat.replies.delivery` | chat-service | no commit, starts at latest | sockets drop repeats by sequence number | `chat.replies.dlq` |
| (none: every pod reads) | `chat.session-state`, `chat.live-session-state` | chat-service | no commit, starts at earliest | newer snapshot wins (see below) | `chat.session-state.dlq` |
| `session-materializer` | `chat.messages`, `chat.session-events`, `chat.agent-events`, `chat.escalations` | session-service | after processing | unique constraints on the transcript | `chat.dead-letter-events` |
| `agent-orchestrator` | `chat.messages` | agent-orchestrator | after processing | Redis dedupe by event ID | `chat.dead-letter-events` |
| `analytics-service` | `chat.analytics`, `chat.messages`, `chat.session-events`, `chat.escalations` | analytics-service | after processing | processed-event table | `chat.dead-letter-events` |

All of these use the shared runner in `libs/common/engagehub_common/messaging/consumer.py`. Auto-commit is off (`enable_auto_commit=False`). The runner commits a batch's offsets only after every record in it was handled or dead-lettered. A crash before the commit redelivers the records, so every handler is idempotent.

## Schemas

### `ConversationEvent` (`chat.conversation-events`)

Defined in `libs/common/engagehub_common/conversation_events.py`. Consumers ignore unknown fields, so fields can be added without breaking them.

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | int | `1` |
| `event_id` | string | Same as the `chat.messages` event: one logical event on two topics |
| `event_type` | string | `customer_message`, `agent_message`, `human_message` or `system_message` |
| `tenant_id`, `conversation_id`, `customer_id` | string | Identity; tenant and conversation also form the key |
| `message_id` | string | Server-assigned message identity |
| `client_message_id` | string or null | The sender's idempotency key (customer and human-agent messages) |
| `sequence_number` | int ≥ 1 | Position in the conversation, assigned in Redis when the message was accepted |
| `producer_id` | string | The pod that published the record |
| `producer_service` | string | The service that accepted the message |
| `correlation_id` | string | Tracing |
| `timestamp` | ISO 8601 | When the message was created |
| `payload` | object | `text`, `sender {type, id, name}`, `client_message_id`, `metadata`: the same as on `chat.messages` |

```json
{"schema_version": 1, "event_id": "3f6c…", "event_type": "customer_message",
 "tenant_id": "acme", "conversation_id": "b81d…", "customer_id": "cust-acme-dana",
 "message_id": "9a0e…", "client_message_id": "client-msg-0001", "sequence_number": 2,
 "producer_id": "chat-service-7d9f-x2", "producer_service": "chat-service", "correlation_id": "c1e2…",
 "timestamp": "2026-12-05T12:00:02Z",
 "payload": {"text": "My order is late", "sender": {"type": "customer", "id": "cust-acme-dana", "name": "Dana"},
             "client_message_id": "client-msg-0001"}}
```

The idempotency key of a record is `<tenant_id>:<conversation_id>:<sequence_number>`.

### `LiveSessionSnapshot` (`chat.live-session-state`, compacted)

Defined in `services/chat-service/app/live_snapshots.py`. Published after a completed claim, an acknowledgement, a disconnect and a close. Publishing is best effort: Redis holds the live copy, and the next change publishes again.

| Field | Meaning |
|---|---|
| `event_id`, `event_type` (`LiveSessionSnapshot`), `correlation_id`, `timestamp`, `producer_id` | Record identity |
| `tenant_id`, `conversation_id` | Key |
| `state`, `owner_pod`, `owner_generation` | Ownership ([session-handover.md](session-handover.md)) |
| `last_acknowledged_sequence`, `last_acknowledged_message_id`, `last_delivered_sequence` | The cursor |

Each pod keeps the newest snapshot per conversation in memory. Snapshots are ordered by `(last_acknowledged_sequence, last_delivered_sequence, timestamp)`. Acknowledgements only move forward, which keeps this order correct even after a Redis reset restarts the owner generation. An older or repeated snapshot never replaces a newer one.

### `EventEnvelope` and dead letters

`chat.messages`, `chat.session-events`, `agent.responses` and the dead-letter topics use `EventEnvelope` (`libs/common/engagehub_common/events.py`). A dead letter has `event_type: dead_letter` and a deterministic `event_id` derived from the source topic, partition, offset and group. Its `payload` holds `reason` (`schema_validation`, `non_retryable` or `handler_failed`), `consumer_group`, `source_topic`, `source_partition`, `source_offset` and the `original` record.

`SessionStateUpdated`, `VirtualAgentReplyProduced` and `SequencedMessage` are described in the README section on the reply stream and in `services/chat-service/app/replies/`.

## Live-chat recovery

### Publication

`ConversationLog.append` (1) reserves a sequence number in Redis under the sender's idempotency key, (2) publishes the envelope to `chat.messages` and the `ConversationEvent` to `chat.conversation-events`, and (3) commits in Redis and acknowledges the sender. If a publish fails, the sender is not acknowledged and retries with the same `client_message_id`. The reservation returns the original identity, so the retry republishes the same `event_id`, `message_id` and `sequence_number`.

### Consumption

The `chat-conversation-events` group stores each record in the PostgreSQL table `chat_conversation_events` (database `eh_chat`):

```sql
CREATE TABLE chat_conversation_events (
  id                BIGSERIAL PRIMARY KEY,
  event_id          VARCHAR(64)  NOT NULL,
  tenant_id         VARCHAR(64)  NOT NULL,
  conversation_id   VARCHAR(64)  NOT NULL,
  sequence_number   BIGINT       NOT NULL,
  message_id        VARCHAR(64)  NOT NULL,
  client_message_id VARCHAR(64),
  event_type        VARCHAR(32)  NOT NULL,
  producer_id       VARCHAR(128) NOT NULL,
  body              TEXT         NOT NULL,   -- the ConversationEvent JSON
  kafka_partition   INTEGER      NOT NULL,
  kafka_offset      BIGINT       NOT NULL,
  created_at        TIMESTAMPTZ  NOT NULL,
  CONSTRAINT uq_chat_conversation_events_seq        UNIQUE (tenant_id, conversation_id, sequence_number),
  CONSTRAINT uq_chat_conversation_events_event_id   UNIQUE (event_id),
  CONSTRAINT uq_chat_conversation_events_message_id UNIQUE (message_id)
);
```

| Record | Result |
|---|---|
| New sequence number | Stored |
| Same event delivered again (same sequence and message ID) | Ignored as a duplicate; the offset is committed |
| Sequence number already held by a different message, or a known ID at a different sequence | `non_retryable`: dead-lettered, the stored row is never overwritten |
| Invalid JSON or schema | `schema_validation`: dead-lettered |
| Database unavailable | Retried in place until it recovers; the offset is not committed meanwhile |
| Any other error | Retried with exponential backoff (`CONSUMER_MAX_ATTEMPTS`, default 4), then dead-lettered |

Records may arrive out of order: two pods can accept messages 5 and 6 for one conversation and publish 6 first. They are stored by sequence number whatever the arrival order.

### Replay after a cursor

`KafkaReplay` (`services/chat-service/app/conversation_events.py`):

1. **Cursor.** The customer's last acknowledged sequence from the Redis live session (`eh:{t:c}:live`). If Redis has lost the session, the latest `chat.live-session-state` snapshot is used. The higher of the two wins.
2. **Missing events.** Stored events after the cursor.
3. **Order.** They are sorted by sequence number, and only the contiguous run after the cursor is returned. Replay stops at a gap until the missing record arrives, so a message is never shown out of order.

On a WebSocket connect or reconnect, ChatCore serves the replay from the Redis hot buffer when it is complete. If it is not, ChatCore fills the gaps from this store (source `kafka`), and only then asks session-service. A plain `connect` resumes after the Redis cursor, or the snapshot cursor if that is ahead of what the support-chat session remembers.

### No duplicates

- **Database records:** the unique constraints above, plus the Redis dedupe check by `event_id` before the handler runs.
- **WebSocket messages:** each connection remembers the sequence numbers it has sent. A replayed message or a redelivered fan-out record is skipped if it was already sent.
- **Client retries:** a resent `client_message_id` returns the original message as `duplicate: true` and consumes no new sequence number.

Tests: `services/chat-service/tests/test_kafka_replay.py`.
