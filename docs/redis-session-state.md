# Redis session state

EngageHub keeps live, fast-changing state in Redis (Redis Cluster in Docker Compose and Kubernetes). Durable records live elsewhere: messages in PostgreSQL and Kafka. Redis state can therefore expire or be lost without losing a message; it only makes reconnects and failover fast and lets any Chat Service replica continue a conversation.

This document covers the live-conversation session added for the live-chat endpoints, then lists every Redis key the platform uses.

## Live-conversation session

Used by `/ws/customer/{tenant_id}/{conversation_id}` and `/ws/agent/{tenant_id}/{conversation_id}` ([protocol](chat-websocket-protocol.md)). Code: `services/chat-service/app/live_session.py`.

### Keys

| Key | Type | Holds |
|---|---|---|
| `eh:{<tenant_id>:<conversation_id>}:live` | hash | The session fields below |
| `eh:{<tenant_id>:<conversation_id>}:live:unacked` | sorted set | Message IDs delivered to the customer but not yet acknowledged; score = sequence number |
| `eh:{<tenant_id>:<conversation_id>}:live:pending` | list | `"<sequence>|<frame JSON>"` for messages whose send failed when a socket broke, oldest first |

- **One cluster slot.** The part in braces, `{tenant:conversation}`, is a Redis Cluster hash tag, so all three keys hash to the same slot. That is what lets each Lua script read and change them together atomically. The support-chat keys for the same conversation (`eh:{t:c}:session` and others, below) share the same tag.
- **Tenant isolation.** The tenant ID is part of every key, and every lookup is made with the tenant from the caller's signed token. One tenant cannot reach another tenant's session even if it guesses a conversation ID. `get` also checks the stored `tenant_id`.

### Hash fields

| Field | Meaning |
|---|---|
| `tenant_id`, `conversation_id` | Identity |
| `state` | `active`, `reconnecting`, `handover_started`, `handover_completed`, `recovery_failed` or `closed` (below) |
| `owner_pod`, `owner_generation`, `previous_owner_pod` | The pod holding the customer's connection; a counter incremented by each customer claim (the fencing token); the pod before it |
| `owner_lease_expires_at` | Unix time the owner's lease ends; 0 when released ([handover](session-handover.md)) |
| `owner_heartbeat` | Unix time of the owner's last lease renewal (used to measure how long a conversation had no live owner) |
| `handover_from_pod`, `handover_to_pod`, `handover_from_generation`, `handover_to_generation`, `handover_reason`, `handover_started_at`, `handover_completed_at`, `handover_error` | The latest handover |
| `customer_state`, `customer_id`, `customer_connection_id`, `customer_pod` | `connected` or `disconnected`, and which connection and pod |
| `agent_state`, `agent_id`, `agent_connection_id`, `agent_pod` | The same for the support agent |
| `last_delivered_sequence` | Highest sequence sent to the customer |
| `last_acknowledged_sequence`, `last_acknowledged_message_id` | Highest sequence the customer confirmed (the cursor) |
| `last_heartbeat`, `last_heartbeat_at` | Last sign of life, as Unix time and ISO 8601 |
| `created_at`, `updated_at` | ISO 8601 |

### States

`active`, `reconnecting`, `handover_started`, `handover_completed`, `recovery_failed` and `closed`. The state machine, the lease and the fencing rules are in [session-handover.md](session-handover.md).

A clean customer close (WebSocket code 1000 or 1001) marks the customer `disconnected` and releases the lease but leaves the state unchanged.

### Operations

Each is one Lua script over the three keys, so it is atomic. Each also refreshes the TTL of all three.

| Operation | Effect |
|---|---|
| `claim` | Creates the session if needed. A customer connection asks for ownership: refused as `busy` while another pod holds a live lease; otherwise `owner_generation + 1`, a new lease, the pod and connection recorded, and `handover_started` if another pod owned it. An agent connection only records the agent. |
| `complete(generation)` | After the replay: `handover_started` becomes `handover_completed`; `reconnecting` and `recovery_failed` become `active`. Refused for an old generation. (`activate` is the earlier name.) |
| `fail(generation, error)` | Recovery failed: `recovery_failed`, the error stored, the lease released. |
| `verify(generation)` | `ok` if the generation still owns the conversation, else `stale`, `closed` or `missing`. Checked before every customer write. |
| `record_delivered(generation, seq, message_id)` | Adds the ID to `unacked` (unless already acknowledged) and raises `last_delivered_sequence`. Refused for an old generation. |
| `acknowledge(generation, seq)` | Moves the cursor forward only. An ack at or below the cursor is `duplicate`; one above `last_delivered_sequence` is `beyond`; both change nothing. Otherwise removes acknowledged IDs from `unacked` and acknowledged frames from `pending`. Refused for an old generation (`stale`). |
| `buffer(seq, frame)` | Appends to `pending`, keeping the newest `LIVE_PENDING_BUFFER_MAX`. Skipped if already acknowledged. |
| `drain` | Returns and empties `pending`. On reconnect, frames the replay did not already resend are sent. |
| `heartbeat(role, connection, generation)` | Updates `last_heartbeat`; for the owner, renews the lease. Reports `stale` if a newer connection or generation replaced this one. |
| `disconnect(role, connection, clean, generation)` | Marks the participant disconnected; the owner releases its lease, and an unexpected customer drop sets `reconnecting`. Ignored for a replaced connection. |
| `close` | `closed`, with the shorter TTL. |
| `get` | Session lookup, for example after a reconnect: the hash, the unacknowledged IDs and the buffer length. `None` if missing or expired. |

Because ack and delivery updates carry `owner_generation`, a pod whose customer connection was replaced (for example, by a reconnect to another pod during a network partition) cannot move the cursor afterwards.

### TTL and heartbeat

- Every write refreshes the TTL of the three keys to `LIVE_SESSION_TTL_SECONDS` (default 3600).
- The live endpoints send a heartbeat on client frames, at most once every `LIVE_HEARTBEAT_SECONDS` (default 10). The owning pod also renews its lease from a background task every `min(LIVE_HEARTBEAT_SECONDS, LIVE_OWNER_LEASE_SECONDS / 3)` seconds while the customer's socket is open, so an idle customer does not lose ownership.
- A session with no activity for the TTL expires. The next connection starts a new session (generation 1). Nothing is lost: the messages are in the durable log, and the support-chat session keeps the acknowledgement for replay.
- A closed session expires after `LIVE_SESSION_CLOSED_TTL_SECONDS` (default 300).

### Redis failures

Store calls raise `LiveSessionUnavailable` when Redis cannot be reached. The live endpoints never fail a chat because of it: `LiveSessionTracker` logs one warning and stops updating the session for that connection. Messages are still accepted, sequenced and replayed through the support-chat session and the durable log. If the support-chat session itself cannot be reached, the connection is refused with close code `1013`, and the client reconnects later.

## Every Redis key in the platform

| Key | Type | Owner | Purpose | TTL |
|---|---|---|---|---|
| `eh:{t:c}:live`, `:live:unacked`, `:live:pending` | hash, sorted set, list | chat-service (live endpoints) | Live-conversation session (above) | `LIVE_SESSION_TTL_SECONDS` |
| `eh:{t:c}:session` | hash | chat-service, agents, human-agent | Support-chat session: sequence counter, workflow and assignment, per-participant connection epochs and acks | `SESSION_TTL_SECONDS` (24 h) |
| `eh:{t:c}:idem` | hash | same | Idempotency keys to their sequence and message | same |
| `eh:{t:c}:pending` | hash | same | Messages reserved but not yet confirmed by Kafka (finished by reconciliation) | same |
| `eh:{t:c}:log` | sorted set | same | Recent messages not yet acknowledged by the customer, for fast replay | same |
| `chat:session:{conversation}:{customer}` | hash | chat-service (reply stream) | Versioned session snapshot with lease and fencing; mirrored to Kafka `chat.session-state` | `SESSION_SNAPSHOT_TTL_SECONDS` |
| `chat:cursor:{conversation}:{customer}` | string (JSON) | chat-service (reply stream) | Last acknowledged message | `CURSOR_TTL_SECONDS` (7 days) |
| `chat:delivered:{conversation}:{customer}` | string | chat-service (reply stream) | Highest sequence delivered (validates REST acks) | same |
| `eh:{workers:global}:heartbeats` | sorted set | virtual agents | Live worker instances per agent type | members age out |
| `eh:dedupe:{group}:{event_id}` | string | Kafka consumers (for example `chat-conversation-events`, [chat-kafka-events.md](chat-kafka-events.md)) | Event already processed by a consumer group | 7 days |

`{t:c}` stands for `{<tenant_id>:<conversation_id>}`. The `chat:*` keys have no braces: each of their operations touches one key, which is cluster-safe without a hash tag.
