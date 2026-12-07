# Backend: human-agent workflow, migrations, supervisor API and pluggable providers

This document covers the backend work on the `revati/backend-fixes` branch. It is additive: the WebSocket protocol, the Kafka topics, the Redis session state, the sequenced PostgreSQL log, replay, session handover, leases and fencing are unchanged. The customer, human-agent and supervisor sites are described in [support-portals.md](support-portals.md).

## Delivery guarantee

Committed messages are recovered and replayed in order without duplicate committed records. Messages still in transit before acknowledgment may need to be resent using the same client_message_id.

Kafka delivery between services is at least once. Each consumer is idempotent:

- event IDs are derived from the input, so a redelivery produces the same ID;
- Redis dedupe runs by event ID;
- unique constraints sit on message IDs, sequence numbers, queue source events and client message IDs.

This is not exactly-once processing.

## Human agents

### Statuses and presence

| Status | Set by | Meaning |
|---|---|---|
| `available` | the agent | can be offered a conversation |
| `busy` | the agent, or automatically on accept | handling a conversation; not offered another |
| `unavailable` | the agent | signed in but not taking conversations (older builds stored this as `offline`) |
| `offline` | nobody: derived | no live heartbeat: the agent is not signed in |

The agent's dashboard calls the service every few seconds. Each call refreshes a Redis heartbeat (`app/presence.py`):

- the key is `eh:human-agent:{<tenant>}:<agent_id>`;
- its TTL is `HUMAN_AGENT_HEARTBEAT_TTL_SECONDS`, 60 by default;
- its value is the time the agent came online.

When the key expires, the agent is reported `offline` and is no longer offered conversations. If Redis cannot be read, the database's `last_active_at` within the same TTL is used instead.

Only the agent sets their own status (`PUT /api/human/agents/me/status`). Supervisors cannot change it. An agent cannot set themselves Available while handling a conversation, and a disabled agent cannot become Available at all.

### Assignment rules

These are in `app/assignment.py` and `app/service.py`, and are tested in `tests/test_routing_rules.py`.

1. **Eligibility.** A conversation is offered only to an agent who is enabled, online, Available, and has no open offer and no active conversation. Each agent handles one conversation at a time.
2. **Who is first.** Among eligible agents, the one who came online first is offered the conversation. The assignment order breaks ties (Alice 1, Bob 2), then the agent ID. Language, skills, load and idle time are not used. So:
   - when Alice is busy, the next conversation goes to Bob, and the other way round;
   - when both are busy or unavailable, new conversations wait.
3. **Queue order.** The queue is strictly FIFO, by `enqueued_at` and then the entry ID. Priority, VIP tier and long waits do not reorder it.
4. **Accept before chat.** An offer must be accepted before live chat begins. Accepting makes the agent Busy and records `active_conversation_id`.
5. **Freeing the agent.** Resolving, transferring or a supervisor reassign frees the agent: Busy becomes Available when nothing is left. The next waiting customer is then offered to them immediately.
6. **Requeueing.** A rejected or expired offer returns to the queue (`conversation.requeued`) and is offered to the next eligible agent.
7. **Transfers.** A transfer goes only to an agent who is enabled, Available and free. Transferring back to the virtual agents keeps the conversation and its history.
8. **Idempotency.** Repeating accept, reject, transfer or resolve returns the current state with no new events. Concretely:
   - a second accept by the owner returns the assignment;
   - a second resolve returns the resolved entry;
   - a repeated transfer or reject is recognised from the history.
9. **Concurrency.** Every assignment step runs in one database transaction under a per-tenant advisory lock (`pg_advisory_xact_lock`). Tested on PostgreSQL:
   - two agents accepting the same conversation at the same moment get one 200 and one 409;
   - a conversation is never assigned twice.
10. **One open entry.** A conversation has at most one open queue entry. The service checks this, and a partial unique index (`uq_queue_open_conversation`) enforces it in the database. A second escalation of a queued conversation is ignored, and a redelivered handoff is stored once.
11. **Customer updates.** The customer is told their place in line ("You're number N in line"). When an agent accepts, they see "<Agent> has joined the conversation". The queue state and position are also written to the conversation's session snapshot.

### Agent record

The `human_agents` table holds:

- `id` (the agent ID, also their sign-in subject)
- `name`, `email`, `tenant_id`
- `status`, `enabled`, `assignment_order`, `active_conversation_id`
- `last_active_at`, exposed as `last_heartbeat`
- `languages`, `skills`
- `created_at`, `updated_at`

The API also reports:

- `status` (effective, derived from presence) and `chosen_status`;
- `online` and `online_since`;
- `current_conversation` and `pending_offer`;
- `handled_count`, `accepted_count` and `rejected_count`.

History is append-only:

- `agent_assignments` records each step: offered, offer_expired, accepted, rejected, transferred, reassigned, released or resolved, with the agent and the actor.
- `agent_status_changes` records each status change, with who made it and during which conversation.

## APIs

Through the gateway. Where an equivalent route already existed it was kept, and no duplicates were added.

| Requested | Route | Notes |
|---|---|---|
| GET /human-agents | `GET /api/human/agents` | extended fields (above) |
| POST /human-agents | `POST /api/human/agents` (profile) and `POST /api/auth/agents` (sign-in) | supervisor only |
| PATCH /human-agents/{id} | `PATCH /api/human/agents/{id}` | name, email, skills, languages, enabled; never status |
| PATCH /human-agents/{id}/status | `PUT /api/human/agents/me/status` | the agent's own status only |
| GET /human-agents/{id}/conversations | `GET /api/human/agents/{id}/conversations` | **new**. Agents see their own, supervisors any in the tenant; `include_closed=true` adds resolved |
| POST /conversations/{id}/accept | `POST /api/human/queue/{id}/accept` | idempotent |
| POST /conversations/{id}/reject | `POST /api/human/queue/{id}/reject` | idempotent |
| POST /conversations/{id}/transfer | `POST /api/human/conversations/{id}/transfer` | idempotent |
| POST /conversations/{id}/resolve | `POST /api/human/conversations/{id}/resolve` | idempotent |
| POST /conversations/{id}/notes | `POST /api/human/conversations/{id}/notes` | |
| GET /conversations/queue | `GET /api/human/queue` (agent), `GET /api/supervisor/queue` (supervisor) | |
| GET /conversations/{id} | `GET /api/session/conversations/{id}` | now with `last_message` in lists |
| GET /conversations/{id}/events | `GET /api/chat/conversations/{id}/events` | **new**. Committed events from the durable replay store, in sequence order, each with its idempotency key; `after_sequence`, `limit` |
| (assignment history) | `GET /api/human/conversations/{id}/assignments` | **new** |
| GET /supervisor/* | `GET /api/supervisor/{virtual-agents, human-agents, conversations, queue, metrics}` | **new**. Supervisor only (below) |
| (recovery statistics) | `GET /api/chat/live/stats` | **new**. Supervisor only |

Every route requires a token. Every service checks the role and the tenant, and customers see only their own conversations.

### Supervisor API

human-agent-service serves `/supervisor/*`. The gateway routes `/api/supervisor/` there with the prefix kept, so it cannot collide with that service's own `/queue`.

- `human-agents`: every agent, plus counts by status, `all_busy` and `none_available`.
- `queue`: every open entry with its position and waiting time, plus a summary: waiting, offered, assigned, whether the queue is empty, the longest wait, and how many are waiting too long (over 120 s).
- `virtual-agents`: the agent orchestrator's status for all eight agents (`GET /agents/status`).
- `conversations`: the tenant's conversations from session-service, each with its queue state.
- `metrics`: one summary of human agents, the queue, virtual agents (online, failing, replies, failures, escalations) and session recovery. Session recovery comes from chat-service `GET /live/stats`:
  - the tenant's handovers by state and reason, replayed messages and average recovery time, from the durable handover log;
  - the live sessions on the pod that answered, labelled as that pod's.

Each section calls the owning service with the supervisor's own token. If that service is unreachable, the section becomes `{"available": false, "error": ...}` instead of failing the request.

## Kafka events

Topics are unchanged. Conversation-scoped events are keyed by conversation ID, so they stay in order per conversation.

| Event | Topic | Producer |
|---|---|---|
| `conversation.escalated` | `chat.escalations` (`escalation_requested`, `handoff_requested`, `conversation.escalated`) | orchestrator, virtual-agent supervisor, human-agent |
| `handoff.summary.created` | `chat.escalations` | human-agent |
| `human-agent.assigned` (an offer awaiting acceptance) | `chat.agent-events` | human-agent |
| `human-agent.accepted`, `human-agent.rejected` | `chat.agent-events` | human-agent |
| `conversation.transferred`, `conversation.requeued` | `chat.agent-events` | human-agent |
| `conversation.resolved` | `chat.session-events` | human-agent |
| `human-agent.status.changed` | `chat.agent-events` | human-agent |

Every event carries `event_id`, `tenant_id`, `timestamp`, `correlation_id` and `payload.idempotency_key`. Conversation events also carry `conversation_id` and `customer_id`. `human-agent.status.changed` carries:

- `agent_id`, `previous_status`, `status`, `changed_by` and `timestamp` in its payload;
- `conversation_id` and `customer_id` when the change belongs to a conversation.

**`idempotency_key` stays in the payload, not the envelope.** `EventEnvelope` rejects unknown fields (`extra="forbid"`). During a rolling update, a consumer still on the old version would reject an envelope carrying a new field and dead-letter the event, so adding it there is not backward compatible.

Consumers:

- **Consumer groups:** `human-agent-queue`, `agent-orchestrator`, `va-<agent>`, `va-supervisor-escalations`, `chat-conversation-events`, and others.
- **Commits:** offsets are committed after the handler succeeds or the event is dead-lettered.
- **Retries:** failures are retried with exponential backoff, then dead-lettered.
- **Restarts:** a restarted consumer resumes from the committed offset.

## Redis keys

All keys are Redis Cluster compatible: everything for one conversation, or one tenant's agents, shares a hash tag.

| Key | Owner | Contents |
|---|---|---|
| `eh:{<tenant>:<conversation>}:session` | shared | the session snapshot: owner pod, sequence, acknowledgments, workflow state, current agent; **new: `queue_state`, `queue_position`** |
| `eh:{<tenant>:<conversation>}:live` and related keys | chat-service | lease, owner generation (fencing token), heartbeat, delivered and acknowledged cursors, pending buffer, handover |
| `eh:human-agent:{<tenant>}:<agent>` | human-agent | **new**: presence heartbeat with TTL; value = online since |
| `eh:va-stats:<tenant>:<agent>`, `eh:va-active:<tenant>:<agent>`, `eh:va-inflight:<agent>` | virtual-agent workers | per-tenant activity for the supervisor console |
| `eh:{workers:...}:heartbeats` | virtual-agent workers | worker liveness (sorted set) |
| `eh:dedupe:<group>:<event_id>` | consumers | processed-event markers |

The compacted Kafka snapshot (`chat.live-session-state`) gains optional fields: `workflow_state`, `current_agent_type`, `current_agent_id`, `current_agent_name`, `queue_state` and `queue_position`. Older readers ignore them, and older records read as empty.

## Database migrations

chat-service and human-agent-service no longer depend on `create_all` or ad-hoc `ALTER` statements. On PostgreSQL they apply versioned SQL files (`services/<service>/migrations/NNNN_name.sql`) through `engagehub_common.migrations`:

- **Tracking:** applied versions and their checksums are recorded in `schema_migrations`. A file changed after it was applied is reported and not run again.
- **Concurrency:** all pending migrations run in one transaction under an advisory lock, so replicas starting together apply each migration exactly once (tested).
- **`0001_baseline`:** every table with its constraints and foreign keys. Generated from the models by `scripts/db/render_baseline.py`.
- **`0002_upgrade_existing`:** idempotent upgrades for databases created by older builds:
  - adds missing columns, and backfills them for chat messages;
  - renames the stored `offline` status to `unavailable`;
  - releases duplicate open queue entries before the unique index is created;
  - adds foreign keys `NOT VALID`: enforced for new rows without failing on old ones (`VALIDATE CONSTRAINT` can be run after a review);
  - creates every index, including the tenant-scoped ones.

The schema changes:

- **Foreign keys:**
  - `chat_messages` → `chat_conversations`;
  - `queue_entries.offered_to` and `.assigned_to` → `human_agents`;
  - `agent_assignments` → `queue_entries` and `human_agents`;
  - `agent_status_changes` → `human_agents`.
- **Tenant-scoped indexes:** `ix_chat_messages_tenant_conversation`, `ix_chat_session_handovers_tenant`, `ix_human_agents_tenant_enabled`, `ix_queue_tenant_status_enqueued`, and the history tables' `(tenant_id, …)` indexes.

Unit tests run on SQLite, where the schema comes from the models. With `TEST_POSTGRES_URL` set, the whole chat-service and human-agent suites run on PostgreSQL through the migrations, including tests on a fresh database, an older database and parallel replicas. The other services still use `create_all` (future work).

## Pluggable providers

Another company connects its own systems by configuration. A setting names either a built-in provider or a Python class as `package.module:Name`; the package only has to be installed. Implemented in `engagehub_common/plugins.py`.

| Seam | Setting | Built in | Contract |
|---|---|---|---|
| Identity | `AUTH_PROVIDER` | `""` (EngageHub tokens), `introspection` (OAuth 2.0 RFC 7662: `AUTH_INTROSPECTION_URL`, client ID and secret, `AUTH_TENANT_CLAIM`, `AUTH_ROLE_CLAIM`, cached `AUTH_CACHE_SECONDS`) | `TokenVerifier.verify(token) -> Principal`, chained after EngageHub's own HS256 tokens. Used by every HTTP route and by the chat WebSocket handshakes. |
| AI model | `LLM_PROVIDER` | `rules` | `LLMProvider.classify(text)`, `.summarize(transcript)` |
| Products and orders | `DOMAIN_PROVIDER` | `http` (EngageHub's services, or any system with the same REST contract at `PRODUCT_SERVICE_URL` and `ORDER_SERVICE_URL`) | `DomainProvider`: `search_products`, `recommendations`, `get_order`, `list_orders`, `create_return`. Checked at start-up. |
| Notifications | `NOTIFICATION_PROVIDER` | `local`, `webhook` (`NOTIFICATION_WEBHOOK_URL`, `…_SECRET`) | `Notifier.send(...)` |
| Human support | `HUMAN_HANDOFF_PROVIDER` | `builtin`, `webhook` (`HUMAN_HANDOFF_WEBHOOK_URL`, `…_SECRET`) | `HandoffForwarder.forward(event, handoff)`. The EngageHub queue still holds the conversation. |

Docker Compose fills the identity seam with Keycloak 26 (`deploy/keycloak/engagehub-realm.json`) and sets `AUTH_PROVIDER=introspection` on every service. No service waits for Keycloak to start: a password token is checked locally, and a Keycloak token fails closed with "identity provider unavailable" until Keycloak answers. The realm holds the same demo users, with the same ids, and puts `tenant_id` and `role` on the access token. Those two attributes are visible and editable by an administrator only, so a signed-in user cannot change their own role or tenant. The web client is public, requires S256 PKCE, and cannot use the password grant. The confidential client `engagehub-api` can only introspect, and Keycloak reports a token active to it only when the token is addressed to that client. Access tokens last 8 hours. The web app does not use refresh tokens. `start-dev` is for this local demo, not a production deployment. The first launch builds Keycloak and takes a few minutes; later launches of the same container are quicker. The realm is imported only while the `keycloak` volume is empty. The Kubernetes manifests are unchanged and keep issuing EngageHub tokens. Chrome and Firefox accept Keycloak's `Secure` cookies on `http://localhost`; Safari does not, so sign-in there needs HTTPS.

How webhooks behave:

- **Signing:** `X-EngageHub-Signature: sha256=<hmac>` signs the body, and `X-EngageHub-Event-Id` stays the same across retries.
- **Retries:** network errors, 429 and 5xx responses are retried by the Kafka consumer; other 4xx responses are dead-lettered.
- **Redelivered handoffs** are forwarded again; the receiver drops repeats by event ID.

## Running the demos

```bash
docker compose up -d --build
pip install -r scripts/requirements.txt

python scripts/demo_support_flow.py                        # Alice and Bob routing, live chat, supervisor metrics
python scripts/chaos/live_chat_failover.py --mode pause    # failover, replay and fencing of the resumed instance
python scripts/chaos/live_chat_failover.py --mode partition
python scripts/chaos/live_chat_failover.py --mode kill
python scripts/chaos/live_chat_failover.py --mode stop
```

Each needs Alice and Bob with no conversation open. `demo_support_flow.py` resolves what it opened.

The browser demo is in [support-portals.md](support-portals.md#demo):

- customer site: http://localhost:18080/customer
- human-agent site: http://localhost:18080/human-agent/login
- supervisor console: http://localhost:18080/supervisor

PostgreSQL-dependent tests:

```bash
TEST_POSTGRES_URL=postgresql+asyncpg://user:pass@host:5432/eh_test python -m pytest services/chat-service/tests
TEST_POSTGRES_URL=postgresql+asyncpg://user:pass@host:5432/eh_test python -m pytest services/human-agent-service/tests
```

## Evidence

These are actual outputs, saved under `evidence/backend-fixes/`:

| File | What ran |
|---|---|
| `postgres-tests.txt` | chat-service (296 passed) and human-agent-service (73 passed) on PostgreSQL 14.20 (a temporary local instance) |
| `compose-migration-upgrade.txt` | the migrations upgrading the existing Compose databases; two chat-service replicas started together, one applied them |
| `compose-failover-pause.txt` | pause: lease expiry, claim at generation 2, replay 8–11, no gaps or duplicates; the resumed instance's write refused (close 4409) with nothing committed |
| `compose-failover-partition.txt`, `-kill.txt`, `-stop.txt` | the same recovery after a network disconnect, SIGKILL and SIGTERM (stop hands over by release) |
| `compose-support-flow.txt` | the Alice and Bob routing demo on the running stack |

Not run: Kubernetes. kind is installed but no cluster exists, and creating one with the service images needs more disk than was free. The Kubernetes paths of the failover script (`--platform kubernetes`) are covered by unit tests only.

## Limitations and future work

- **Supervisor live-session count is per pod.** It covers only the pod that answered. Handover statistics come from the durable log and cover all pods.
- **Foreign keys added to existing tables are `NOT VALID`** until someone reviews legacy rows and runs `VALIDATE CONSTRAINT`.
- **The other eight services** still create their schema with `create_all`.
- **Online state is approximate.** It follows the dashboard's polling: an agent who closes the tab without signing out shows online until the heartbeat TTL passes.
- **Off-topic detection is keyword-based** with the built-in rule provider. A company model (`LLM_PROVIDER`) can do better.
