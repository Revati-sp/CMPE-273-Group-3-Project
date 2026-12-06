# Human escalation workflow

A virtual agent handles the conversation until a rule says a person should take it. The human-agent service then queues that conversation, offers it to one available agent, and keeps a single owner until it is transferred, reassigned, or resolved.

Code:

- `services/agent-orchestrator/app/escalation_rules.py` — when to escalate
- `services/agent-orchestrator/app/routing.py` — specialist choice, then these rules
- `libs/common/engagehub_common/handoff.py` — the handoff payload
- `services/virtual-agent-service/app/worker.py` — the supervisor attaches that payload to `handoff_requested`
- `services/human-agent-service/app/service.py` — the queue
- `scripts/demo_human_escalation.py` — one conversation, in-process

Sentiment and the history summary come from `RuleBasedProvider`. That is keyword rules. This path does not call a generative model. The handoff field `summary_method` is `rules`.

## Queue

A `handoff_requested` event on `chat.escalations` inserts one `queue_entries` row. The source event id is unique, so a redelivery does not insert a second row and does not publish a second handoff summary.

Waiting rows are ordered by priority descending, then by the time they were enqueued. An offer that is ignored for `offer_timeout_seconds` (30) returns to waiting and is not offered to that agent again. A row that is still waiting after `queue_timeout_seconds` (900) is marked `timed_out`, its priority becomes at least 4, and its reason is prefixed with `queue_timeout`. That happens once.

Offers go only to agents whose status is `available`, whose language and skills fit, who are under `max_concurrent`, and who have not rejected that conversation. The tenant on the agent must match the conversation.

## Agent states

| Status | Meaning |
|---|---|
| `offline` | Not offered work. Existing offers return to the queue. |
| `available` | Can receive an offer. |
| `busy` | Still owns conversations already accepted, and is not offered new ones. |

| Queue status | Meaning |
|---|---|
| `waiting` | No agent has it. |
| `offered` | One agent has been asked. |
| `assigned` | That agent owns it. |
| `escalated` | The owner raised the priority. They still own it. |
| `resolved` | Closed. |
| `released` | Sent back to the virtual agents. |

Accept, reject, transfer, reassign, and resolve all take the tenant advisory lock (`pg_advisory_xact_lock` on PostgreSQL; a transaction on SQLite) and then `SELECT ... FOR UPDATE` on the open row. A second accept sees the row is no longer waiting or offered and gets HTTP 409. An agent in another tenant gets 404. Reassign refuses an offline target, a target in another tenant, and a target who is already at capacity.

## Escalation rules

`escalation_reason` returns the first match:

1. The customer asked for a person (`customer_request`).
2. The text is sensitive: legal, privacy, fraud, or safety.
3. A required backend service is unavailable (`dependency_unavailable`). The virtual-agent worker sets this when product-service or order-service fails.
4. The same issue has failed three times (`repeated_failure`).
5. The supervisor requests a human (`supervisor_decision`).
6. A VIP is already frustrated (`vip_frustrated`).
7. The customer has been frustrated twice (`repeated_frustration`).
8. The intent is still unknown after two unclear messages (`uncertainty`).

Otherwise the orchestrator picks one specialist. If that specialist has no live worker, the task goes to the supervisor, and to this queue only when the supervisor is down too.

## Handoff payload

`handoff.summary.created` carries:

`tenant_id`, `conversation_id`, `customer_id`, `original_request`, `intent`, `virtual_agent`, `history_summary`, `sentiment`, `frustration_level` (`low`, `medium`, or `high`), `reason`, `actions_attempted`, `order_id`, `product_id`, `recommended_next_action`, `timestamp`, and `summary_method`.

`frustration_level` is `high` when the rules mark the text frustrated or the sentiment is at or below -0.5.

## Kafka events

Every envelope already has `event_id`, `tenant_id`, `conversation_id`, `timestamp`, and `correlation_id`. The workflow also puts `idempotency_key` in the payload. The event id is derived from that key, so a retry publishes the same id.

| Name | When | Topic |
|---|---|---|
| `handoff.summary.created` | The queue accepts a new handoff | `chat.escalations` |
| `human-agent.accepted` | An agent accepts | `chat.agent-events` |
| `human-agent.rejected` | An agent rejects an offer | `chat.agent-events` |
| `conversation.transferred` | Transfer or reassign | `chat.agent-events` |
| `conversation.resolved` | The owner resolves it | `chat.session-events` |
| `conversation.escalated` | The owner raises priority | `chat.escalations` |

The older event types (`agent_assigned`, `agent_transferred`, `conversation_resolved`, `conversation_escalated`) are still published so existing consumers keep working. Delivery is at-least-once. The consumer commits only after the handler finishes or the record is dead-lettered. A duplicate handoff is ignored because of the unique source event id.

## Demo

From the repository root, with the common library importable:

```bash
PYTHONPATH=libs/common python scripts/demo_human_escalation.py
```

The script classifies "This is ridiculous, I want a human. Where is ORD-1001?", builds the rules-based handoff, offers it to Alice, and has her accept, add a note, and resolve it. It does not call Kafka or a generative model.
