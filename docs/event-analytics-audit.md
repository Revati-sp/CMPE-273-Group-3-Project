# Event processing, notifications, analytics, and audit

Kafka delivers each record at least once. Consumers validate the envelope, apply it once per `event_id`, and commit the offset only after the record is applied or copied to the dead-letter topic. A restart continues from the committed offset. This is not an exactly-once guarantee across the broker and the database.

The notification adapter is local. It records the delivery in this process. It does not send email or SMS.

## Topics and consumer groups

| Topic | Group | What it does |
|---|---|---|
| `chat.notifications` | `notification-service` | Requested notifications |
| `commerce.events` | `notification-service` | Return and refund facts that become notifications |
| `chat.escalations`, `chat.agent-events`, `chat.session-events` | `notification-service` | Escalation, acceptance, resolution, and session recovery |
| `chat.analytics`, `chat.messages`, `chat.session-events`, `chat.escalations`, `chat.agent-events`, `commerce.events`, `chat.dead-letter-events` | `analytics-service` | Counters |
| `chat.audit-events`, `chat.agent-events`, `chat.escalations`, `chat.session-events`, `commerce.events` | `audit-service` | Append-only audit rows |

Offsets are committed by the shared consumer after the handler returns or the record is dead-lettered. A handler exception is retried up to `consumer_max_attempts` (default 4) with exponential backoff. A `NonRetryableError`, including a missing notification field or an invalid envelope, goes to `chat.dead-letter-events` without those retries. The dead-letter record keeps `event_id`, `tenant_id`, and `correlation_id`.

## Notification states

| Status | Meaning |
|---|---|
| `pending` | The row exists and delivery has not finished |
| `sent` | The local adapter accepted it |
| `failed` | The last attempt hit a temporary error. The consumer retries |
| `dead-lettered` | The adapter rejected it permanently. The Kafka record is also on the dead-letter topic |

The primary key is the source `event_id`. A second delivery of a `sent` or `dead-lettered` row is ignored. `correlation_id` is stored on the row. Temporary failures increment `attempts` and are retried by the consumer. A database error before the insert is also retried, then dead-lettered if it keeps failing.

These event types become a notification when the envelope has a customer id:

- `return.requested` — order status changed
- `return.approved`
- `refund.completed`
- `handoff_requested`, `conversation_escalated`, `conversation.escalated`
- `agent_assigned`, `human-agent.accepted`
- `conversation_resolved`, `conversation.resolved`
- `session_migrated`, `session_replayed` — session recovered

`notification_requested` is delivered as published. Each attempt also publishes `notification.outcome` on `chat.analytics` so the counters can see retries and dead letters. That outcome id is derived from the source event, the status, and the attempt, so a redelivery of the same attempt does not count twice.

## Analytics

Counters live in `daily_metrics`, one row per tenant, day, metric, and dimension. `processed_events.event_id` is inserted in the same transaction as the counter change. A repeated event id does not add to the business counter. It does add one to `duplicates_prevented` for that extra delivery.

| Overview field | Calculation |
|---|---|
| `conversations_started`, `messages_total` | Per tenant, from conversation and message events |
| `messages_by_agent` | `agent_routed` payloads, by virtual-agent type |
| `escalations` | Handoff and escalation events |
| `average_response_seconds` | Mean of `response_seconds` on routed events |
| `average_human_wait_seconds` | Mean of `wait_seconds` on assignment events |
| `session_handovers` | `session_migrated` events |
| `messages_replayed` | `session_replayed` counts |
| `order_return_events` | Return and refund events |
| `retry_count` | `notification.outcome` with status `failed` |
| `dead_letter_count`, `failed_events` | `dead_letter` events |
| `duplicates_prevented` | Extra deliveries of an event id already counted |
| `notification_success_rate` | `sent / (sent + dead-lettered)` once either has been seen |

An admin token reads only that tenant's rows.

## Audit

`GET /audit` is admin-only and filtered by the token's tenant. Each row stores:

- `event_id`, `tenant_id`, `actor_id`, `actor_type`
- `action`, `resource_type`, `resource_id`
- `timestamp`, `correlation_id`
- `metadata` and `details`

Keys named password, token, secret, authorization, jwt, or api_key are stored as `[redacted]`. A handoff `summary` is not copied into the audit row.

Explicit `audit_recorded` events supply the action. Producers emit `user.login`, `customer.created`, `product.viewed`, `order.viewed`, `authorization.failed`, and `cross_tenant.rejected`. A failed login record does not contain the password. Commerce and session events are recorded from the stream: `return.requested`, `refund.requested` (from `refund.created`), and `session_migrated` with metadata `normalized_action` `session.handover`. A handoff stays `handoff_requested` so existing readers keep matching it, and its metadata `normalized_action` is `conversation.escalated`.

## Idempotency

Notification rows and audit rows use `event_id` as the primary key. Analytics uses `processed_events` the same way. Replaying a committed record after a restart does not create a second notification, a second audit row, or a second increment of the business counter.

## Demo

```bash
PYTHONPATH=libs/common python scripts/demo_event_analytics.py
```

The script publishes a return request twice, prints one sent notification, publishes an escalation, prints the analytics escalation count and the audit row, retries a notification twice before it is sent, and prints the dead-letter reason for an undeliverable notification.
