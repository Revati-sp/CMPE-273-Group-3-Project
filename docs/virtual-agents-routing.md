# Virtual agents and intent routing

Eight virtual agents answer customer messages. The agent orchestrator chooses one of them. This document describes the handlers, the Kafka path, and the delivery guarantee that the code actually provides.

Code:

- `services/virtual-agent-service/app/agents.py` — reply behavior
- `services/virtual-agent-service/app/contracts.py` — intents, backend calls, fallback, and errors
- `services/virtual-agent-service/app/worker.py` — consume, reply, escalate, count
- `services/agent-orchestrator/app/routing.py` — the routing decision
- `services/agent-orchestrator/app/orchestrator.py` — consume `chat.messages` and publish the task
- `libs/common/engagehub_common/llm.py` — rule-based intent classification
- `scripts/demo_agent_routing.py` — print a routing example without a broker

## The eight agents

Each deployment sets `AGENT_TYPE` and joins consumer group `va-<agent_type>` on `chat.agent-tasks.<agent_type>`. Replicas of one agent share that group, so one task is handled by one replica. The Supervisor also joins `va-supervisor-escalations` on `chat.escalations`.

| Agent | Intent | What it does | Backend calls | If it cannot finish |
|---|---|---|---|---|
| Product Advisor | `product` | Search the catalog, then recommend popular products | product-service `GET /products`, `GET /products/recommendations` | Ask for more detail, or hand off if product-service is down |
| Order Tracking | `order` | Describe one order, or list recent orders | order-service `GET /orders/{id}`, `GET /orders` | Say the order is missing, or hand off if order-service is down |
| Returns and Refunds | `returns` | Open a return for a delivered order at or under $500 | order-service read, plus `POST /orders/{id}/returns` | Ask for the order number. A larger refund, or a failed return, goes to a human |
| Billing | `billing` | Read the invoice | order-service `GET /orders/{id}` | A duplicate or disputed charge goes to a billing specialist |
| Technical Support | `technical` | One troubleshooting step | none | Ask for the symptom. "That did not work" goes to a specialist |
| FAQ | `faq` | Shipping, warranty, return policy, hours, contact, international shipping | none | Ask the customer to rephrase |
| Complaint Management | `complaint` | Record the complaint and notify the customer | `chat.notifications` | The notification id is derived from the task, so a repeat does not create a second one |
| Supervisor | `unknown` | Ask which specialist is needed. On `chat.escalations`, summarise and hand off | session history when building the handoff summary | A second escalation does not open a second handoff. History being down does not block it |

An order lookup includes the tenant and the customer. Another tenant's order number is not returned.

## Intent to agent

`RuleBasedProvider` scores keywords. The highest score wins. No score means `unknown`. A request for a person, a sensitive topic (legal, privacy, fraud, safety), a frustrated VIP, repeated frustration, or repeated uncertainty is an escalation. One frustrated message goes to Complaint Management first.

| Example | Intent | Destination |
|---|---|---|
| "Where is my order?" | `order` | `chat.agent-tasks.order_tracking` |
| "Can I return this?" | `returns` | `chat.agent-tasks.returns_refunds` |
| "Why was I charged twice?" | `billing` | `chat.agent-tasks.billing` (the handler then escalates the dispute) |
| "My device is broken." | `technical` | `chat.agent-tasks.technical_support` |
| "I want a human." | human request | `chat.escalations` |
| "What are your hours?" | `faq` | `chat.agent-tasks.faq` |
| Unrecognised text | `unknown` | `chat.agent-tasks.supervisor` |

If the chosen agent has no live worker, the task goes to the Supervisor when the Supervisor is up (`reason` `fallback:<agent>`). If the Supervisor is down as well, the orchestrator publishes `chat.escalations` with reason `agent_unavailable:<agent>`. The message is not dropped.

## Kafka

| Role | Topic | Key | Consumer group |
|---|---|---|---|
| Customer messages | `chat.messages` | `conversation_id` | `agent-orchestrator` |
| Agent task | `chat.agent-tasks.<agent_type>` | `conversation_id` | `va-<agent_type>` |
| Human escalation | `chat.escalations` | `conversation_id` | `va-supervisor-escalations` |
| Dead letter | `chat.dead-letter-events` | conversation, or the tenant if there is no conversation | the failing group's runner |

A task envelope carries `tenant_id`, `conversation_id`, `message_id`, `event_id`, and `correlation_id`. The payload carries `intent`, the customer text, and `source_message_id`. The task `event_id` is derived from the customer event id, so a replay of the same customer message produces the same task id.

`conversation_id` is the partition key (`EventEnvelope.partition_key`). One conversation stays in one partition and is handled in order by whichever replica owns that partition.

## Delivery, retry, and idempotency

This path is **at-least-once**. It is not exactly-once.

The consumer runner (`libs/common/engagehub_common/messaging/consumer.py`):

1. Validates the record. An invalid record goes to `chat.dead-letter-events`.
2. Skips it when this consumer group has already recorded the event id in Redis.
3. Runs the handler. A failure is retried in place with backoff (four attempts by default). Retrying in place holds later records on that partition, which keeps the conversation in order.
4. After the attempts are used, publishes a dead letter and continues, so one poison record does not stall the partition.
5. Commits the offset only after the record is handled or dead-lettered. That commit is manual. A crash before the commit leaves the offset uncommitted, and the next owner of the partition reads the record again.

A repeated delivery of a task that already produced a reply does not append a second chat message. The reply is reserved in Redis under `reply:<source_message_id>:<agent_type>`. The same derived id is published to `agent.responses`. Returns use the source message id as the idempotency key on `POST /orders/{id}/returns`.

Worker metrics, labelled by agent type:

| Metric | When it increases |
|---|---|
| `engagehub_agent_tasks_received_total` | A task is handed to the worker |
| `engagehub_agent_tasks_processed_total` | The attempt finishes (`replied`, `escalated`, `degraded`, or `skipped`) |
| `engagehub_agent_tasks_failed_total` | The attempt raises. The runner may retry it or dead-letter it |
| `engagehub_agent_tasks_escalated_total` | The handler asks for a human |
| `engagehub_agent_tasks_retried_total` | The same task event id is seen again |

The runner also counts `engagehub_event_retries_total` by consumer group and topic. Structured logs on `message routed` and `agent task processed` include the tenant, conversation, message, event, intent, correlation id, topic, and consumer group.

## Example flow

1. The customer sends "Where is my order?" on the support chat. Chat Service publishes it to `chat.messages`, keyed by the conversation.
2. The orchestrator classifies the text as `order` and publishes an agent task to `chat.agent-tasks.order_tracking`, with the same conversation key.
3. One replica in `va-order_tracking` reads the task, calls order-service, and publishes the reply.
4. Redis keeps the live session. The reply is also on `agent.responses` for the durable customer log.
5. If that replica dies before it commits the offset, another replica in the same group reads the task again and republishes the same reply.

`python scripts/demo_agent_routing.py` prints the question, the intent, the agent, the topic, and the handler result for the examples above. It does not contact Kafka.
