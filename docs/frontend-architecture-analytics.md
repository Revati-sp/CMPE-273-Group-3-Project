# Architecture, analytics, and the demo control center

This page describes `/architecture`, `/analytics`, and `/demo`. They use the shared shell. Customer chat is unchanged.

Code lives in `frontend/src/features/platform/`.

## Architecture page

`/architecture` is a clickable map of the system the presentation walks through:

Customers, React Frontend, NGINX API Gateway, Chat Service, Apache Kafka, Agent Orchestrator, the eight virtual agents, Human-Agent Queue, Redis Cluster, PostgreSQL, Notification Service, Analytics Service, Audit Service, and Kubernetes.

Click a component. The detail panel says what it does, which technology it uses, who it talks to, a short example, what happens if it fails, and whether that status was read from a running service or simulated.

The connection list uses the same styles as the legend:

| Mark | Meaning |
|---|---|
| Solid line | Synchronous communication: WebSocket, REST, gRPC, Redis, PostgreSQL |
| Dotted line | Asynchronous Kafka communication |
| Teal | Application service |
| Blue | Infrastructure |
| Cream | User interface |
| Red | Failed service |
| Green | Healthy service |

gRPC on the map is the history read from Chat Service through session-service into PostgreSQL. It is not a direct database protocol.

Under the map, **What happens when a customer sends a message?** lists the eight steps from the customer, through the gateway, Kafka, the orchestrator, Redis, and PostgreSQL, and back.

On a narrow screen the map stacks into one column. The sidebar still becomes the existing drawer; this page does not change that.

## Analytics page

`/analytics` shows conversations per minute, messages processed, messages by virtual-agent type, human escalations, average response time, P95, Kafka activity, session handovers, messages replayed, duplicates prevented, failed events, dead-letter messages, virtual-agent workers, service error rate, and customer satisfaction.

Filters are time range, tenant, agent type, event type, and service. A filter with nothing behind it, such as Audit Service or another tenant in the sample, shows **Nothing matches these filters**.

Each panel is tagged with one of:

| Label | Meaning |
|---|---|
| Live backend data | Returned by an API for this account |
| Demo data | Stand-in for an API that exists, used because demo mode is on or the call failed |
| Simulated data | A sample for a number no EngageHub HTTP API returns |
| Not available | Live mode, and the API does not report this |

## Demo control center

`/demo` is the script for the presentation. The banner says **Simulation Mode**. The buttons are:

Start demo conversation, Send order question, Send product question, Send return question, Trigger human escalation, Simulate service failure, Reconnect customer, Replay missed messages, Show Kafka event, Show Redis session state, Show PostgreSQL message sequence, and Reset demo.

Each click shows a result immediately, appends a timeline row, names the related service, and marks the result simulated. While a click is in progress the button shows a spinner and the page says it is running. Simulate service failure turns on a danger banner for Chat Service until Reset demo. The banner says Kubernetes was not asked to stop a pod.

These buttons do not create a conversation, publish to Kafka, or read Redis or PostgreSQL.

## Real data versus simulated data

| What you see | Real source | Otherwise |
|---|---|---|
| Messages, escalations, agent mix, event mix, human wait, daily Kafka totals, handovers, replays, ratings | `GET /api/analytics/analytics/overview?days=` (admin). 15 minutes, 1 hour, and 24 hours all ask for 1 day, because the service stores daily totals. 7 days asks for 7. | Demo data, or Not available when the live document has no ratings |
| Virtual-agent workers | `GET /api/orchestrator/agents/availability` | Demo data if that call fails. The rest of a successful overview still shows |
| Per-minute conversations, P95, duplicates prevented, failed events, dead letters, service error rate | None. `/metrics` is blocked by the gateway | Simulated in demo mode. Not available when a live overview loaded |
| Architecture "running locally" | A public API answered: orchestrator, human queue, notifications, analytics, audit, or the session conversation list. A 401 or 403 still counts as up. A network error or 5xx is failed | Demo mode paints Notification Service red so the legend has a failure. That failure is simulated |
| Kafka, Redis, PostgreSQL, Kubernetes on the map | No browser health route | Left as not exposed in live mode |
| Every `/demo` button | None | Simulated |

If every architecture probe is 401 or 403, or the analytics overview is 401 or 403, the page stops and offers **Continue in demo mode**. It does not treat that rejection as a successful read. If the gateway cannot be reached, the page says so and uses the demo figures.

Average response time, when it is live, is the analytics field `average_human_wait_seconds`. The card says that. It is not virtual-agent latency, and it is not a P95.

## How to present this

1. From `frontend/`, run `npm run dev`. Sign in with **Explore in demo mode**, or as an admin against a running gateway.
2. Open **Architecture**. Click **Chat Service**, then **Apache Kafka**, then **Redis Cluster**. Use the legend: solid lines wait, dotted lines are Kafka. Point at the red Notification Service and say it is a simulated failure, not a stopped pod.
3. Read **What happens when a customer sends a message?** in order.
4. Open **Analytics**. In demo mode, show Order Tracking as the busiest agent, and show P95 and dead letters marked Simulated. Switch **Service** to Audit Service and show the empty state. With an admin token, the message total, replays, handovers, and worker heartbeats that the APIs return are marked Live backend data. Per-minute rate and P95 stay Not available.
5. Open **Demo**. Click **Start demo conversation**, **Send order question**, **Trigger human escalation**, **Simulate service failure**, **Reconnect customer**, and **Replay missed messages**. The timeline names Chat Service, the orchestrator, and the human queue. Click **Show Kafka event**, **Show Redis session state**, and **Show PostgreSQL message sequence** for the sample payload, lease, and sequence 22. Click **Reset demo** to clear the failure.
6. For a real pod failure, use customer chat and `scripts/chaos/live_chat_failover.py`. This UI does not do that.
