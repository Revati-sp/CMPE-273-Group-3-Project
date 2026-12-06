# Operations dashboard and session recovery

This page describes `/operations` and `/session-recovery` in the EngageHub frontend. Both use the shared shell (`PageHeader`, `Card`, `Alert`, `Button`, `StatusBadge`). The customer chat page is unchanged: it already shows connection, replay and handover state for the conversation that is open there.

Code lives in `frontend/src/features/operations/`.

## Operations dashboard

`/operations` is the platform view. It has three sections.

**Summary cards**

| Card | What it counts |
|---|---|
| Active customers | Customers in the tenant |
| Active WebSocket connections | Sockets currently held by Chat Service |
| Active conversations | Conversations that are not resolved or closed |
| Virtual-agent workers | Worker processes with a fresh heartbeat |
| Human-agent queue size | Waiting plus offered conversations |
| Kafka messages processed | Messages the analytics service counted from Kafka |
| Messages replayed | Messages sent again after a reconnect |
| Duplicate messages prevented | Deliveries dropped because they were already seen |
| Session handovers | Times a new pod became the owner |
| Recovery duration | How long the latest handover took |
| Failed events | Events that did not complete |
| Dead-letter messages | Events parked on a dead-letter topic |

**Charts**

Bar indicators for recovery duration, active WebSocket connections, Kafka activity, messages replayed, session handovers, failed events, and current service health (healthy, warning, down, unavailable). A chart caption says whether the series came from an API or is a sample.

**Service health**

One card each for API Gateway, Chat Service, Agent Orchestrator, Virtual-Agent Service, Human-Agent Service, Product Service, Order Service, Notification Service, Analytics Service, Kafka, Redis and PostgreSQL.

Each card shows a status word and a colour: green Healthy, amber Warning, red Down, gray Unavailable. It also shows replica count, last heartbeat, request count, error count, current activity and restart count. Unavailable means this browser has no reading for that dependency, not that the dependency is proven down.

## Session handover

`/session-recovery` is titled **Zero-Loss Live-Chat Migration**. The timeline is the handover a customer goes through when the Chat Service pod that owns the socket stops:

1. Customer connected to Chat Service Pod 1
2. Session state saved in Redis
3. Message saved in PostgreSQL
4. Chat Service Pod 1 fails
5. Customer reconnects
6. Pod 2 claims the session
7. Missing messages are replayed
8. Duplicate messages are prevented
9. Conversation continues

The buttons move that story one stage at a time: **Start recovery demo**, **Simulate Chat Service Failure**, **Reconnect customer**, **Replay messages**, **Reset recovery demo**. The active step is highlighted. Failure is red. The session-facts panel updates the old pod, the new pod, the conversation, the tenant, the session version, the last acknowledged sequence, the current sequence, replay count, duplicate count, recovery duration, owner, lease and connection.

The activity log records the same stages the chat service logs during a real claim: WebSocket disconnected, ownership check, old lease expired, handover started, new owner selected, snapshot restored, replay of sequences 21 and 22, a duplicate ignored, and recovery completed.

## Redis session state

Chat Service keeps the hot session in Redis: who the owner pod is, the owner generation (session version), the lease expiry, the last delivered sequence, and the ids still waiting for an acknowledgement. A pod renews the lease with a heartbeat. If the pod stops heartbeating, the lease expires and another pod may claim the session. Claiming bumps the generation, so a stale owner cannot keep writing.

On this page, Redis health is live only when `GET /api/chat/live/{tenant}/{conversation}/status` returns `redis_available`. The walkthrough's "Session state saved in Redis" step is the simulation of that write.

## Message replay

Messages are stored in PostgreSQL before the customer is told they were acknowledged. After a new pod claims the session, it reads everything after the client's last acknowledged sequence and sends those messages again, in order. The analytics service counts these as `messages_replayed`. The walkthrough replays sequences 21 and 22, which were saved but not acknowledged before Pod 1 stopped.

## Duplicate prevention

A replay can overlap a message the client already has, and a producer can deliver the same event twice. Chat Service drops a message id it has already committed (`chat_messages_deduplicated_total` in Prometheus, including the `postgres` and `pending_overlap` labels). The walkthrough shows one duplicate of sequence 22 being ignored. The client does the same with `duplicate: true` and a repeated message id; customer chat already surfaces that count.

## What is real and what is simulated

The API gateway does not forward `/health`, `/ready` or `/metrics` (see `services/api-gateway/nginx.conf.template`). Those routes exist on each service for Kubernetes and Prometheus, and the browser cannot call them. There is also no HTTP API that stops a pod.

| On screen | Live source | When it is sample or simulated |
|---|---|---|
| Active customers | `GET /api/customer/customers` (agent or admin) | Customer token, or the call failed |
| Active conversations | `GET /api/session/conversations` | The call failed |
| Virtual-agent workers, and that service's health | `GET /api/orchestrator/agents/availability` (`live_workers` per agent). Zero heartbeats is Warning | The call failed. This is not a direct probe of the virtual-agent process |
| Human-agent queue, and that service's health | `GET /api/human/queue` (waiting + offers) | The call failed |
| Kafka messages, replays, handovers | `GET /api/analytics/analytics/overview` (`messages_total`, `messages_replayed`, `session_migrations`, and `messages_per_day` when present). Admin only | The call failed |
| Recovery duration | Latest `handover_history` entry on the chat status call, `completed_at - started_at` | No completed handover was returned |
| Chat, product, order, notification health | `GET /api/chat/live/{tenant}/{id}/status` for the newest open conversation, `GET /api/product/products`, `GET /api/order/orders`, `GET /api/notification/notifications/unread-count` | No open conversation (chat), or the call failed |
| API Gateway | Healthy when any of those calls gets an HTTP response | Every call failed at the network |
| PostgreSQL | Healthy when the session service returns conversations | That call failed. This is one database, not a cluster-wide probe |
| Redis | `redis_available` on the chat status call | That field was not returned |
| Kafka, socket gauge, duplicate counter, failed events, dead letters, request counts, error counts, restart counts, replica counts | None through the gateway | Always sample or Unavailable. Worker heartbeats are the one replica figure that is live |
| Failure, reconnect, replay buttons | None. They only change React state | Always a simulation. The page says Kubernetes was not asked to stop a pod |
| Live session card | The chat status call: owner pod, generation, lease, cursor, head sequence, replay-store size, Redis | Hidden when that call does not succeed. Pressing the simulation buttons does not change this card |

A 2xx probe is Healthy. A 401 or 403 is Warning (the process answered, this account cannot read it). A 5xx or a network error is Down. A 404, or a dependency with no route, is Unavailable.

If every operations call is 401 or 403, the page stops and offers **Continue in demo mode** or **Continue in simulation mode**. It does not pretend the backend returned the sample. If the gateway cannot be reached, or every call fails with a 5xx, the page shows Demo Mode and says the APIs were not reachable.

## Demo mode and simulation mode

**Demo Mode** means the numbers were not read from EngageHub. Sign in with "Explore in demo mode", or use the continue button after an authorization error. The sample board is a small lab tenant: most services healthy, Order Service and the virtual-agent workers in warning (delivery-date timeouts, billing workers silent), Notification Service down, Kafka unavailable because the browser has no broker endpoint.

**Simulation Mode** means the handover timeline is running in the browser. It is shown even when the live session card is real. Simulate Chat Service Failure does not delete a pod, cordon a node, or call the chaos scripts.

## How to demonstrate this feature

1. From `frontend/`, run `npm run dev` and open the app. Sign in with **Explore in demo mode** (or as an admin against a running gateway).
2. Open **Operations**. In demo mode the banner says Demo Mode. Check the twelve summary cards, the charts, and the four colours: API Gateway healthy, Order Service warning, Notification Service down, Kafka unavailable.
3. With a real admin token and the stack running, reload **Operations**. Customers, open conversations, worker heartbeats, the human queue and analytics totals that the APIs return are marked Live. WebSocket connections, duplicates, failed events and dead letters stay Sample. Kafka stays Unavailable.
4. Open **Session recovery**. The title is Zero-Loss Live-Chat Migration.
5. Click **Start recovery demo**. Pod 1 (`chat-service-7c4b9d8f-pod1`) is the owner, the lease is active, and the cursor is sequence 20. The timeline is on "Message saved in PostgreSQL".
6. Click **Simulate Chat Service Failure**. The step turns red, the log says WebSocket disconnected, and the lease is expired. The banner still says Kubernetes was not asked to stop a pod.
7. Click **Reconnect customer**. Pod 2 (`chat-service-6a1e2c0b-pod2`) is the owner, the session version is 5, and the log records the lease expiry, the handover and the restored snapshot.
8. Click **Replay messages**. Sequences 21 and 22 are replayed, one duplicate is ignored, recovery duration is 1.8 s, and the log ends with Recovery completed.
9. Click **Reset recovery demo**. The timeline and the log return to the start.
10. Against a real stack, the **Live session from Chat Service** card shows the owner of an open conversation. The buttons still only move the sample story.

To watch an actual pod stop, use customer chat and `scripts/chaos/live_chat_failover.py`. That is outside this page. This UI does not claim to have done it.
