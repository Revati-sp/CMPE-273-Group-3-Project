# Customer, human-agent and supervisor sites

EngageHub has three separate sites, one per role. Each has its own address, sign-in page, session and layout, and accepts only its own kind of account:

| Site | Address | Who | Mock accounts (password `engagehub-demo`, business Acme Outdoors) |
|---|---|---|---|
| Customer Support | `/customer` (sign-in `/customer/login`) | Customers | `customer1@acme.example`, `customer2@acme.example`, `dana@acme.example` |
| Human Agent Workspace | `/human-agent/dashboard` (sign-in `/human-agent/login`) | Human agents | `alice@acme.example` (Alice Morgan), `bob@acme.example` (Bob Reyes) |
| Supervisor Console | `/supervisor` (sign-in `/supervisor/login`) | Supervisors | `supervisor@acme.example` |

`/` lets people choose a site. The platform console (overview, architecture, analytics, operations, the classic screens) is unchanged at `/overview`.

There is no website per virtual agent. The eight virtual agents are monitored in the supervisor console's **Virtual Agents** tab.

The backend has three roles: `customer`, `agent` and `admin`. Supervisors sign in with `admin` accounts. Admins already have staff access in every service, so no new role was needed.

Each site keeps its session in the browser tab's `sessionStorage` under its own key (`engagehub.portal.customer`, `engagehub.portal.agent`, `engagehub.portal.supervisor`). One browser can therefore show Customer One, Customer Two, Alice, Bob and the supervisor side by side, one per tab or browser profile.

With Docker Compose, each sign-in page continues to Keycloak (Authorization Code with PKCE) instead of asking for a password itself. Keycloak asks again every time, so the next tab can be a different person. The same mock accounts are there, and the password is `engagehub-demo`. `POST /api/auth/login` is still how scripts sign in. A build without `VITE_OIDC_AUTHORITY` (the Kubernetes manifests, and `npm run dev` unless you set it) keeps the password form on the page. A marketing page before sign-in is not part of this; `/` is the site chooser.

## Customer site

The customer site reuses the existing customer chat, with all its WebSocket, sequence, replay, handover and recovery behaviour unchanged. The page shows:

- the customer, tenant and conversation ID;
- the current agent's name, with a **Virtual Agent** or **Human Agent** badge;
- every message's timestamp and sequence number;
- the connection, reconnect and session-recovery state, and the typing indicator;
- nine quick questions:

| Quick question | Handled by |
|---|---|
| Where is my order? | Order Tracking |
| Can I return my product? | Returns and Refunds |
| What is the price of this product? | Product Advisor |
| Why was I charged twice? | Billing |
| My product is not working. | Technical Support |
| What are your FAQs? | FAQ |
| I want to file a complaint. | Complaint Management |
| I want to speak to a human. | Human queue (customer request) |
| What is the weather today? | Human queue (unsupported request) |

When the conversation is handed to a person, the customer sees the Supervisor virtual agent's message, which always contains **"I’m transferring your conversation to a human support agent."** The page then shows:

- a **Transferred to a human agent** banner and toast;
- the queue's "You're number N in line" message;
- "Alice Morgan has joined the conversation." when an agent accepts.

From then on the agent's replies arrive in the same chat. Notices are raised only for new messages, not for history replayed after a reconnect.

**My orders** lists the customer's orders from order-service.

## Human-agent site

The human agent's dashboard shows:

| Area | What it shows or does |
|---|---|
| Status | The agent's name and status, with **Set Available**, **Set Busy** and **Set Unavailable** buttons. Unavailable is the agent's choice; **Offline** is shown when the agent is not signed in (no heartbeat). **Set Available** is disabled while the agent is at `max_concurrent`. |
| Assigned to you | Offers with the customer, sentiment, escalation reason and handoff summary, each with **Accept** and **Reject**. |
| My conversations | The accepted conversation. |
| Waiting queue | Customers waiting, with their queue position and how long they have waited. |
| Conversation | Customer details and orders, sentiment, escalation reason, the virtual agent that handed over, and the handoff summary. |
| Live chat | `/ws/agent/{tenant}/{conversation}`, with the whole history loaded first. |
| Transfer or resolve | **Resolve**, or transfer back to the virtual agents or to another Available agent. |
| Internal notes | Notes that are never shown to the customer. |

## Supervisor console

The console has exactly three tabs, and all of them update every few seconds.

1. **Virtual Agents.** One card per virtual agent (Product Advisor, Order Tracking, Returns and Refunds, Billing, Technical Support, FAQ, Complaint Management, Supervisor). Each card shows:
   - type, online or offline, available or busy, and health (healthy, degraded or offline);
   - active conversations, replies sent, failed messages, escalations and average response time;
   - Kafka task topic, consumer group, worker replicas, last heartbeat and last activity.

   A summary strip shows how many agents are online, which need attention, and the totals. All of it is live backend data (see below).
2. **Human Agents.** One card per agent (Alice and Bob in the demo). Each card shows:
   - online or offline, and Available, Busy or Unavailable;
   - the current conversation and any offer awaiting acceptance;
   - resolved, accepted and rejected counts, workload, last active time and skills.

   The supervisor can **add** an agent (a sign-in account in auth-service plus a profile in human-agent-service), **edit** one, and **enable** or **disable** one. There is no control to change an agent's status. Disabling an agent who is in a conversation is refused until the conversation is reassigned.
3. **Customer Queue / Conversations.** A summary strip answers the supervisor's questions: how many customers are waiting, whether the human queue is empty, whether Alice and Bob are busy, the longest wait (flagged after 2 minutes), how many virtual agents are failing, and the escalation count. The table lists every conversation with:
   - customer, tenant and conversation ID;
   - status, current agent and agent type;
   - queue position and waiting time;
   - last message, escalation reason, and sentiment or frustration.

   **View** opens the live transcript. From there the supervisor can transfer a conversation that is with a virtual agent to the human queue, or reassign one that is with a human agent.

### Conversation status

The status column combines three sources. The table lists the checks in order; the first that matches wins.

| Status | When |
|---|---|
| Resolved | The conversation is resolved. |
| Failed | The Chat Service live session is in `recovery_failed`. |
| Recovering | The live session is in `handover_started` (another pod is taking it over). |
| Reconnecting | The live session is in `reconnecting`. |
| Assigned to Alice · Active | A human agent owns the conversation. |
| Waiting for Bob to accept | The human queue offered it to Bob. |
| Failed: not in the human queue | Handed over over a minute ago, but no queue entry exists (for example, the handoff was dead-lettered). |
| Waiting for human agent | Handed over and waiting in the queue. |
| Waiting for virtual agent | With the virtual agents, and the last message is the customer's. |
| Being handled by virtual agent | With the virtual agents. |

The three sources are:

- the session service's conversation list, which now includes each conversation's last stored message;
- the human queue (`GET /api/human/queue/overview`);
- the Chat Service recovery status (`GET /api/chat/live/{tenant}/{conversation}/status`), fetched for up to 20 open conversations.

## Routing

### Virtual agents

The rule-based classifier picks an intent, and the orchestrator routes the message:

| Message | Route |
|---|---|
| A supported category | That category's virtual agent, through its Kafka task topic and consumer group. The orchestrator publishes `virtual-agent.selected`; the worker publishes `virtual-agent.response.created` with its reply. |
| Matches no category and names an off-topic subject (weather, news, sports, stocks, jokes and similar) | Marked unsupported and escalated at once with reason `unsupported_request`. |
| Matches nothing at all (unclear) | The Supervisor virtual agent asks a clarifying question and warns that a second unclear message will be transferred. The second one is escalated with reason `uncertainty`. |
| Explicit human requests, sensitive topics, frustration | Escalated, as before. |

Every escalation follows the same path, whether automatic or started by a supervisor:

1. An `escalation_requested` event goes to `chat.escalations`.
2. The Supervisor virtual agent sets the session to `waiting_human`, posts the transfer message, and builds the handoff summary from the stored history.
3. It publishes `handoff_requested`, which human-agent-service turns into a queue entry. The entry is keyed by the event ID, so a redelivered handoff cannot queue the conversation twice.
4. The customer is told their position in line.

### Human agents

These rules are enforced in `services/human-agent-service` and tested in `tests/test_routing_rules.py`:

1. An agent is offered a conversation only when they are enabled, online (a live heartbeat), Available, in the same tenant, and their workload is below `max_concurrent`. Workload counts open offers and active conversations. The default strategy, `production_capacity_aware`, offers the least-loaded eligible agent. Equal load goes to whoever came online first, then `assignment_order`, then the agent id. `demo_fixed_order` uses the same eligibility and offers the lowest `assignment_order` (Alice, then Bob in the classroom seed). Language and skills are not used. So:
   - with Alice and Bob both Available and under capacity, both stay Available;
   - while Alice is at `max_concurrent`, the next conversation goes to Bob, and the other way round;
   - when every eligible agent is at capacity, Busy, or Unavailable, new conversations wait in the queue.
2. The queue is strictly first in, first out (`enqueued_at`, then the entry ID). Priority, VIP tier and long waits do not reorder it, and a conversation has at most one open queue entry (a unique index).
3. A conversation starts only when the agent accepts it. An offer not accepted within `OFFER_TIMEOUT_SECONDS`, or rejected, returns to the queue (`conversation.requeued`) and goes to the next Available agent.
4. Accepting makes the agent **Busy** when the new conversation fills `max_concurrent`. Under that limit they stay **Available** and can take another. Resolving or transferring frees a slot, and they become **Available** again once they are under capacity. The next waiting customer is offered at once.
5. An agent at capacity cannot set themselves Available, a disabled agent cannot become Available at all, and a supervisor cannot change anyone's status.
6. Every assignment, acceptance, rejection, transfer and resolution runs in one database transaction, under a per-tenant advisory lock (`pg_advisory_xact_lock`). So a conversation is never assigned to two agents, and two agents can never both accept it.
7. Transfers and reassignments only go to an agent who is enabled, online, Available, in the same tenant, and under `max_concurrent`. The current owner, and anyone already offered that conversation, are not targets. An agent with `max_concurrent` 3 and one active conversation stays on the list.

The wait estimate divides the conversations ahead by the free slots (`max_concurrent` minus the open offers and assignments). The classroom seed gives Alice and Bob `max_concurrent = 1`. `HUMAN_AGENT_ASSIGNMENT_STRATEGY=demo_fixed_order` offers to the lowest `assignment_order` (Alice, then Bob). The default, `production_capacity_aware`, offers to the least-loaded online agent and does not treat those names as special.

## Events

Named events added or used by this workflow:

| Event | Topic | Producer |
|---|---|---|
| `customer.message.created` | `chat.messages` (`customer_message`, existing contract) | chat-service |
| `virtual-agent.selected` | `chat.agent-events` | agent-orchestrator |
| `virtual-agent.response.created` | `chat.agent-events` | virtual-agent-service |
| `conversation.escalated` | `chat.escalations` (`escalation_requested`, `handoff_requested`, `conversation.escalated`) | agent-orchestrator, virtual-agent-service, human-agent-service |
| `human-agent.assigned` | `chat.agent-events` | human-agent-service (an offer, awaiting acceptance) |
| `human-agent.accepted` / `human-agent.rejected` | `chat.agent-events` | human-agent-service |
| `conversation.transferred` | `chat.agent-events` | human-agent-service |
| `conversation.resolved` | `chat.session-events` | human-agent-service |
| `human-agent.status.changed` | `chat.agent-events` | human-agent-service |
| `conversation.requeued` | `chat.agent-events` | human-agent-service |

Every event is an `EventEnvelope` with `event_id`, `tenant_id`, `conversation_id` and `customer_id` (`human-agent.status.changed` carries them when the change belongs to a conversation, such as Busy on accept), plus `timestamp` and `correlation_id`. Every named event also has `payload.idempotency_key`.

Event IDs are derived from the source event and the step, so a redelivered input produces the same ID, and consumers drop the duplicate. `customer.message.created` is the existing `customer_message` contract on `chat.messages`. It was not duplicated, so Chat Service's write path is untouched.

## Real backend data and demo data

The three sites use only the real backend. Nothing in them is simulated, and none of them shows Demo Data. In particular:

- virtual-agent replicas and heartbeats are read from the Redis worker registry by the orchestrator;
- virtual-agent counters (replies, failures, escalations, response time, active conversations) are written to Redis by the workers, per tenant (`engagehub_common/agent_stats.py`). Active means the agent replied in the conversation within the last 15 minutes;
- human agents, the queue, offers and counts come from human-agent-service (PostgreSQL), and online means the agent's dashboard polled within 90 seconds;
- conversations and last messages come from session-service (PostgreSQL), and live states from Chat Service (Redis).

The only simulation is the customer chat's existing **Demo mode**, offered when the backend cannot be reached. It is labelled on every message and banner. It answers the quick questions, including the transfer for the weather question, and shows a fictional agent joining.

## New and changed APIs

| Endpoint | Role | Purpose |
|---|---|---|
| `GET /api/orchestrator/agents/status` | admin | All eight virtual agents: workers, heartbeats, topics and this tenant's counters |
| `GET /api/human/queue/overview` | admin | Every open queue entry of the tenant, with agent names |
| `POST /api/human/conversations/{id}/takeover` | admin | Transfer a conversation from the virtual agents to the human queue |
| `POST /api/human/agents`, `PATCH /api/human/agents/{id}` | admin | Add, edit, enable or disable a human agent (status is not editable) |
| `POST /api/auth/agents` | admin | Create a human agent's sign-in in the supervisor's tenant |
| `GET /api/human/agents` | agent, admin | Now also: enabled, online, last active, current conversation, pending offer, handled, accepted and rejected counts |
| `GET /api/session/conversations` | staff, customer | Now also: each conversation's `last_message` |

human-agent-service adds its new columns at startup with `ALTER TABLE … ADD COLUMN IF NOT EXISTS`, so a database created by an older build keeps working.

## Demo

Start the stack (`docker compose up --build -d`) and open http://localhost:18080. Use separate browser windows, or profiles, for each person.

1. Open the **customer site**, sign in as `customer1@acme.example`, and send **"Where is my order?"**. The Order Tracking virtual agent lists ORD-1101 and ORD-1102.
2. Open the **supervisor console** as `supervisor@acme.example`. **Virtual Agents** shows all eight agents online with their workers, topics and heartbeats. Order Tracking shows the reply you just received.
3. In another window, sign in to the **human-agent site** as `alice@acme.example` and press **Set Available**. Do the same as `bob@acme.example`. The supervisor's **Human Agents** tab shows both as Online and Available.
4. As Customer One, send **"What is the weather today?"**. The chat shows "That’s outside what our virtual assistants can help with. I’m transferring your conversation to a human support agent.", the transfer banner, and "You're number 1 in line".
5. In **Customer Queue / Conversations**, the conversation shows "Waiting for Alice to accept" (or Bob, whoever is offered first), with the escalation reason Unsupported request.
6. That agent sees it under **Assigned to you**, with the handoff summary, and presses **Accept**. Their status becomes **Busy**, and the customer sees "Alice Morgan has joined the conversation." and the Human Agent badge.
7. Chat both ways: the agent's and the customer's messages appear live on both sides.
8. Sign in to the customer site as `customer2@acme.example` (another window) and send **"I want to speak to a human."**. The other agent receives the offer and accepts it.
9. Both agents are now Busy. Sign in as `dana@acme.example` and send **"What is the weather today?"**. Dana's conversation stays in the queue, and Dana is told her position. In the supervisor console, Customers waiting is 1, and Alice and Bob are both Busy. Pressing Set Unavailable on both agents instead has the same effect.
10. The first agent presses **Resolve**. They become **Available**, and Dana's conversation is offered to them immediately.
11. Recovery: in Customer One's window press **Disconnect**, then **Reconnect**. The session recovers, and replayed messages are not shown twice. To fail over a Chat Service replica, see **Chaos recovery workflow (live chat)** in the [README](../README.md#chaos-recovery-workflow-live-chat) (`docker compose stop chat-service`). The supervisor queue shows the conversation as Reconnecting or Recovering while it happens.

This flow was run end to end against the Docker Compose stack in a headless browser before it was documented. Kubernetes failover was not run as part of it.

Presence, the four statuses, idempotent operations, migrations, the supervisor API and the pluggable providers are described in [backend-fixes.md](backend-fixes.md).

## Tests

| Area | File |
|---|---|
| Quick questions to the right virtual agent, unsupported questions escalated at once, unclear ones clarified first, the supervisor status endpoint, tenant isolation | `services/agent-orchestrator/tests/test_support_routing.py` |
| The transfer sentence, the handoff with its reason, duplicate escalations, per-tenant agent counters, the response-created event | `services/virtual-agent-service/tests/test_transfer_messages.py` |
| Alice and Bob routing: Busy on accept, the next conversation to the other agent, waiting when both are Busy or Unavailable, ordering, Available after resolve and transfer, no double accept (concurrent), requeue on reject, duplicate handoffs, tenant isolation, supervisor add, edit and disable | `services/human-agent-service/tests/test_routing_rules.py`, `tests/test_supervisor.py` |
| Supervisor creates an agent sign-in; mock accounts | `services/auth-service/tests/test_auth.py` |
| Last message in the conversation list | `services/session-service/tests/test_api.py` |
| Sites, separate sign-ins, agent dashboard, supervisor tabs, status derivation | `frontend/src/portals/tests/portals.test.tsx` |
| Transfer and agent-joined notices, no repeat after a replay, quick questions, demo transfer | `frontend/src/chat/live/transfer.test.ts` |
| Live messages, reconnect, replay without duplicates, handover, fencing | Existing Chat Service and frontend tests (`services/chat-service/tests/`, `frontend/src/chat/live/LiveChatClient.test.ts`) |
