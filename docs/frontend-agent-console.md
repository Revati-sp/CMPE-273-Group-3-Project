# Virtual-agent routing and the human-agent console

This page pair is the agent workspace in the EngageHub shell. It lives on `ramya/frontend-agent-console` and is registered at `/agent-routing` and `/human-agent`. It uses the shared shell (`PageHeader`, cards, buttons, alerts, badges) and does not restyle those components.

Code is under `frontend/src/features/agent-console/`:

```text
pages/AgentRouting.tsx          /agent-routing
pages/HumanAgent.tsx            /human-agent
components/agents/              agent cards, filters, routing path
components/escalations/         queue rows, conversation workspace, SLA timer
services/agentApi.ts            orchestrator availability
services/humanAgentApi.ts       human-agent queue and actions
services/routingSimulation.ts   in-browser classification walkthrough
services/agentCatalog.ts        the eight virtual agents
services/demoHuman.ts           sample queue used in demo mode
```

## Virtual-agent routing

A customer message is classified, then one of eight virtual agents receives it. The workers and their Kafka topics are the ones in `engagehub_common.topics.AGENT_TYPES`:

| Agent | Topic |
|---|---|
| Product Advisor | `chat.agent-tasks.product_advisor` |
| Order Tracking | `chat.agent-tasks.order_tracking` |
| Returns and Refunds | `chat.agent-tasks.returns_refunds` |
| Billing | `chat.agent-tasks.billing` |
| Technical Support | `chat.agent-tasks.technical_support` |
| FAQ | `chat.agent-tasks.faq` |
| Complaint Management | `chat.agent-tasks.complaint_management` |
| Supervisor | `chat.agent-tasks.supervisor` |

The orchestrator consumes `chat.messages`, classifies the text, and publishes a task to that agent's topic. Each virtual-agent deployment joins the consumer group `va-<agent_type>`. The supervisor also reads `chat.escalations`. Replies are published to `agent.responses`.

The page draws that path as:

Customer Message → Agent Orchestrator → Selected Virtual Agent → Agent Response

The selected card is outlined and badged. The walkthrough steps through Waiting, Classifying, Routed, Processing, and then one of Responded, Escalated, or Failed.

Classification in the browser follows the same keyword rules as `RuleBasedProvider` and the same first-match policy as `routing.decide`: a request for a person or a sensitive topic goes to the supervisor, a very negative message goes to Complaint Management, and an agent with no healthy workers is escalated (or the step fails when the supervisor is unhealthy too). A message containing "poison", "fail this", or "worker failure" ends in Failed. Repeated-frustration and VIP rules need conversation history this page does not have, so a single message does not apply them.

Filters are All agents, Available agents, Busy agents, Unhealthy agents, and Highest workload (the agents tied for the most active conversations).

## Human-agent escalation

When a virtual agent or the orchestrator asks for a person, human-agent-service puts the conversation on a queue and offers it to an available agent. This page is that agent's workspace.

The queue shows:

- customer name (or customer id until the context call returns it)
- tenant name
- conversation id
- escalation reason
- sentiment and whether the customer is frustrated
- the handoff summary
- recent messages, once context has loaded
- product and order lines from that context
- an SLA timer
- the signed-in agent's availability
- queue length (waiting plus offered)

The SLA timer is calculated in the browser from priority and enqueue time: 2 minutes at priority 3 or higher, 5 minutes at priority 2, and 8 minutes otherwise. The queue API does not return a deadline. Estimated wait, when the service sends it, is shown separately.

Actions:

| Action | Live request |
|---|---|
| Accept conversation | `POST /api/human/queue/{conversation_id}/accept` |
| Reject conversation | `POST /api/human/queue/{conversation_id}/reject` |
| Transfer conversation | `POST /api/human/conversations/{conversation_id}/transfer` with `target_agent_id` (null returns it to the virtual agents) |
| Add internal note | `POST /api/human/conversations/{conversation_id}/notes` |
| Resolve conversation | `POST /api/human/conversations/{conversation_id}/resolve` |
| Mark available | `PUT /api/human/agents/me/status` with `available` |
| Mark unavailable | `PUT /api/human/agents/me/status` with `offline` |

Accepting a conversation moves it from Offered to you into Active human conversations, opens the workspace, and shows an Accepted badge. Rejecting an offer puts it back on the waiting list. Transfer and resolve take it out of the active list. The page says which of those updates came from the service and which were simulated.

The sample handoff, used when the queue is demo data, is:

> The customer attempted to track an order, but the order service could not confirm the delivery date. The customer requested human assistance.

## Available APIs

Gateway prefixes strip `/api/<name>/` and forward the rest. These are the reads and writes this feature calls.

| What | Method and path | Service |
|---|---|---|
| Live worker heartbeats | `GET /api/orchestrator/agents/availability` | agent-orchestrator. Returns `{ "<agent_type>": { "live_workers": n } }`. Requires an agent or admin token. |
| Signed-in agent | `GET /api/human/agents/me` | human-agent-service |
| Agents in the tenant | `GET /api/human/agents` | human-agent-service |
| Queue | `GET /api/human/queue` | waiting, offers, and assigned entries |
| Conversation context | `GET /api/human/conversations/{id}/context` | summary, messages, customer, orders |
| Notes | `GET` and `POST /api/human/conversations/{id}/notes` | internal notes |
| Availability | `PUT /api/human/agents/me/status` | `available`, `busy`, or `offline` |

There is no HTTP API for messages processed, average response time, active virtual-agent conversations, or last activity. Those figures are sample data. Worker replica counts and health are live only when the availability call succeeds: zero heartbeats is unhealthy, one is degraded, and two or more is healthy. A worker with zero heartbeats is also shown as unavailable.

Routing itself is not an HTTP call. The orchestrator does it by consuming `chat.messages`. The buttons on `/agent-routing` run the walkthrough in the browser.

## Demo mode

Demo mode is on in three cases:

- the user chose **Explore in demo mode** on the sign-in screen
- `GET /api/orchestrator/agents/availability` or the human-agent queue cannot be reached (network failure, 404, or 5xx)
- the user clicks **Continue in demo mode** after a 401 or 403

A 401 or 403 does not silently switch. The page explains that the account needs an agent or admin role and offers Try again and Continue in demo mode.

The banner title is **Demo Mode**. Sample routing says that no request was sent to the orchestrator or to Kafka. Sample queue actions say that the human-agent service was not called. When the availability call succeeds, the banner says the worker counts are live and marks the remaining card fields as sample. When a queue action succeeds, the banner names the human-agent service as the thing that recorded it.

In demo mode the console is Alice Morgan's queue at Acme Outdoor, or Carol Chen's queue at Globex Electronics if that tenant is selected. The people and orders are fictional.

## How to demonstrate this feature

From `frontend/`:

```bash
npm install
npm run dev
```

Open http://localhost:5173. If the gateway is down, choose **Explore in demo mode**. Open **Agent routing**.

1. The eight agents are on the board. Billing is the unhealthy sample, Order Tracking has the highest workload, and each card shows its `chat.agent-tasks.*` topic.
2. Click **Busy agents**, **Unhealthy agents**, and **Highest workload** and watch the grid change.
3. Click **Where is my order ORD-1042?**. The path moves through Classifying, Routed, Processing, and Responded, and Order Tracking is highlighted.
4. Click **I want to speak to a human**. The state becomes Escalated and Supervisor is highlighted.
5. Click **poison message**. The state becomes Failed. The note under the path says the walkthrough did not call Kafka.

Open **Human agent**.

1. The banner says Demo Mode and names Alice Morgan. Queue length is 3. Priya Shah's offer includes the order-tracking handoff summary.
2. Click **Accept conversation with Priya Shah**. She moves into Active human conversations, the workspace shows the summary, her messages, the Summit Tent, and the SLA timer, and the queue length drops to 2.
3. Open Maya Chen. Add an internal note, transfer her to Bob Reyes, or resolve the conversation. Each result stays on screen, and the notice says the service was not called.
4. Click **Mark unavailable**, then **Mark available**. The badge on Your availability changes.

With the stack running, sign in as `alice@acme.example` / `engagehub-demo` instead of demo mode.

- `/agent-routing` shows live worker heartbeats from the orchestrator. Activity totals stay marked as sample.
- `/human-agent` reads `GET /api/human/queue`. Accept, reject, transfer, resolve, notes, and availability are sent to human-agent-service, and the notice says so. If the service is down, the same screens appear under a Demo Mode banner.
