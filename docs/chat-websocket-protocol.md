# Live-chat WebSocket protocol (version 1)

Customers and support agents chat with each other, and with the virtual agents, over these endpoints of Chat Service (through the gateway on port 18080 in Docker Compose):

| Endpoint | Who | Roles accepted |
|---|---|---|
| `/ws/customer/{tenant_id}/{conversation_id}` | Customers | `customer` |
| `/ws/agent/{tenant_id}/{conversation_id}` | Support agents | `agent`, `admin` (`admin` is read-only) |

The conversation must exist (`POST /api/chat/conversations` creates one). The protocol runs on the same engine as the `/ws` support chat. Messages get sequence numbers in Redis, are published to Kafka topic `chat.messages` keyed by conversation, and are replayed from Redis and the durable history after a reconnect. Any Chat Service replica can serve any connection. Code: `services/chat-service/app/live_protocol.py` and `app/live_api.py`.

## Frames

Every frame is one JSON object with a `type`. Server frames always carry `tenant_id`, `conversation_id` and a UTC `timestamp`. Client frames that refer to the conversation (`message`, `typing`, `acknowledged`) must carry `tenant_id` and `conversation_id` matching the URL. They may also carry `sender_id`, `sender_type` and `timestamp`, which are checked against the signed-in user (`sender_type` is `customer` or `human_agent`).

| Type | Direction | Purpose |
|---|---|---|
| `connect` | client → server | First frame: authenticate and join, resuming after the server's record of your last acknowledgement |
| `reconnect` | client → server | First frame after a lost connection (with `last_seen_sequence`), or mid-session to request a resync |
| `connect`, `reconnect` | server → client | `status: "accepted"`, then (after any replayed messages) `"synchronized"` or `"incomplete"`; `reconnect` with `status: "required"` asks the client to reconnect |
| `message` | both | Send a message (client), or a sequenced message from anyone (server) |
| `typing` | both | Typing indicator |
| `delivered` | server → client | Your message is durably stored: it has a `message_id` and `sequence_number` |
| `acknowledged` | both | Client: "I have everything up to this sequence". Server: `status: "recorded"` |
| `error` | server → client | Something was wrong; `code`, `message`, `retryable`, and `client_message_id` when it concerns a message |
| `ping` / `pong` | both | Keep-alive |

## Example session

```json
{"type": "connect", "token": "<JWT>", "tenant_id": "acme", "conversation_id": "c-42"}
```
```json
{"type": "connect", "status": "accepted", "tenant_id": "acme", "conversation_id": "c-42",
 "timestamp": "2026-12-05T12:00:00.120Z", "protocol_version": "1", "session_id": "…",
 "sender_id": "cust-acme-dana", "sender_type": "customer", "pod": "chat-service-7c9f",
 "resume_after_sequence": 0, "last_acknowledged_sequence": 0, "head_sequence": 1,
 "workflow_state": "virtual", "assigned_agent_id": "", "assigned_agent_name": "", "migrated": false}
```
```json
{"type": "message", "tenant_id": "acme", "conversation_id": "c-42", "message_id": "8f3…", "sequence_number": 1,
 "client_message_id": null, "sender_id": "engagehub", "sender_type": "system", "sender_name": "EngageHub",
 "text": "Hi! How can we help?", "metadata": {}, "replayed": true, "timestamp": "2026-12-05T11:59:58Z"}
```
```json
{"type": "connect", "status": "synchronized", "tenant_id": "acme", "conversation_id": "c-42",
 "timestamp": "…", "replayed_count": 1, "through_sequence": 1}
```

The customer sends a message. `client_message_id` (8 to 64 characters from `A-Z a-z 0-9 . _ : -`) is the idempotency key:

```json
{"type": "message", "tenant_id": "acme", "conversation_id": "c-42", "client_message_id": "web-7f2c91",
 "sender_id": "cust-acme-dana", "sender_type": "customer", "text": "Where is my order ORD-1001?",
 "timestamp": "2026-12-05T12:00:05Z"}
```
```json
{"type": "delivered", "tenant_id": "acme", "conversation_id": "c-42", "timestamp": "…",
 "client_message_id": "web-7f2c91", "message_id": "a51…", "sequence_number": 2,
 "sender_id": "cust-acme-dana", "sender_type": "customer", "duplicate": false}
```

A virtual agent's reply arrives as a `message` with `"sender_type": "virtual_agent"`. A human agent's reply has `"human_agent"`. The client acknowledges what it has stored:

```json
{"type": "acknowledged", "tenant_id": "acme", "conversation_id": "c-42", "sequence_number": 3, "message_id": "c07…"}
```
```json
{"type": "acknowledged", "status": "recorded", "tenant_id": "acme", "conversation_id": "c-42",
 "timestamp": "…", "sequence_number": 3, "message_id": "c07…"}
```

Typing:

```json
{"type": "typing", "tenant_id": "acme", "conversation_id": "c-42", "is_typing": true}
```
```json
{"type": "typing", "tenant_id": "acme", "conversation_id": "c-42", "timestamp": "…",
 "sender_id": "agent-acme-alice", "sender_type": "human_agent", "is_typing": true}
```

## Reconnecting without losing messages

- The server sends `delivered` only after the message is stored durably (Redis sequence and Kafka acknowledgement). Until then, keep the message and resend it with the same `client_message_id` after reconnecting. A resend of a stored message returns `delivered` with `"duplicate": true` and the original `message_id`. The message is never stored twice.
- After a lost connection, open a new socket and send `reconnect` with the highest sequence number you hold in order. The server replays everything after it, marked `"replayed": true`, then sends `reconnect` with `status: "synchronized"`. With `connect` instead, it resumes after your last `acknowledged` sequence.
- `"incomplete"` means the durable history could not be read; send `reconnect` again shortly.
- When a replica shuts down, it sends `{"type": "reconnect", "status": "required", "reason": "server_draining"}` (or `"server_restarting"`), with `reconnect_url` (the public gateway) when `PUBLIC_GATEWAY_URL` is set, and closes with code `1012`. Reconnect at once: the session was handed off, so another replica claims it immediately and replays after the last acknowledgement ([chat-k8s-deployment.md](chat-k8s-deployment.md)).
- A replica that is shutting down refuses new connections with error `server_draining` (`retryable: true`) and close code `1013`. Reconnect at once through the gateway.
- Drop duplicates by `message_id` and order by `sequence_number`.

```json
{"type": "reconnect", "token": "<JWT>", "tenant_id": "acme", "conversation_id": "c-42", "last_seen_sequence": 3}
```

## Errors

Invalid frames get an `error` and the connection stays open:

```json
{"type": "error", "tenant_id": "acme", "conversation_id": "c-42", "timestamp": "…",
 "code": "invalid_message", "message": "client_message_id: String should have at least 8 characters",
 "retryable": false, "client_message_id": null}
```

| Code | Meaning | Retry? |
|---|---|---|
| `invalid_json` | Not a JSON object | Fix the frame |
| `invalid_message` | Missing or invalid fields, or unknown fields | Fix the frame |
| `unsupported_type` | Unknown `type` | Fix the frame |
| `tenant_mismatch`, `conversation_mismatch` | Frame names another tenant or conversation | Fix the frame |
| `sender_mismatch` | `sender_id` or `sender_type` is not the signed-in user | Fix the frame |
| `already_connected` | A second `connect` on an open connection | Send `reconnect` to resync |
| `invalid_ack` | Acknowledged a sequence this connection was not sent | No |
| `not_assigned`, `read_only`, `conversation_resolved` | Not allowed to send in this conversation now | No |
| `temporarily_unavailable` (`retryable: true`) | The message was not stored | Resend with the same `client_message_id` |
| `superseded` | The same user opened a newer connection | No (the newer one is active) |
| `ownership_busy` | Another pod still holds the conversation's lease; includes `retry_after_ms` and `owner_pod` | Yes, after `retry_after_ms` |
| `stale_owner` | This pod lost ownership to a newer generation; the frame was not committed | Yes: reconnect, then resend with the same `client_message_id` |

A bad first frame is answered with an `error`, then the socket is closed:

| Close code | Cause |
|---|---|
| `4400` | First frame is not `connect` or `reconnect`, is malformed, or names another conversation |
| `4401` | Missing or invalid token |
| `4403` | Token's tenant differs from the URL, or the role does not fit the endpoint |
| `4404` | Conversation does not exist or belongs to another customer |
| `4409` | Superseded by a newer connection of the same user, or `stale_owner` |
| `1012` | Server restarting: reconnect |
| `1013` | Session store temporarily unavailable, `ownership_busy`, or `server_draining`: reconnect (after `retry_after_ms` when given) |

Session state for each conversation (owner pod, connection states, delivery and acknowledgement cursor, buffered frames) is kept in Redis; see [redis-session-state.md](redis-session-state.md). Ownership handover between pods, and the `ownership_busy` and `stale_owner` errors, are described in [session-handover.md](session-handover.md).

Assignment changes (an agent joining or a transfer) are not separate frame types. They arrive as `system` messages in the conversation, such as "Alice Morgan has joined the conversation."
