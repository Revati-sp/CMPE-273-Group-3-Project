# Session ownership handover and fencing

A live conversation (`/ws/customer/{tenant_id}/{conversation_id}`, [protocol](chat-websocket-protocol.md)) is owned by one Chat Service pod at a time. When that pod fails, or the customer reconnects and the load balancer picks a different pod, ownership moves to the new pod. This document describes how the move is made safe. Code: `services/chat-service/app/live_session.py` (Redis), `app/live_api.py` (endpoint), `app/handover_log.py` (PostgreSQL).

## Rules

1. **One owner.** The Redis session hash (`eh:{tenant:conversation}:live`, see [redis-session-state.md](redis-session-state.md)) holds `owner_pod` and `owner_generation`.
2. **Short lease.** The owner holds a lease until `owner_lease_expires_at`: `LIVE_OWNER_LEASE_SECONDS` (default 15) from its last heartbeat. The owning pod renews it from a background task while the customer's socket is open, every `min(LIVE_HEARTBEAT_SECONDS, lease / 3)` seconds (5 by default); client frames renew it too. The lease therefore lives exactly as long as the pod keeps running and reaching Redis: a paused, partitioned or killed pod stops renewing, and its lease expires. A customer disconnect releases it (sets it to 0). `owner_heartbeat` records the owner's last renewal.
3. **Claim only when free.** A pod may claim the conversation only if it has no owner, the lease expired, the lease was released, recovery failed, or the pod is already the owner. Otherwise the claim is refused as `busy`. The check and the claim are one Lua script, so two pods can never both succeed.
4. **Generation as fencing token.** Every successful claim increments `owner_generation`. Every write (delivery, acknowledgement, heartbeat, disconnect, completion) carries the writer's generation and is refused as `stale` if it is not the current one.
5. **Check before committing.** Before the endpoint accepts a customer `message`, `acknowledged` or `typing` frame, it verifies its generation. A fenced pod rejects the frame and commits nothing.
6. **The log is never rewritten.** Messages already committed to the sequenced log stay as they are. The new owner replays them from the log; a client retry with the same `client_message_id` is answered as a duplicate with the original sequence number.

## States

```text
                     claim (no other owner)
   (none) ──────────────────────────────────► active ◄────────────────────────┐
                                               │  ▲                           │
                    customer drops (releases   │  │ same pod reclaims,        │ next claim
                    the lease)                 ▼  │ replay done               │ by the owner
                                          reconnecting                        │
                                               │                              │
   claim by another pod after the lease        │                              │
   expired or was released (from active,       ▼                              │
   reconnecting or handover_completed)   handover_started ──replay done──► handover_completed
                                               │   ▲
                                 replay failed │   │ claim by any pod
                                               ▼   │ (reason recovery_retry)
                                          recovery_failed

   any state ── conversation resolved ──► closed
```

| State | Meaning |
|---|---|
| `active` | One pod owns the conversation and the customer is in sync. |
| `reconnecting` | The customer's socket dropped unexpectedly; the lease is released and any pod may claim. |
| `handover_started` | A new pod claimed from a different pod and is replaying the log. |
| `handover_completed` | The new pod finished the replay and serves the conversation. |
| `recovery_failed` | The new owner could not open the connection or replay. Its lease is released, so the next attempt can claim at once. |
| `closed` | The conversation was resolved. |

## Handover, step by step

1. The customer connects to pod B with `connect` or `reconnect`. Pod B checks the token and the conversation.
2. Pod B runs `claim`. If pod A still holds a live lease, pod B answers with an `ownership_busy` error (`retryable: true`, `retry_after_ms`, `owner_pod`) and closes with code `1013`. The client reconnects after the delay.
3. Otherwise pod B becomes the owner with generation `n + 1`, and the state becomes `handover_started`. Redis records `handover_from_pod`, `handover_to_pod`, `handover_from_generation`, `handover_to_generation`, `handover_reason` (`lease_expired`, `released` or `recovery_retry`) and `handover_started_at`. A row is written to the PostgreSQL table `chat_session_handovers`.
4. Pod B replays the messages after the client's last seen sequence from the log, then resends frames buffered by pod A that the replay did not cover.
5. Pod B runs `complete`: `handover_completed` with `handover_completed_at`, and the PostgreSQL row is updated with the replay count. If step 4 failed, pod B runs `fail` instead: `recovery_failed`, the error is stored, and the lease is released.

## What a stale pod sees

When pod A comes back after a pause or a network partition, every Redis write it makes is refused as `stale`. Its next lease renewal is refused too, and pod A then closes its socket with `stale_owner` (code `4409`). Its heartbeat cannot renew pod B's lease, and its disconnect cannot release it. If its customer socket is still open and the customer sends a message, pod A answers:

```json
{"type": "error", "code": "stale_owner", "retryable": true, "client_message_id": "client-msg-0042",
 "message": "This server no longer owns the conversation; the write was rejected. Reconnect to resume."}
```

and closes with code `4409`. Nothing was committed, so the client reconnects (reaching the current owner) and sends the message again with the same `client_message_id`.

If Redis cannot be reached, the generation cannot be checked. Writes are then allowed, and ChatCore's per-connection epoch, checked atomically when a message is reserved, still rejects a superseded socket.

## PostgreSQL table `chat_session_handovers`

| Column | Meaning |
|---|---|
| `tenant_id`, `conversation_id` | The conversation |
| `from_pod`, `to_pod` | Previous and new owner |
| `from_generation`, `to_generation` | Fencing tokens; `(conversation_id, to_generation)` is unique |
| `reason` | `lease_expired`, `released` or `recovery_retry` |
| `state` | `handover_started`, `handover_completed` or `recovery_failed` |
| `error`, `replayed_count` | Why recovery failed; how many messages the replay sent |
| `started_at`, `completed_at` | Timestamps |

Redis is the authority for the current owner; the table is an audit trail that outlives the Redis keys. Writes to it are best effort and never block a connection.

## Recovery status and metrics

`GET /api/chat/live/{tenant_id}/{conversation_id}/status` shows the owner, the lease, the latest handover, the cursor and the handover history. The `engagehub_live_*` metrics count claims (claimed or busy), handovers by reason and outcome, stale-owner rejections and replayed messages, and time the owner gap and the recovery. Both are described in the README section "Chaos recovery workflow (live chat)", along with the failure demonstration (`scripts/chaos/live_chat_failover.py`).

## Tests

`services/chat-service/tests/test_session_handover.py`: normal claim, lease renewal, lease expiry, successful and failed handover, stale owner rejection (in Redis and on the endpoint), concurrent claims with exactly one winner, delayed writes from a partitioned owner, the PostgreSQL log, and no duplicate commits when the client retries after a handover. `services/chat-service/tests/test_chaos_recovery.py`: two pods sharing Redis and Kafka; the owner loses Redis, the reconnect is busy until the lease expires, and the healthy pod claims, replays and continues; a graceful stop is handed over at once.
