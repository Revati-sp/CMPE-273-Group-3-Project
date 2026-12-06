# Chat Service recovery metrics, logs and traces

This document covers the signals Chat Service emits about session recovery: reconnects, ownership handovers, replay, deduplication and fencing. It lists every metric, gives the PromQL to put each on a dashboard panel, and describes the structured log fields and trace spans. The code is `services/chat-service/app/recovery_observability.py`, and the tests are in `services/chat-service/tests/test_recovery_observability.py`.

This branch adds signals only. It does not change any Grafana dashboard, Prometheus configuration or Jaeger setup.

## Getting the metrics into Prometheus

No configuration change is needed:
- **Docker Compose:** `deploy/prometheus/prometheus.yml` already has a `chat-service` job.
- **Kubernetes:** the Chat Service pods carry `prometheus.io/scrape: "true"`, `prometheus.io/port: "8000"` and `prometheus.io/path: /metrics`, which the kind overlay's `engagehub` job discovers.

All metric names start with `chat_` and exist only in Chat Service, so the queries below need no `job` filter. Add `by (pod)` (Kubernetes) or `by (instance)` (Compose) to split by replica.

To check them on a running pod:

```bash
kubectl -n engagehub exec deploy/chat-service -- python -c \
  "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8000/metrics').read().decode())" | grep '^chat_'
docker compose exec chat-service python -c \
  "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8000/metrics').read().decode())" | grep '^chat_'
```

## Metrics

Labels take only the fixed values listed. Tenant and conversation IDs are never labels: they would create one series per conversation. Use the logs to find a particular conversation.

| Metric | Type | Labels (values) | Counts / measures |
|---|---|---|---|
| `chat_websocket_connections_total` | counter | `endpoint` (`customer`, `agent`); `result` (`accepted`, `ownership_busy`, `server_draining`, `unavailable`, `rejected`) | Every live-chat connection attempt and its outcome. `rejected` covers bad tokens, wrong tenant or role, and unknown conversations |
| `chat_websocket_reconnects_total` | counter | `endpoint`; `kind` (`reconnect_frame`: the client sent `reconnect`; `resume`: a new socket for a customer session that already existed) | Accepted connections that resumed a session |
| `chat_messages_committed_total` | counter | `store` (`redis_kafka`: sequenced in Redis and acknowledged by Kafka; `postgres`: the reply log `chat_messages`; `replay_store`: `chat_conversation_events`) | First-time commits. A live message is counted once in `redis_kafka` and again in `replay_store` when the consumer stores it, so filter by `store` |
| `chat_messages_replayed_total` | counter | `source` (`redis`, `kafka`, `durable`, `redis_partial`, `pending_buffer`, `postgres`) | Messages sent again on connect or reconnect, by where replay found them |
| `chat_messages_deduplicated_total` | counter | `stage` (`client_retry`, `fanout`, `replay_overlap`, `pending_overlap`, `replay_store`, `postgres`) | Duplicates recognised and dropped instead of being stored or shown twice |
| `chat_session_handover_started_total` | counter | `reason` (`lease_expired`, `released`, `recovery_retry`) | Sessions claimed from another pod |
| `chat_session_handover_completed_total` | counter | `reason` | Handovers whose replay finished |
| `chat_session_handover_failed_total` | counter | `reason` | Handovers that could not open the connection or replay, or were overtaken by a newer claim |
| `chat_stale_owner_rejected_total` | counter | `action` (`verify`, `delivered`, `acknowledge`, `heartbeat`, `complete`) | Writes refused because a newer owner generation exists (fencing working) |
| `chat_recovery_duration_seconds` | histogram | `kind` (`handover`, `reconnect`) | Time from a customer's claim to the end of the replay. Buckets from 10 ms to 30 s |
| `chat_pending_messages` | gauge | none | Messages delivered to live customers on this pod but not yet acknowledged |
| `chat_active_sessions` | gauge | none | Live customer sessions this pod owns. Agents do not own sessions |

### How the counters relate

- `handover_started` should match `handover_completed` + `handover_failed` over time. A persistent gap means handovers are being abandoned, for example by a client disconnecting mid-replay.
- Each `ownership_busy` connection result is one customer waiting for an old owner's lease to expire. They are expected after a crash, for up to `LIVE_OWNER_LEASE_SECONDS`. After a rolling update they should be rare, because a drained pod releases its leases.
- `stale_owner_rejected` above zero means fencing stopped a pod that had lost ownership. Occasional values after pauses or partitions are expected; a steady rate is not.
- `deduplicated{stage="client_retry"}` counts clients resending after a missed acknowledgement. `fanout` and `replay_overlap` count normal overlap between live delivery and replay.

### PromQL for dashboard panels

| Panel | Query | Visualisation |
|---|---|---|
| Live sessions per pod | `sum by (pod) (chat_active_sessions)` | time series |
| Unacknowledged messages | `sum by (pod) (chat_pending_messages)` | time series |
| Connection outcomes | `sum by (result) (rate(chat_websocket_connections_total[5m]))` | stacked time series |
| Reconnect rate | `sum by (kind) (rate(chat_websocket_reconnects_total[5m]))` | time series |
| Handovers started / completed / failed | `sum by (reason) (increase(chat_session_handover_started_total[1h]))`, and the same for `_completed_total` and `_failed_total` | stat or bar |
| Handover success ratio | `sum(increase(chat_session_handover_completed_total[1h])) / clamp_min(sum(increase(chat_session_handover_started_total[1h])), 1)` | stat (0–1) |
| Recovery time p50 / p95 | `histogram_quantile(0.95, sum by (le, kind) (rate(chat_recovery_duration_seconds_bucket[5m])))` (and 0.5) | time series |
| Messages committed | `sum by (store) (rate(chat_messages_committed_total[5m]))` | time series |
| Messages replayed by source | `sum by (source) (increase(chat_messages_replayed_total[1h]))` | bar |
| Duplicates dropped by stage | `sum by (stage) (increase(chat_messages_deduplicated_total[1h]))` | bar |
| Stale-owner rejections | `sum by (action) (increase(chat_stale_owner_rejected_total[1h]))` | stat |
| Busy refusals (waiting for a lease) | `sum(rate(chat_websocket_connections_total{result="ownership_busy"}[5m]))` | time series |

Suggested alert thresholds, as a starting point to tune:

```yaml
- alert: ChatHandoversFailing
  expr: sum(increase(chat_session_handover_failed_total[10m])) > 5
- alert: ChatRecoverySlow
  expr: histogram_quantile(0.95, sum by (le) (rate(chat_recovery_duration_seconds_bucket{kind="handover"}[10m]))) > 5
- alert: ChatFencingActive
  expr: sum(rate(chat_stale_owner_rejected_total[10m])) > 0.1
```

### Earlier recovery metrics

Some older metrics overlap with the new ones and are kept so existing panels keep working. Prefer the `chat_*` names for new panels:
- **`engagehub_live_*`** (`app/live_metrics.py`): claims, handovers by reason and outcome, owner gap, recovery time.
- **Reply-stream metrics** (`app/replies/metrics.py`).
- **`engagehub_messages_replayed_total`** and **`engagehub_duplicates_suppressed_total`**, shared with other services.

`engagehub_live_owner_gap_seconds` has no `chat_*` equivalent. It measures how long a conversation had no live owner before a handover, and is worth a panel next to recovery time.

## Structured logs

Recovery log records always carry these eight fields. A field that does not apply is `null`, so a log query can rely on every field being present.

| Field | Meaning |
|---|---|
| `tenant_id`, `conversation_id` | The conversation |
| `pod_id` | The pod that wrote the record (for replay-store records, the pod that published the event) |
| `owner_generation` | The ownership generation (fencing token) the pod acted under |
| `sequence_number` | The message or cursor position involved |
| `event_id` | The Kafka event ID, for message records |
| `recovery_state` | `claimed`, `ownership_busy`, `handover_started`, `replayed`, `replay_incomplete`, `synchronized`, `handover_completed`, `recovery_failed`, `fenced`, `handed_off`, `active`, `replay_store` |
| `error_code` | `null` on success; otherwise `ownership_busy`, `stale_owner`, `recovery_failed`, `server_draining`, `duplicate`, `history_unavailable`, `sequence_conflict` |

| Message | Level | `recovery_state` | `error_code` |
|---|---|---|---|
| `live session claimed` | INFO | `claimed` | |
| `live session busy` | WARNING | `ownership_busy` | `ownership_busy` |
| `conversation claimed by new pod` | INFO | `handover_started` | |
| `replay completed` | INFO | `replayed` or `replay_incomplete` | `history_unavailable` if incomplete |
| `handover completed` / `session synchronized` | INFO | `handover_completed` / `synchronized` | |
| `recovery failed` | WARNING | `recovery_failed` | `recovery_failed` |
| `stale owner rejected` | WARNING | `fenced` | `stale_owner` |
| `live session handed off` | INFO | `handed_off` | `server_draining` |
| `message committed` / `duplicate message ignored` | INFO | `active` | `duplicate` for the second |
| `conversation event stored` / `duplicate conversation event ignored` | INFO | `replay_store` | `duplicate` for the second |
| `conversation event conflicts with the stored sequence` | ERROR | `replay_store` | `sequence_conflict` |

Example (one line in the pod's output, formatted here):

```json
{"timestamp": "2026-12-06T18:49:33.425457+00:00", "level": "INFO", "service": "chat-service",
 "pod": "chat-service-6d8f9c7b5-9wtlm", "logger": "app.live_session", "message": "conversation claimed by new pod",
 "correlation_id": "5b1f0c2e-8d1a-4e8e-9b0a-2f6c1d7e3a90", "tenant_id": "acme",
 "conversation_id": "b81dcd62-35c7-465e-963d-0b9dde44783a", "role": "customer", "status": "claimed",
 "state": "handover_started", "previous_owner_pod": "chat-service-6d8f9c7b5-2kxqz", "reason": "lease_expired",
 "generation": 2, "pod_id": "chat-service-6d8f9c7b5-9wtlm", "owner_generation": 2, "sequence_number": 6,
 "event_id": null, "recovery_state": "handover_started", "error_code": null}
```

To follow one conversation through a failure:

```bash
kubectl -n engagehub logs -l app.kubernetes.io/name=chat-service --since=15m --prefix \
  | grep '"conversation_id": "<id>"' | grep '"recovery_state"' \
  | jq -c '{t: .timestamp, pod: .pod_id, msg: .message, state: .recovery_state, gen: .owner_generation, seq: .sequence_number, err: .error_code}'
```

Records also carry `trace_id` when tracing is on. That links a log line to its span in Jaeger.

## Trace spans

Spans use the platform tracer (`engagehub_common.telemetry`). They are exported to Jaeger when `OTEL_ENABLED=true`, and they join the request's trace. Attributes are prefixed `engagehub.`.

| Span | Around | Key attributes |
|---|---|---|
| `chat.websocket.message` | Handling one live-chat client frame (ownership check, then ChatCore) | `tenant_id`, `conversation_id`, `pod_id`, `owner_generation`, `frame_type`, `error_code` (`stale_owner` and protocol errors) |
| `postgres.message_commit` | `MessageLog.append` (`chat_messages`) and the replay-store insert (`chat_conversation_events`) | `table`, `conversation_id`, `sequence_number`, `duplicate` or `outcome`, `event_id` |
| `redis.cursor_update` | The live-session acknowledgement, the participant ack, and the reply-stream cursor | `cursor` (`live_session`, `participant_ack`, `reply_stream`), `sequence_number`, `owner_generation` |
| `kafka.publish` | Each record to `chat.messages`, `chat.conversation-events` and `chat.live-session-state` | `messaging.destination.name`, `conversation_id`, `sequence_number`, `event_id` |
| `chat.session.handover` | Claim from another pod through open, replay and completion | `reason`, `from_pod`, `owner_generation`, `pod_id` |
| `chat.replay` | Finding and sending missing messages | `after_sequence`, `replay_source`, `replayed_count`, `through_sequence` |

In a handover, `chat.replay` is a child of `chat.session.handover`, and the Redis and Kafka spans of the replay sit below it. In Jaeger, search for service `chat-service` and operation `chat.session.handover` to list handovers and see where their time went.

## Tests

`services/chat-service/tests/test_recovery_observability.py` runs two pods in one process (shared Redis and Kafka). It checks the metric changes, the eight log fields and their values, and the spans for these paths:
- a normal session: connect, commit, client retry, pending until acknowledged
- a reconnect to the same pod
- a handover after a pod loses Redis: busy, claimed, replayed, completed, with the replay span nested in the handover span
- a stale-owner write
- a failed handover
- a draining pod refusing connections
- PostgreSQL commits and duplicates
