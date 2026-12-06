# Chat Service on Kubernetes

This document covers how Chat Service runs as a highly available workload: what the manifests contain, how a pod is terminated without losing live conversations, and the commands to apply, check, roll, break and verify it.

Manifests are in `deploy/k8s/chat-service/`. The production entry point is `deploy/k8s` (`kubectl apply -k deploy/k8s`). The local kind cluster uses `deploy/k8s/overlays/kind`. Autoscaling (`hpa.yaml`, KEDA) and the observability stack (Prometheus, Grafana, Jaeger) are covered in the README's "Horizontal scaling" section and are not changed here.

## Resources

| Resource | File | What matters |
|---|---|---|
| Deployment `chat-service` | `deployment.yaml` | 2 replicas, `RollingUpdate` with `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 5`; startup, liveness and readiness probes; preStop drain; `terminationGracePeriodSeconds: 45`; requests 100m CPU / 192Mi, limits 1 CPU / 384Mi; non-root, read-only root filesystem; spread across nodes |
| Service `chat-service` | `service.yaml` | Port 8000 (`http`). No session affinity: any replica can serve any conversation |
| ConfigMap `chat-service-config` | `configmap.yaml` | Chat settings (below). No secrets |
| PodDisruptionBudget `chat-service` | `pdb.yaml` | `minAvailable: 1`, so a node drain evicts one pod at a time; `unhealthyPodEvictionPolicy: AlwaysAllow` |
| ConfigMap `engagehub-config` | `../base/configmap.yaml` | Kafka, Redis Cluster, PostgreSQL host and session-service addresses, shared by all services |
| Secret `engagehub-secrets` | generated from `../base/secret.env` | `JWT_SECRET`, `POSTGRES_USER`, `POSTGRES_PASSWORD`. `secret.env` is git-ignored; only `secret.env.example`, which has placeholders, is committed |

### Environment

| Variable | Source | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `engagehub-config` | Kafka brokers |
| `REDIS_MODE`, `REDIS_NODES` | `engagehub-config` | Redis Cluster |
| `POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD` → `DATABASE_URL` | `engagehub-config`, `engagehub-secrets` | `postgresql+asyncpg://…/eh_chat`, assembled in the pod |
| `SESSION_GRPC_TARGET` | `engagehub-config` | session-service history (gRPC) |
| `PUBLIC_GATEWAY_URL` | `chat-service-config` | Where clients reconnect: sent as `reconnect_url` when a pod hands a session off. Always the gateway, never a pod |
| `JWT_SECRET` | `engagehub-secrets` | Token verification |
| `LIVE_OWNER_LEASE_SECONDS` (15), `LIVE_HEARTBEAT_SECONDS` (10) | `chat-service-config` | Ownership lease; the owner renews it every `min(heartbeat, lease / 3)` = 5 s |
| `LIVE_DRAIN_GRACE_SECONDS` (3; 2 on kind) | `chat-service-config` | How long existing live connections keep working after drain starts |
| `LIVE_SESSION_TTL_SECONDS`, `LIVE_SESSION_CLOSED_TTL_SECONDS`, `LIVE_PENDING_BUFFER_MAX` | `chat-service-config` | Redis live-session expiry and the buffer for frames whose send failed |
| `SESSION_LEASE_SECONDS`, `SESSION_LEASE_RENEW_SECONDS`, `SESSION_SNAPSHOT_TTL_SECONDS`, `CURSOR_TTL_SECONDS` | `chat-service-config` | The reply stream's session snapshot and cursor |
| `POD_NAME` | downward API | The pod's identity in ownership records |

The variables Chat Service needs to reach Kafka, Redis, PostgreSQL and the gateway are referenced by key, not only through `envFrom`. A missing key therefore stops the pod at start instead of falling back to a built-in default address.

### kind overlay

`deploy/k8s/overlays/kind/chat-config-patch.yaml` changes only three settings:
- `ENABLE_DEV_ENDPOINTS=true` (the demo publish endpoint)
- `PUBLIC_GATEWAY_URL=http://localhost:18080` (the port-forward)
- `LIVE_DRAIN_GRACE_SECONDS=2`

The kind overlay also supplies single-node Kafka, Redis and PostgreSQL (`infrastructure.yaml`, `config-patch.yaml`).

## Probes

| Probe | Path | Timing | Fails when |
|---|---|---|---|
| startup | `/health` | every 5 s, up to 36 failures (3 min) | The process has not started: connecting to Kafka, Redis and PostgreSQL and creating tables can be slow. Liveness waits for it |
| liveness | `/health` | every 10 s, 3 failures | The process is stuck. It does **not** fail while draining, so a draining pod is not restarted |
| readiness | `/ready` | every 5 s, 2 failures | Kafka, Redis or PostgreSQL is unreachable, or the pod is draining. The pod then leaves the Service endpoints |

## Termination: drain, persist, hand off

When Kubernetes stops a pod (rolling update, `kubectl delete pod`, node drain, scale down):

| Time | What happens |
|---|---|
| 0 s | **preStop** calls `POST http://127.0.0.1:8000/internal/drain`. Several things happen at once. `/ready` returns 503, and within one readiness window (≤ 10 s) the pod leaves the Service endpoints. New live sessions are **refused** with `server_draining` (close `1013`, `retryable: true`), and the client reconnects through the gateway to another replica. Existing connections **keep working**: a message being sent or acknowledged can finish. |
| 3 s (`LIVE_DRAIN_GRACE_SECONDS`) | Each remaining live session is **persisted**: customer `disconnected`, state `reconnecting`, owner lease released, snapshot published to the compacted `chat.live-session-state` topic. Its lease-renewal task stops. Then the client gets `{"type": "reconnect", "status": "required", "reason": "server_draining", "reconnect_url": "<gateway>/ws/customer/<tenant>/<conversation>"}`, and the socket closes with `1012`. |
| 3 s + | The client reconnects. Another replica **claims** the session at once (handover reason `released`, no wait for lease expiry), **replays** everything after the last acknowledged sequence, and continues with the next owner generation. A write from the old pod is refused (`stale_owner`). |
| 12 s | preStop ends; **SIGTERM**. uvicorn stops accepting connections and closes the rest (up to 15 s). The lifespan shutdown hands off any session still open the same way, then stops the Kafka consumers and producers. |
| 45 s | `terminationGracePeriodSeconds`: SIGKILL if anything is still running. The timeline above needs about 32 s. |

A pod that dies without this sequence (OOM kill, node failure, `--grace-period=0 --force`) cannot hand off. Its sessions are recovered when its lease expires, within `LIVE_OWNER_LEASE_SECONDS`. Clients see `ownership_busy` with `retry_after_ms` until then ([session-handover.md](session-handover.md)).

## Rolling update

With 2 replicas, `maxSurge: 1` and `maxUnavailable: 0`, the controller starts one new pod and waits until it has been ready for `minReadySeconds`. Only then does it terminate one old pod, which drains as above, and it repeats for the other. At least 2 pods are ready throughout. Each old pod hands its sessions to a ready pod, so each customer sees one reconnect per pod that held their conversation, with no lost committed messages and no duplicates on screen.

## Commands

All of them use the `engagehub` namespace. Set `NAMESPACE` to change it.

### Validate (no cluster needed)

```bash
scripts/k8s/chat_workload.sh validate            # render prod and kind, print the key settings, run the static checks
scripts/k8s/chat_workload.sh validate --server   # also a server-side dry run against the current kubectl context
```

The static checks (`services/chat-service/tests/test_k8s_chat_workload.py`) verify:
- the probe paths against the app's real routes
- the termination timeline against `terminationGracePeriodSeconds`
- that the readiness window and the drain grace fit inside the preStop pause
- a simulated rolling update that never drops below the desired replicas
- that every ConfigMap key is a real setting
- that every Kafka, Redis, PostgreSQL and gateway reference points to an existing ConfigMap or Secret key
- that no credentials are committed

### Apply

```bash
# Local kind cluster (Kafka, Redis, PostgreSQL included):
scripts/k8s/kind_up.sh                                  # creates the cluster, loads images, applies the kind overlay
scripts/k8s/chat_workload.sh apply kind                 # re-apply after changing the manifests

# A cluster with your own Kafka, Redis Cluster and PostgreSQL:
cp deploy/k8s/base/secret.env.example deploy/k8s/base/secret.env      # then set real values
$EDITOR deploy/k8s/base/configmap.yaml deploy/k8s/chat-service/configmap.yaml   # addresses, PUBLIC_GATEWAY_URL
scripts/k8s/chat_workload.sh apply prod                 # kubectl apply -k deploy/k8s, then waits for the rollout
```

### Check pod health

```bash
scripts/k8s/chat_workload.sh health
```

It shows the pods, their readiness and restarts, the Service endpoints (only ready pods receive new connections), the PodDisruptionBudget, and `/ready` from inside each pod. Expected on a healthy cluster:

```text
== Readiness and restarts
chat-service-6d8f9c7b5-2kxqz  ready=true  restarts=0
chat-service-6d8f9c7b5-9wtlm  ready=true  restarts=0
== Service endpoints (only ready pods receive new connections)
chat-service-6d8f9c7b5-2kxqz  ready=true
chat-service-6d8f9c7b5-9wtlm  ready=true
== Disruption budget
NAME           MIN AVAILABLE   MAX UNAVAILABLE   ALLOWED DISRUPTIONS   AGE
chat-service   1               N/A               1                     5m
```

The same with plain kubectl:

```bash
kubectl -n engagehub get pods -l app.kubernetes.io/name=chat-service -o wide
kubectl -n engagehub get endpointslices -l kubernetes.io/service-name=chat-service
kubectl -n engagehub get pdb chat-service
kubectl -n engagehub describe pod -l app.kubernetes.io/name=chat-service | grep -A3 -E "Liveness|Readiness|Startup"
```

### Perform a rolling update

```bash
scripts/k8s/chat_workload.sh rollout
# or: kubectl -n engagehub rollout restart deployment/chat-service
#     kubectl -n engagehub rollout status deployment/chat-service
#     kubectl -n engagehub set image deployment/chat-service chat-service=engagehub/chat-service:<new-tag>
```

The script records the lowest number of ready replicas during the rollout and fails if it ever reaches 0. It then prints the drain log lines (`live chat draining`, `live sessions handed off`). To roll back: `kubectl -n engagehub rollout undo deployment/chat-service`.

### Stop one pod

```bash
scripts/k8s/chat_workload.sh stop-one            # graceful: preStop drain, hand-off, SIGTERM
scripts/k8s/chat_workload.sh stop-one --force    # crash: no drain; sessions recover when the lease expires
# or: kubectl -n engagehub delete pod <pod>
```

The Deployment replaces the pod, and the script waits for the rollout to be complete again.

### Verify session recovery

```bash
kubectl -n engagehub port-forward svc/api-gateway 18080:8080 &
scripts/k8s/chat_workload.sh verify-recovery --mode stop   # graceful: expect handover reason "released"
scripts/k8s/chat_workload.sh verify-recovery --mode kill   # crash: expect "lease_expired" after up to 15 s
```

This runs `scripts/chaos/live_chat_failover.py --platform kubernetes`. A customer and an agent chat, and the pod that owns the conversation is stopped or killed. The customer reconnects, and the script checks four things:
- another pod claimed the session with a higher generation
- every message after the last acknowledgement was replayed in order
- nothing was duplicated
- the conversation continues

It prints the recovery status and metric changes ([README: Chaos recovery workflow](../README.md#chaos-recovery-workflow-live-chat)).

To check one conversation by hand:

```bash
curl -s -H "Authorization: Bearer $TOKEN" localhost:18080/api/chat/live/acme/$CONVERSATION/status \
  | jq '{state, owner, handover, cursor, head_sequence}'
kubectl -n engagehub logs -l app.kubernetes.io/name=chat-service --since=10m --prefix \
  | grep -E "live chat draining|live sessions handed off|conversation claimed by new pod|stale owner rejected"
```

## Guarantees and limitations

- **Graceful termination hands sessions off immediately.**
  - Proven offline by `services/chat-service/tests/test_graceful_drain.py`, with two pods in one process.
  - What it shows: a draining pod refuses new sessions while existing ones keep working. Each session is persisted and its lease released before the socket closes, and the other pod claims at once and replays.
- **A crashed pod's sessions recover after the lease expires** (≤ 15 s), not immediately.
- **Clients must follow the protocol.** That means reconnecting on `1012` or `1013`, retrying `ownership_busy` after `retry_after_ms`, and dropping repeated sequence numbers. Delivery to the screen is at-least-once, and messages not yet acknowledged before the hand-off are sent again.
- **Messages in flight.** Messages the sender had not been told were `delivered` before a crash must be resent with the same `client_message_id`. Graceful termination lets in-flight writes finish during the drain grace.
- **Probe and timing values are checked statically, not on a cluster here.** These manifests and `chat_workload.sh` have not been exercised on a cluster as part of this change; run `validate --server`, `rollout` and `verify-recovery` on your cluster to confirm.
- **Not in scope here.** Autoscaling (`hpa.yaml`, KEDA) and dashboards belong to the horizontal-scaling work. A rollout with 2 replicas is not a capacity test.
