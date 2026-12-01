#!/usr/bin/env bash
# Record a kind-cluster run: pod readiness, one chat-pod delete, tenant
# isolation through the gateway, and chat while analytics is scaled to zero.
#
#   scripts/k8s/record_cluster_evidence.sh evidence/kind-run.txt
#
# Needs the engagehub context, the gateway port-forward on $GATEWAY, and the
# demo password. The token from login is not written to the output file.
set -euo pipefail
NS=${NS:-engagehub}
CTX=${CTX:-kind-engagehub}
GATEWAY=${GATEWAY:-http://127.0.0.1:18080}
OUT=${1:-evidence/kind-run.txt}
K() { kubectl --context "$CTX" -n "$NS" "$@"; }
# The port-forward drops its connection when a gateway pod is replaced.
http_code() {
  local url=$1
  shift
  local code
  local attempt
  for attempt in 1 2 3 4 5 6; do
    if code=$(curl -sS -o /tmp/eh-body.json -w '%{http_code}' --max-time 20 "$@" "$url"); then
      printf '%s' "$code"
      return 0
    fi
    sleep 2
  done
  printf '000'
  return 1
}

mkdir -p "$(dirname "$OUT")"
: >"$OUT"
log() { printf '%s\n' "$*" | tee -a "$OUT"; }

restore_analytics() {
  K scale deployment/analytics-service --replicas=2 >/dev/null 2>&1 || true
}
trap restore_analytics EXIT

log "recorded_at $(date -u +%Y-%m-%dT%H:%M:%SZ)"
log "context $CTX"
log "gateway $GATEWAY"
log ""
log "\$ kubectl get nodes"
K get nodes | tee -a "$OUT"
log ""
log "\$ kubectl -n $NS get pods"
K get pods | tee -a "$OUT"
ready=$(K get pods --no-headers | awk '$2=="1/1"{n++} END{print n+0}')
log "ready_pods $ready"
log ""
log "gateway_dns_resolver $(K get deployment api-gateway -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="DNS_RESOLVER")].value}')"

log ""
log "chat pod delete"
before=$(K get pods -l app.kubernetes.io/name=chat-service --no-headers | awk '{print $1}' | paste -sd, -)
victim=$(K get pods -l app.kubernetes.io/name=chat-service --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.status.containerStatuses[0].ready}{"\n"}{end}' | awk '$2=="true"{print $1; exit}')
log "before $before"
log "deleted $victim"
start=$(date +%s)
K delete pod "$victim" --wait=true --timeout=180s >/dev/null
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  ready_now=$(K get pods -l app.kubernetes.io/name=chat-service --field-selector=status.phase=Running --no-headers | awk -v victim="$victim" '$2=="1/1" && $1!=victim {n++} END{print n+0}')
  [ "$ready_now" -ge 2 ] && break
  sleep 1
done
elapsed=$(( $(date +%s) - start ))
after=$(K get pods -l app.kubernetes.io/name=chat-service --no-headers | awk '{print $1,$2}' | paste -sd, -)
log "recovery_seconds $elapsed"
log "after $after"
health=$(http_code "$GATEWAY/healthz")
log "gateway_health_after_delete $health"

log ""
log "tenant isolation"
login_code=$(http_code "$GATEWAY/api/auth/login" -H 'Content-Type: application/json' \
  -d '{"tenant_id":"acme","email":"dana@acme.example","password":"engagehub-demo"}')
token=$(python3 -c 'import json; print(json.load(open("/tmp/eh-body.json"))["access_token"])')
log "dana_login $login_code"
own=$(http_code "$GATEWAY/api/order/orders/ORD-1001" -H "Authorization: Bearer $token")
cp /tmp/eh-body.json /tmp/eh-own.json
other=$(http_code "$GATEWAY/api/order/orders/ORD-2001" -H "Authorization: Bearer $token")
log "dana_ORD-1001 $own"
log "dana_ORD-2001 $other"
python3 - <<'PY' | tee -a "$OUT"
import json
own = json.load(open("/tmp/eh-own.json"))
print(f"own_order id={own.get('id')} status={own.get('status')}")
PY

log ""
log "analytics scaled to 0"
K scale deployment/analytics-service --replicas=0 >/dev/null
K rollout status deployment/analytics-service --timeout=120s | tee -a "$OUT"
analytics_ready=0
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
  analytics_ready=$(K get pods -l app.kubernetes.io/name=analytics-service --field-selector=status.phase=Running --no-headers | awk '$2=="1/1"{n++} END{print n+0}')
  [ "$analytics_ready" = 0 ] && break
  sleep 2
done
log "analytics_desired $(K get deployment analytics-service -o jsonpath='{.spec.replicas}')"
log "analytics_ready $analytics_ready"
conv=$(http_code "$GATEWAY/api/chat/conversations" \
  -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d '{}')
log "conversation_while_analytics_down $conv"
K scale deployment/analytics-service --replicas=2 >/dev/null
K rollout status deployment/analytics-service --timeout=180s | tee -a "$OUT"
log "analytics_restored $(K get pods -l app.kubernetes.io/name=analytics-service --no-headers | awk '$2=="1/1"{n++} END{print n+0}')"
log "done"
