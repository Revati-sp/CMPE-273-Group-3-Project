#!/usr/bin/env bash
# Chat Service workload on Kubernetes: validate, apply, check health, roll, stop a pod, verify recovery.
#
#   scripts/k8s/chat_workload.sh validate            # offline: render prod + kind, check them (no cluster)
#   scripts/k8s/chat_workload.sh validate --server   # also a server-side dry run against the current context
#   scripts/k8s/chat_workload.sh apply [overlay]     # overlay: kind (default) or prod
#   scripts/k8s/chat_workload.sh health              # pods, readiness, restarts, endpoints, PDB, /ready
#   scripts/k8s/chat_workload.sh rollout             # rolling restart; checks that a ready replica remains
#   scripts/k8s/chat_workload.sh stop-one [--force]  # delete one pod (graceful, or --force for a crash)
#   scripts/k8s/chat_workload.sh verify-recovery [--mode kill|stop|isolate]
#                                                    # live chat survives losing a pod (needs the gateway
#                                                    # port-forward: see docs/chat-k8s-deployment.md)
#
# Environment: NAMESPACE (default engagehub), GATEWAY (default http://localhost:18080).
# Only the chat-service Deployment and its pods are changed; nothing else in the cluster.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NAMESPACE=${NAMESPACE:-engagehub}
GATEWAY=${GATEWAY:-http://localhost:18080}
K8S="$ROOT/deploy/k8s"
SELECTOR=app.kubernetes.io/name=chat-service
k() { kubectl -n "$NAMESPACE" "$@"; }
say() { printf '\n== %s\n' "$*"; }

overlay_path() {
  case "${1:-kind}" in
    kind) echo "$K8S/overlays/kind" ;;
    prod) echo "$K8S" ;;
    *) echo "unknown overlay: $1 (kind or prod)" >&2; exit 2 ;;
  esac
}

# kustomize needs deploy/k8s/base/secret.env. Never commit it; use the example for offline renders.
with_secret() {
  local created=0
  if [[ ! -f "$K8S/base/secret.env" ]]; then
    cp "$K8S/base/secret.env.example" "$K8S/base/secret.env"
    created=1
  fi
  local status=0
  "$@" || status=$?
  if [[ $created == 1 ]]; then rm -f "$K8S/base/secret.env"; fi
  return $status
}

validate() {
  local server=0
  [[ "${1:-}" == "--server" ]] && server=1
  # A private directory per run, so two validations at once never read each other's render.
  local out
  out="$(mktemp -d "${TMPDIR:-/tmp}/chat-workload.XXXXXX")"
  for overlay in prod kind; do
    say "Render $overlay"
    with_secret kubectl kustomize "$(overlay_path $overlay)" > "$out/chat-$overlay.yaml"
    python3 - "$out/chat-$overlay.yaml" <<'EOF'
import sys, yaml
docs = {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(open(sys.argv[1])) if d}
dep = docs[("Deployment", "chat-service")]
spec, pod = dep["spec"], dep["spec"]["template"]["spec"]
c = pod["containers"][0]
print(f"   Deployment chat-service: replicas {spec['replicas']}, strategy {spec['strategy']['rollingUpdate']}, "
      f"grace {pod['terminationGracePeriodSeconds']}s")
print(f"   probes: startup {c['startupProbe']['httpGet']['path']}, liveness {c['livenessProbe']['httpGet']['path']}, "
      f"readiness {c['readinessProbe']['httpGet']['path']}")
print(f"   PodDisruptionBudget minAvailable {docs[('PodDisruptionBudget', 'chat-service')]['spec']['minAvailable']}")
cfg = docs[("ConfigMap", "chat-service-config")]["data"]
print(f"   gateway {cfg['PUBLIC_GATEWAY_URL']}, lease {cfg['LIVE_OWNER_LEASE_SECONDS']}s, "
      f"drain grace {cfg['LIVE_DRAIN_GRACE_SECONDS']}s, dev endpoints {cfg['ENABLE_DEV_ENDPOINTS']}")
EOF
    if command -v kubeconform >/dev/null; then
      kubeconform -strict -summary -ignore-missing-schemas "$out/chat-$overlay.yaml"
    else
      echo "   (kubeconform not installed: schema validation skipped)"
    fi
  done
  rm -rf "$out"
  say "Static checks"
  (cd "$ROOT/services/chat-service" && python3 -m pytest -q tests/test_k8s_chat_workload.py tests/test_k8s_manifests.py)
  if [[ $server == 1 ]]; then
    say "Server-side dry run against $(kubectl config current-context)"
    with_secret kubectl apply -k "$(overlay_path kind)" --dry-run=server >/dev/null
    echo "   accepted by the API server"
  fi
}

apply() {
  local path
  path=$(overlay_path "${1:-kind}")
  [[ -f "$K8S/base/secret.env" ]] || { echo "create deploy/k8s/base/secret.env from secret.env.example first" >&2; exit 1; }
  say "Apply $path"
  kubectl apply -k "$path"
  k rollout status deployment/chat-service --timeout=300s
}

health() {
  say "Pods"
  k get pods -l "$SELECTOR" -o wide
  say "Readiness and restarts"
  k get pods -l "$SELECTOR" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"  ready="}{.status.containerStatuses[0].ready}{"  restarts="}{.status.containerStatuses[0].restartCount}{"\n"}{end}'
  say "Service endpoints (only ready pods receive new connections)"
  k get endpointslices -l kubernetes.io/service-name=chat-service \
    -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}{"  ready="}{.conditions.ready}{"\n"}{end}'
  say "Disruption budget"
  k get pdb chat-service
  say "/ready from inside each pod"
  for pod in $(k get pods -l "$SELECTOR" -o jsonpath='{.items[*].metadata.name}'); do
    printf '   %s: ' "$pod"
    k exec "$pod" -- python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8000/ready', timeout=3).read().decode())" \
      || echo "not ready"
  done
}

rollout() {
  local desired
  desired=$(k get deployment chat-service -o jsonpath='{.spec.replicas}')
  say "Rolling restart of $desired replicas (maxUnavailable 0, maxSurge 1)"
  k rollout restart deployment/chat-service
  local lowest=$desired
  while ! k rollout status deployment/chat-service --timeout=5s >/dev/null 2>&1; do
    local ready
    ready=$(k get deployment chat-service -o jsonpath='{.status.readyReplicas}')
    ready=${ready:-0}
    (( ready < lowest )) && lowest=$ready
    printf '   ready replicas: %s\n' "$ready"
  done
  k rollout status deployment/chat-service
  echo "   lowest number of ready replicas during the rollout: $lowest (desired $desired)"
  (( lowest >= 1 )) || { echo "FAILED: no ready replica at some point" >&2; exit 1; }
  k logs -l "$SELECTOR" --since=5m --prefix 2>/dev/null | grep -E "live chat draining|live sessions handed off|draining: readiness" | tail -n 10 || true
}

stop_one() {
  local pod
  pod=$(k get pods -l "$SELECTOR" -o jsonpath='{.items[0].metadata.name}')
  if [[ "${1:-}" == "--force" ]]; then
    say "Crash $pod (no preStop, no graceful shutdown)"
    k delete pod "$pod" --grace-period=0 --force
  else
    say "Stop $pod gracefully (preStop drain, hand-off, SIGTERM)"
    k delete pod "$pod" --wait=false
    for _ in $(seq 1 30); do
      k logs "$pod" 2>/dev/null | grep -E "live chat draining|live sessions handed off" && break
      sleep 1
    done
  fi
  k rollout status deployment/chat-service --timeout=300s
  k get pods -l "$SELECTOR"
}

verify_recovery() {
  local mode=kill
  [[ "${1:-}" == "--mode" ]] && mode=${2:?}
  say "Verify session recovery through $GATEWAY (mode $mode)"
  curl -fsS "$GATEWAY/healthz" >/dev/null || {
    echo "gateway not reachable: run kubectl -n $NAMESPACE port-forward svc/api-gateway 18080:8080" >&2; exit 1; }
  python3 "$ROOT/scripts/chaos/live_chat_failover.py" --platform kubernetes --namespace "$NAMESPACE" \
    --gateway "$GATEWAY" --mode "$mode"
}

command=${1:-}
shift || true
case "$command" in
  validate) validate "$@" ;;
  apply) apply "$@" ;;
  health) health ;;
  rollout) rollout ;;
  stop-one) stop_one "$@" ;;
  verify-recovery) verify_recovery "$@" ;;
  *) sed -n '2,15p' "$0"; exit 2 ;;
esac
