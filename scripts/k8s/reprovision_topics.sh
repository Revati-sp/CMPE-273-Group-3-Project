#!/usr/bin/env bash
# Recreate every Kafka topic on the kind cluster.
#
# The kind broker keeps its log in the container filesystem, and the
# kafka-topics Job is deleted an hour after it succeeds (ttlSecondsAfterFinished).
# After `colima stop` / `colima start` the broker is empty and nothing creates
# the topics again, so chat returns 503. This deletes the finished Job and
# applies the kind overlay, which starts a new idempotent provision run.
#
#   scripts/k8s/reprovision_topics.sh
set -euo pipefail
NS=${NS:-engagehub}
CTX=${CTX:-kind-engagehub}
OVERLAY=${OVERLAY:-deploy/k8s/overlays/kind}
cd "$(dirname "$0")/../.."

kubectl --context "$CTX" -n "$NS" delete job kafka-topics --ignore-not-found
kubectl --context "$CTX" apply -k "$OVERLAY"
kubectl --context "$CTX" -n "$NS" wait --for=condition=complete job/kafka-topics --timeout=180s
echo "Kafka topics provisioned."
