#!/usr/bin/env bash
# Copy this repo to the demo machine and start the compose stack.
# Secrets are generated on the machine. They are not printed and not committed.
set -euo pipefail

REGION=us-east-2
NAME=engagehub-demo
KEY_PATH="${HOME}/.ssh/engagehub-demo"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export AWS_DEFAULT_REGION="$REGION"

id=$(aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=${NAME}" "Name=instance-state-name,Values=pending,running" \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [[ "$id" == "None" || -z "$id" ]]; then
  echo "no running ${NAME} instance; run scripts/cloud/up.sh first" >&2
  exit 1
fi
ip=$(aws ec2 describe-instances --instance-ids "$id" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
ssh_opts=(-i "$KEY_PATH" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

echo "waiting for SSH and Docker on ${ip}"
for _ in $(seq 1 60); do
  if ssh "${ssh_opts[@]}" "ec2-user@${ip}" 'test -f /var/lib/engagehub-cloud-ready && docker info >/dev/null 2>&1'; then
    break
  fi
  sleep 10
done
ssh "${ssh_opts[@]}" "ec2-user@${ip}" 'test -f /var/lib/engagehub-cloud-ready && docker info >/dev/null'

rsync -az --delete \
  --exclude .git --exclude .cursor --exclude notes --exclude .venv \
  --exclude node_modules --exclude '**/__pycache__' --exclude .env \
  --exclude '*.pem' \
  -e "ssh ${ssh_opts[*]}" \
  "${ROOT}/" "ec2-user@${ip}:/opt/engagehub/"

ssh "${ssh_opts[@]}" "ec2-user@${ip}" 'bash -s' <<'REMOTE'
set -euo pipefail
cd /opt/engagehub
if [[ ! -f .env ]]; then
  umask 077
  jwt=$(openssl rand -hex 32)
  pg=$(openssl rand -hex 16)
  cat > .env <<EOF
JWT_SECRET=${jwt}
POSTGRES_PASSWORD=${pg}
DEMO_PASSWORD=engagehub-demo
SEED_DEMO_DATA=true
EOF
fi
export COMPOSE_PARALLEL_LIMIT=1
sudo docker compose -f docker-compose.yml -f docker-compose.cloud.yml up -d --build
REMOTE

echo "stack started; waiting for the gateway"
for _ in $(seq 1 60); do
  if curl -fsS "http://${ip}/healthz" >/dev/null; then
    echo "http://${ip}/healthz ok"
    exit 0
  fi
  sleep 10
done
echo "gateway did not answer on http://${ip}/healthz" >&2
exit 1
