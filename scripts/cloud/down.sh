#!/usr/bin/env bash
# Stop the demo and delete the machine. Refuses to run unless CONFIRM=1,
# because the assignment link dies with the instance.
set -euo pipefail

if [[ "${CONFIRM:-}" != "1" ]]; then
  echo "set CONFIRM=1 to terminate the engagehub-demo instance" >&2
  exit 2
fi

REGION=us-east-2
NAME=engagehub-demo
export AWS_DEFAULT_REGION="$REGION"

ids=$(aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=${NAME}" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[].Instances[].InstanceId' --output text)
if [[ -n "$ids" && "$ids" != "None" ]]; then
  aws ec2 terminate-instances --instance-ids $ids >/dev/null
  aws ec2 wait instance-terminated --instance-ids $ids
  echo "terminated $ids"
else
  echo "no instance to terminate"
fi
