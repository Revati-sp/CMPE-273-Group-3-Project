#!/usr/bin/env bash
# Start the one Ohio machine for the public demo, or print the one already running.
# The student organization denies EC2 outside us-east-2, so the region is fixed.
# The SSH key stays in ~/.ssh and is never written into the repo.
set -euo pipefail

REGION=us-east-2
NAME=engagehub-demo
KEY_NAME=engagehub-demo
KEY_PATH="${HOME}/.ssh/engagehub-demo"
# This free plan rejects every type that is not free-tier eligible.
# m7i-flex.large is the largest of those: 2 vCPU and 8 GiB.
TYPE=m7i-flex.large
ROOT_GB=30

export AWS_DEFAULT_REGION="$REGION"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

existing=$(aws ec2 describe-instances \
  --filters "Name=tag:Name,Values=${NAME}" "Name=instance-state-name,Values=pending,running" \
  --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [[ "$existing" != "None" && -n "$existing" ]]; then
  ip=$(aws ec2 describe-instances --instance-ids "$existing" \
    --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
  echo "already running ${existing} ${ip}"
  exit 0
fi

if [[ ! -f "${KEY_PATH}" ]]; then
  mkdir -p "${HOME}/.ssh"
  ssh-keygen -t ed25519 -f "${KEY_PATH}" -N "" -C "${KEY_NAME}"
  chmod 600 "${KEY_PATH}"
fi
if ! aws ec2 describe-key-pairs --key-names "$KEY_NAME" >/dev/null 2>&1; then
  aws ec2 import-key-pair --key-name "$KEY_NAME" \
    --public-key-material "fileb://${KEY_PATH}.pub" >/dev/null
fi

vpc=$(aws ec2 describe-vpcs --filters Name=is-default,Values=true --query 'Vpcs[0].VpcId' --output text)
subnet=$(aws ec2 describe-subnets \
  --filters "Name=vpc-id,Values=${vpc}" Name=map-public-ip-on-launch,Values=true \
  --query 'Subnets[0].SubnetId' --output text)
ami=$(aws ssm get-parameter \
  --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
  --query 'Parameter.Value' --output text)

sg=$(aws ec2 describe-security-groups \
  --filters "Name=group-name,Values=${NAME}" "Name=vpc-id,Values=${vpc}" \
  --query 'SecurityGroups[0].GroupId' --output text)
if [[ "$sg" == "None" || -z "$sg" ]]; then
  sg=$(aws ec2 create-security-group --group-name "$NAME" \
    --description "EngageHub public demo, gateway only" --vpc-id "$vpc" \
    --query 'GroupId' --output text)
  myip=$(curl -fsS https://checkip.amazonaws.com)
  aws ec2 authorize-security-group-ingress --group-id "$sg" \
    --protocol tcp --port 22 --cidr "${myip}/32" >/dev/null
  aws ec2 authorize-security-group-ingress --group-id "$sg" \
    --protocol tcp --port 80 --cidr 0.0.0.0/0 >/dev/null
fi

id=$(aws ec2 run-instances \
  --image-id "$ami" \
  --instance-type "$TYPE" \
  --key-name "$KEY_NAME" \
  --security-group-ids "$sg" \
  --subnet-id "$subnet" \
  --associate-public-ip-address \
  --block-device-mappings "[{\"DeviceName\":\"/dev/xvda\",\"Ebs\":{\"VolumeSize\":${ROOT_GB},\"VolumeType\":\"gp3\",\"DeleteOnTermination\":true}}]" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${NAME}}]" \
  --user-data "file://${ROOT}/scripts/cloud/user-data.sh" \
  --query 'Instances[0].InstanceId' --output text)

echo "launched ${id}; waiting for a public address"
aws ec2 wait instance-running --instance-ids "$id"
ip=$(aws ec2 describe-instances --instance-ids "$id" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
echo "running ${id} ${ip}"
echo "ssh -i ${KEY_PATH} ec2-user@${ip}"
