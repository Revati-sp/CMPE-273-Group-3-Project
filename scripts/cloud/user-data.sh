#!/bin/bash
# First boot of the demo machine. Installs Docker and a little swap so image
# builds do not get killed when RAM spikes.
set -euxo pipefail
fallocate -l 8G /swapfile
chmod 600 /swapfile
mkswap /swapfile
swapon /swapfile
grep -q /swapfile /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
dnf install -y docker
systemctl enable --now docker
mkdir -p /usr/local/lib/docker/cli-plugins /usr/libexec/docker/cli-plugins
curl -fsSL -o /usr/local/lib/docker/cli-plugins/docker-compose \
  https://github.com/docker/compose/releases/download/v2.32.4/docker-compose-linux-x86_64
chmod 755 /usr/local/lib/docker/cli-plugins/docker-compose
cp /usr/local/lib/docker/cli-plugins/docker-compose /usr/libexec/docker/cli-plugins/docker-compose
usermod -aG docker ec2-user
install -d -o ec2-user -g ec2-user /opt/engagehub
touch /var/lib/engagehub-cloud-ready
