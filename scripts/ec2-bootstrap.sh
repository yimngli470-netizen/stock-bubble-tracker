#!/bin/bash
# EC2 user-data bootstrap for the Stock Bubble Tracker (Amazon Linux 2023, arm64).
#
# Deployed 2026-08-22 to i-0dc0e88adb8a32d55 (t4g.small, us-east-2c).
#
# Access model — nothing inbound:
#   * management  : SSM Session Manager (agent dials out)
#   * public URL  : Cloudflare tunnel (cloudflared dials out)
#   so the security group (bubble-tracker-sg) has ZERO inbound rules.
#
# GOTCHA that broke the first run: Amazon Linux's `docker` package does NOT
# include the buildx plugin, and current docker-compose refuses to build without
# it ("compose build requires buildx 0.17.0 or later"). buildx must be installed
# explicitly — see below. Keep that step if you rebuild this box.
set -euxo pipefail
exec > >(tee /var/log/bubble-bootstrap.log) 2>&1

dnf -y update
dnf -y install docker git
systemctl enable --now docker

mkdir -p /usr/local/lib/docker/cli-plugins

# compose (arm64)
curl -fsSL https://github.com/docker/compose/releases/latest/download/docker-compose-linux-aarch64 \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose

# buildx (arm64) — NOT shipped by the AL2023 docker package; compose build needs it
BUILDX_URL=$(curl -s https://api.github.com/repos/docker/buildx/releases/latest \
  | grep -o 'https://[^"]*linux-arm64' | head -1)
curl -fsSL "$BUILDX_URL" -o /usr/local/lib/docker/cli-plugins/docker-buildx
chmod +x /usr/local/lib/docker/cli-plugins/docker-buildx

usermod -aG docker ec2-user || true

cd /opt
git clone https://github.com/yimngli470-netizen/stock-bubble-tracker.git bubble
cd /opt/bubble

# The repo is PUBLIC — the secret is generated here and never committed anywhere.
printf 'POSTGRES_PASSWORD=%s\n' "$(openssl rand -hex 24)" > .env
chmod 600 .env

docker compose -f docker-compose.prod.yml up -d --build

cat > /etc/systemd/system/bubble.service <<'EOF'
[Unit]
Description=Stock Bubble Tracker
Requires=docker.service
After=docker.service network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/opt/bubble
ExecStart=/usr/bin/docker compose -f docker-compose.prod.yml up -d
ExecStop=/usr/bin/docker compose -f docker-compose.prod.yml down
TimeoutStartSec=600

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable bubble.service

touch /var/log/bubble-bootstrap.done
