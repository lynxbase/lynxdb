#!/usr/bin/env bash
# Cloud-init bootstrap for the LynxDB AWS monitoring EC2 host (Ubuntu 24.04).
# Installs Docker, Compose, AWS CLI, and host node_exporter, pulls the stack
# secrets from AWS SSM Parameter Store, and starts Prometheus, Grafana, and
# cloudflared under /opt/lynxdb-monitoring/packaging/grafana/aws.
set -euo pipefail

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q \
    ca-certificates \
    curl \
    git \
    jq \
    prometheus-node-exporter \
    unzip

cat >/etc/default/prometheus-node-exporter <<'EOF'
ARGS="--web.listen-address=0.0.0.0:9100 --collector.processes --collector.tcpstat"
EOF
systemctl enable prometheus-node-exporter
systemctl restart prometheus-node-exporter

if ! command -v docker >/dev/null 2>&1; then
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
    chmod a+r /etc/apt/keyrings/docker.asc
    # shellcheck disable=SC1091
    . /etc/os-release
    arch="$(dpkg --print-architecture)"
    echo "deb [arch=${arch} signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
        >/etc/apt/sources.list.d/docker.list
    apt-get update -q
    apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
    systemctl enable --now docker
fi

if ! command -v aws >/dev/null 2>&1; then
    uname_arch="$(uname -m)"
    tmpdir="$(mktemp -d)"
    curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-${uname_arch}.zip" -o "${tmpdir}/awscliv2.zip"
    unzip -q "${tmpdir}/awscliv2.zip" -d "${tmpdir}"
    "${tmpdir}/aws/install"
    rm -rf "${tmpdir}"
fi

install -d -m 0755 /opt/lynxdb-monitoring/packaging/grafana/prometheus
install -d -m 0755 /opt/lynxdb-monitoring/packaging/grafana/dashboards
install -d -m 0755 /opt/lynxdb-monitoring/packaging/grafana/aws

cat >/usr/local/bin/lynxdb-monitoring-refresh-env <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
region="${AWS_REGION:-eu-north-1}"
domain="$(aws ssm get-parameter --region "$region" --name /lynxdb/monitoring/grafana-domain --query 'Parameter.Value' --output text)"
user="$(aws ssm get-parameter --region "$region" --name /lynxdb/monitoring/grafana-admin-user --query 'Parameter.Value' --output text)"
pass="$(aws ssm get-parameter --region "$region" --with-decryption --name /lynxdb/monitoring/grafana-admin-password --query 'Parameter.Value' --output text)"
token="$(aws ssm get-parameter --region "$region" --with-decryption --name /lynxdb/monitoring/cloudflare-tunnel-token --query 'Parameter.Value' --output text)"

umask 077
cat >/opt/lynxdb-monitoring/packaging/grafana/aws/.env <<ENV
GRAFANA_DOMAIN=${domain}
GRAFANA_ADMIN_USER=${user}
GRAFANA_ADMIN_PASSWORD=${pass}
CLOUDFLARE_TUNNEL_TOKEN=${token}
ENV
EOF
chmod 0755 /usr/local/bin/lynxdb-monitoring-refresh-env

touch /var/lib/lynxdb-monitoring-host-ready
