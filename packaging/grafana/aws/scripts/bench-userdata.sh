#!/usr/bin/env bash
# Bootstraps node_exporter (:9100) on an EC2 benchmark machine so the central
# LynxDB Prometheus instance in eu-north-1 automatically scrapes Linux kernel,
# CPU, memory, NVMe/EBS and network metrics via EC2 service discovery.
set -euo pipefail

install_apt() {
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -q
    apt-get install -y -q prometheus-node-exporter
    cat >/etc/default/prometheus-node-exporter <<'EOF'
ARGS="--web.listen-address=0.0.0.0:9100 --collector.processes --collector.tcpstat"
EOF
    systemctl enable prometheus-node-exporter
    systemctl restart prometheus-node-exporter
}

install_binary() {
    local version="1.9.0"
    local uname_arch
    uname_arch="$(uname -m)"
    local go_arch
    case "$uname_arch" in
        x86_64) go_arch="amd64" ;;
        aarch64 | arm64) go_arch="arm64" ;;
        *)
            echo "unsupported architecture: $uname_arch" >&2
            exit 1
            ;;
    esac

    local tarball="node_exporter-${version}.linux-${go_arch}.tar.gz"
    local base_url="https://github.com/prometheus/node_exporter/releases/download/v${version}"
    local tmpdir
    tmpdir="$(mktemp -d)"
    trap 'rm -rf "$tmpdir"' EXIT

    curl -fsSL -o "${tmpdir}/${tarball}" "${base_url}/${tarball}"
    curl -fsSL -o "${tmpdir}/sha256sums.txt" "${base_url}/sha256sums.txt"
    (
        cd "$tmpdir"
        grep "  ${tarball}\$" sha256sums.txt | sha256sum -c -
        tar -xzf "$tarball"
        install -m 0755 "node_exporter-${version}.linux-${go_arch}/node_exporter" /usr/local/bin/node_exporter
    )

    id -u node_exporter >/dev/null 2>&1 || useradd --system --no-create-home --shell /usr/sbin/nologin node_exporter
    cat >/etc/systemd/system/node_exporter.service <<'EOF'
[Unit]
Description=Prometheus Node Exporter
After=network-online.target
Wants=network-online.target

[Service]
User=node_exporter
Group=node_exporter
Type=simple
ExecStart=/usr/local/bin/node_exporter --web.listen-address=0.0.0.0:9100 --collector.processes --collector.tcpstat
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable --now node_exporter
}

if command -v apt-get >/dev/null 2>&1; then
    install_apt
else
    install_binary
fi
