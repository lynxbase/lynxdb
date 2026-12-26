# LynxDB AWS Monitoring Stack (`eu-north-1`)

Production Docker Compose stack, Prometheus EC2 service discovery configuration (`1s` scrape interval), and Linux fleet dashboards for monitoring ephemeral LynxDB benchmark EC2 instances in AWS (`eu-north-1`).

- **Grafana UI**: `https://grafana.lynxdb.org` (exposed through Cloudflare Tunnel; anonymous access disabled)
- **Prometheus**: `127.0.0.1:9090` on the monitoring host only (not exposed to the internet or VPC)
- **Monitoring Host**: `lynxdb-monitoring` (`t4g.medium`, Ubuntu 24.04 `arm64`, 50 GB encrypted `gp3`, IAM profile `lynxdb-monitoring`, Security Group `lynxdb-monitoring`)

## Layout

```text
packaging/grafana/aws/
  compose.yaml                       # Prometheus (127.0.0.1:9090), Grafana (127.0.0.1:3000), cloudflared
  .env.example                       # Environment variables populated from AWS SSM Parameter Store
  prometheus/
    prometheus.yml                   # 1s EC2 service discovery for linux-nodes (:9100) and lynxdb (:3100)
  provisioning/
    datasources/datasources.yaml     # Prometheus (timeInterval: 1s) + LynxDB SQL (Infinity 3.7.1)
    dashboards/dashboards.yaml       # File providers for Infrastructure and LynxDB folders
  dashboards/
    aws-ec2-fleet.json               # EC2 fleet inventory matrix and multi-node comparison
    linux-node-exporter.json         # Per-host CPU per-core, RAM/page-cache, NVMe/EBS await, and TCP metrics
    monitoring-health.json           # Prometheus TSDB disk retention (35 GB cap) and scrape telemetry
  scripts/
    monitoring-userdata.sh           # Cloud-init bootstrap for the monitoring EC2 host
    bench-userdata.sh                # Drop-in user-data bootstrap for benchmark EC2 hosts
```

The stack mounts `../dashboards` (all seven LynxDB dashboards) and `../prometheus/alerts.yml` (18 alerting rules) directly from [packaging/grafana](../README.md).

## Freeze and Resume the Monitoring Server

Stop the monitoring instance when no benchmarks are running so EC2 compute and public IPv4 charges drop to `$0.00` (only the 50 GB `gp3` EBS volume continues billing at `$4.18/month` in `eu-north-1`). All Prometheus TSDB blocks and Grafana settings remain intact on disk.

Freeze (stop):

```bash
aws ec2 stop-instances --region eu-north-1 --instance-ids <monitoring-instance-id>
```

Resume (start before running benchmarks):

```bash
aws ec2 start-instances --region eu-north-1 --instance-ids <monitoring-instance-id>
```

Within ~20 seconds of boot, Docker Compose restarts `prometheus`, `grafana`, and `cloudflared`, and `https://grafana.lynxdb.org` reconnects automatically without any DNS update.

## Auto-Register a Benchmark EC2 Instance

Prometheus polls the EC2 API in `eu-north-1` every `15s` (`ec2_sd_configs`) and scrapes every `running` EC2 instance over its private VPC IP every `1s`:

1. `job="linux-nodes"` scrapes `<private_ip>:9100/metrics` (`node_exporter`).
2. `job="lynxdb"` scrapes `<private_ip>:3100/metrics` (`lynxdb server`).

### Requirements for any benchmark VM

1. **Region and VPC**: Launch in `eu-north-1` inside the same VPC as `lynxdb-monitoring`.
2. **Security Group**: Attach a Security Group (such as `lynxdb-monitored`) that allows inbound `TCP 9100` and `TCP 3100` strictly from the `lynxdb-monitoring` Security Group.
3. **`node_exporter` on `:9100`**: Pass `packaging/grafana/aws/scripts/bench-userdata.sh` as `--user-data` (or paste its `apt-get install -y prometheus-node-exporter` block into an existing `user-data` script).
4. **`lynxdb server` bind address**: Start LynxDB on `0.0.0.0:3100` rather than the `localhost:3100` default so the monitoring server can reach `/metrics` over the private VPC network:

```bash
lynxdb server --addr 0.0.0.0:3100 --data-dir /data/lynxdb
```

### Example: Launch a benchmark VM with AWS CLI

```bash
aws ec2 run-instances \
  --region eu-north-1 \
  --image-id resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id \
  --instance-type m6i.8xlarge \
  --security-group-ids <monitored-sg-id> \
  --user-data file://packaging/grafana/aws/scripts/bench-userdata.sh \
  --metadata-options HttpTokens=required,HttpEndpoint=enabled \
  --instance-initiated-shutdown-behavior terminate \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=lynxdb-jsonbench},{Key=project,Value=lynxdb}]'
```

Within 15 seconds, the host appears in Grafana under `Node` as `lynxdb-jsonbench / m6i.8xlarge / i-xxxxxxxx`.

### Enable on an already-running Ubuntu/Debian VM

```bash
sudo apt-get update -q && sudo apt-get install -y -q prometheus-node-exporter
echo 'ARGS="--web.listen-address=0.0.0.0:9100 --collector.processes --collector.tcpstat"' | sudo tee /etc/default/prometheus-node-exporter
sudo systemctl enable --now prometheus-node-exporter && sudo systemctl restart prometheus-node-exporter
```

### Optional EC2 tags

| Tag | Effect |
|---|---|
| `Name=<label>` | Sets the node prefix in Grafana (`<Name> / <instance_type> / <short_id>`). |
| `monitoring=false` | Excludes the instance from both `linux-nodes` and `lynxdb` scrape jobs. |
| `lynxdb-metrics=false` | Scrapes Linux OS metrics (`:9100`) only and skips probing `:3100`. |

## Admin Access and Updating the Stack

SSH port `22` is not open. Connect with AWS Systems Manager Session Manager:

```bash
aws ssm start-session --region eu-north-1 --target <monitoring-instance-id>
```

Secrets are stored in AWS SSM Parameter Store (`eu-north-1`):

- `/lynxdb/monitoring/grafana-domain`
- `/lynxdb/monitoring/grafana-admin-user`
- `/lynxdb/monitoring/grafana-admin-password` (`SecureString`)
- `/lynxdb/monitoring/cloudflare-tunnel-token` (`SecureString`)

To refresh `.env` from SSM and reload containers on the host:

```bash
sudo /usr/local/bin/lynxdb-monitoring-refresh-env
sudo docker compose -f /opt/lynxdb-monitoring/packaging/grafana/aws/compose.yaml up -d
```
