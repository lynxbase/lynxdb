---
title: Grafana Dashboards
sidebar_label: Grafana Dashboards
description: Deploy the bundled Grafana dashboards and Prometheus alerting rules for LynxDB via Docker Compose, file provisioning, UI import, or Kubernetes.
---

# Grafana Dashboards

The repository ships seven Grafana dashboards, a Prometheus scrape configuration, and 18 alerting rules under `packaging/grafana/`. They cover fleet availability, per-index storage and merges, ingest protocols and WAL, query latency and admission control, memory pools and S3 caches, lake indexers, and live `system.*` tables.

## Quick Start (Docker / OrbStack)

Prerequisites: Docker or OrbStack, and a running LynxDB server reachable on `0.0.0.0:3100` (for example, `lynxdb server --addr 0.0.0.0:3100`).

1. Start Prometheus and Grafana from `packaging/grafana/`:

```bash
cd packaging/grafana
docker compose up -d
```

2. Confirm Prometheus is scraping LynxDB:

```bash
curl -s http://localhost:9090/api/v1/targets | grep -o '"health":"[^"]*"'
```

3. Open Grafana at `http://localhost:3000`. The home dashboard opens on **LynxDB / Fleet & Node Overview** with anonymous admin access enabled for local development (default credentials `admin` / `admin`).

4. Stop the stack when finished:

```bash
docker compose down
```

The default `packaging/grafana/prometheus/prometheus.yml` lists two local targets (`host.docker.internal:3100` and `host.docker.internal:3101`) to demonstrate multi-node filtering. Remove the `:3101` entry if you run a single node.

## Import Into an Existing Grafana

Every file in `packaging/grafana/dashboards/*.json` is a standard Grafana dashboard JSON model (`schemaVersion: 39`) that uses `${datasource}` and `${sql_datasource}` template variables so it works with any datasource name.

### UI Import

1. Open **Dashboards -> New -> Import** in Grafana.
2. Upload one or more JSON files from `packaging/grafana/dashboards/`.
3. Select your Prometheus datasource when prompted.

### File Provisioning

Mount the dashboards directory and provisioning file into your Grafana container or host:

```yaml
# /etc/grafana/provisioning/dashboards/lynxdb.yaml
apiVersion: 1

providers:
  - name: LynxDB
    orgId: 1
    folder: LynxDB
    folderUid: lynxdb
    type: file
    editable: true
    updateIntervalSeconds: 30
    options:
      path: /var/lib/grafana/dashboards/lynxdb
```

Copy `packaging/grafana/dashboards/*.json` into `/var/lib/grafana/dashboards/lynxdb` and reload Grafana provisioning (`POST /api/admin/provisioning/dashboards/reload` or restart Grafana).

### Kubernetes (`kube-prometheus-stack`)

Load the JSON files into a ConfigMap picked up by the Grafana sidecar:

```bash
kubectl -n monitoring create configmap lynxdb-grafana-dashboards \
  --from-file=packaging/grafana/dashboards/
kubectl -n monitoring label configmap lynxdb-grafana-dashboards grafana_dashboard=1
```

Pair this with the `ServiceMonitor` in [Monitoring](./monitoring.md#scrape-configuration) and load the rules from `packaging/grafana/prometheus/alerts.yml` into a `PrometheusRule` manifest.

## System Tables SQL Datasource

Five dashboards use only Prometheus. Two dashboards (**System Tables & Internal Logs** and the live worker tables at the bottom of **Lake & Event-Driven Indexers**) query LynxDB's built-in `system.*` tables over HTTP (`POST /ch?default_format=JSON`) using the `yesoreyeram-infinity-datasource` plugin.

1. Install plugin version `3.7.1`:

```bash
grafana cli plugins install yesoreyeram-infinity-datasource 3.7.1
```

Or via Docker environment variable:

```text
GF_INSTALL_PLUGINS=yesoreyeram-infinity-datasource 3.7.1
```

Pin `3.7.1` rather than `4.x`; `4.x` bundles an AMD import for `react/jsx-runtime` that fails to load in Grafana's SystemJS plugin loader.

2. Add a datasource of type `yesoreyeram-infinity-datasource` (named `LynxDB SQL` in `packaging/grafana/provisioning/datasources/datasources.yaml`) and list your LynxDB base URLs under `allowedHosts`.

3. If `--auth` is enabled on LynxDB, create a key with `admin` scope (required for `system.part_log`, `system.ingest_log`, `system.error_log`, and `system.memory`) or `query` scope (`system.query_log`, `system.tables`, `system.parts`, `system.processes`, `system.build_info`) and attach it as a custom header on the Infinity datasource:

```yaml
jsonData:
  customHealthCheckEnabled: false
  allowedHosts:
    - https://lynxdb-0.internal:3100
  httpHeaderName1: Authorization
secureJsonData:
  httpHeaderValue1: Bearer <your-api-key>
```

4. Update the `SQL Node` (`$node`) custom variable in the dashboard settings to list your LynxDB node URLs (for example, `node-1 : https://lynxdb-0.internal:3100, node-2 : https://lynxdb-1.internal:3100`).

## Multi-Node and Authenticated Scraping

All Prometheus panels filter by `job=~"$job"` and `instance=~"$instance"` and aggregate histogram quantiles across nodes with `sum by (le)`.

- **Adding nodes**: Add each node under `scrape_configs` in `prometheus.yml` or use service discovery (`kubernetes_sd_configs`, `ec2_sd_configs`).
- **Authentication**: Anonymous scrapes of `/metrics` include server-wide series only. To populate per-index panels (`lynxdb_storage_*`, `lynxdb_ingest_index_*`), create a read-only key and reference it in Prometheus:

```bash
lynxdb auth create --name prometheus --scope query --expires 365d
```

```yaml
scrape_configs:
  - job_name: lynxdb
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/lynxdb.key
    static_configs:
      - targets: ['lynxdb-0:3100', 'lynxdb-1:3100']
```

- **Alerting rules**: Add `packaging/grafana/prometheus/alerts.yml` to `rule_files` in `prometheus.yml`. The file defines 18 rules across five groups (`lynxdb_health`, `lynxdb_storage_and_merges`, `lynxdb_ingest_and_wal`, `lynxdb_query_and_memory`, `lynxdb_lake`).

## Included Dashboards

All dashboards share a top navigation bar (tag `lynxdb`) that preserves the selected time range and template variables when switching views.

| Dashboard | File | Datasource | What to watch |
|---|---|---|---|
| **Fleet & Node Overview** | `lynxdb-overview.json` | Prometheus | Nodes up, `lynxdb_health_reason`, node inventory matrix, HTTP RED, CPU/RSS/disk, top indexes |
| **Storage, Indexes & Merges** | `lynxdb-storage-merges.json` | Prometheus | Per-index matrix, parts sawtooth, merge runs backlog (`>= 64`), flush/merge p99, compaction I/O, tiers, retention, backups |
| **Ingest, Protocols & WAL** | `lynxdb-ingest-wal.json` | Prometheus | Throughput and latency by protocol (`native`, `bulk`, `hec`, `otlp`, `syslog`), ingest buffer pressure, `_rest` spill, WAL group commits |
| **Query Engine & Admission** | `lynxdb-query-engine.json` | Prometheus | `events` vs `aggregate` latency and heatmap, timeouts, 4xx rejections, queue wait, per-key active slots, result cache hit ratio |
| **Memory, Spill, Caches & S3** | `lynxdb-memory-cache-s3.json` | Prometheus | `RootPool` (`ingest`, `merge`, `cache`, `query`), Go heap/GC/goroutines, disk spill, L1 RAM and L2 NVMe caches, S3 AIMD/retries/hedges |
| **Lake & Event-Driven Indexers** | `lynxdb-lake.json` | Prometheus + SQL | Worker states, Kafka/SQS lag, event outcomes, `.lxidx` sidecar overhead, LXSM manifest flush latency, `system.lake_indexers` |
| **System Tables & Internal Logs** | `lynxdb-system-tables.json` | LynxDB SQL | Live `system.build_info`, `disks`, `processes`, `system_tables`, `memory`, `tables`, `parts`, `query_log`, `part_log`, `ingest_log`, `error_log` |

Panels for optional subsystems (L1/L2 NVMe cache, S3 object store, syslog receiver, lake indexers) display `No data` until those features are enabled in `lynxdb.yaml`.

## Next Steps

- [Monitoring](./monitoring.md) -- full Prometheus metric reference, health endpoints, and request logs
- [Performance Tuning](./performance-tuning.md) -- act on latency, merge backlog, and memory pool signals
- [Troubleshooting](./troubleshooting.md) -- diagnose active `lynxdb_health_reason` alerts
