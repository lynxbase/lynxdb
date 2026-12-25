# LynxDB Grafana Monitoring Stack

Grafana dashboards, Prometheus scrape and alerting configuration, and a local Docker Compose stack for monitoring single-node and multi-node LynxDB deployments.

## Layout

```text
packaging/grafana/
  compose.yaml                       # Local Prometheus + Grafana stack (OrbStack / Docker)
  prometheus/
    prometheus.yml                   # Scrape configuration with multi-node instance relabeling
    alerts.yml                       # SRE Prometheus alerting rules
  provisioning/
    dashboards/dashboards.yaml       # Grafana file provider for the LynxDB folder
    datasources/datasources.yaml     # Prometheus + LynxDB SQL (Infinity) datasources
  dashboards/
    lynxdb-overview.json             # Fleet & node health, RED signals, USE resources, top indexes
    lynxdb-storage-merges.json       # Per-index storage, parts, flushes, merges, tiering, retention, backups
    lynxdb-ingest-wal.json           # Protocols (native/bulk/hec/otlp/syslog), buffers, _rest spill, WAL
    lynxdb-query-engine.json         # Query latency, admission queue, per-key concurrency, result cache
    lynxdb-memory-cache-s3.json      # Memory pools, Go runtime, disk spill, L1/NVMe caches, S3 AIMD
    lynxdb-lake.json                 # Managed lake indexers, queue lag, sidecars, LXSM manifests
    lynxdb-system-tables.json        # Live SQL introspection of system.* tables and internal logs
```

## Dashboards

All dashboards share cross-dashboard navigation links at the top and preserve time range and node/index variables when switching views.

| Dashboard | Datasource | Focus |
|---|---|---|
| **Fleet & Node Overview** | Prometheus | Nodes up, `lynxdb_health_reason`, fleet inventory table, HTTP RED metrics, CPU/RSS/disk, top indexes |
| **Storage, Indexes & Merges** | Prometheus | Per-index matrix, parts count, runs backlog (`>= 64` threshold), flush/merge p99, compaction I/O, tiers, retention, backups |
| **Ingest, Protocols & WAL** | Prometheus | Throughput and latency across `native`, `bulk`, `hec`, `otlp`, `syslog`; buffer backpressure; `_rest` spill; WAL group commits |
| **Query Engine & Admission** | Prometheus | Events vs aggregate latency & heatmap, errors/timeouts, 4xx rejections, queue wait, per-key fair scheduling, result cache |
| **Memory, Spill, Caches & S3** | Prometheus | RootPool (`ingest`/`merge`/`cache`/`query`), Go heap/GC/goroutines, disk spill, L1 RAM & L2 NVMe caches, S3 AIMD/retries/hedges |
| **Lake & Event-Driven Indexers** | Prometheus + SQL | Worker states, Kafka/SQS lag, event outcomes, sidecar overhead ratio, LXSM manifest flush latency, `system.lake_indexers` |
| **System Tables & Internal Logs** | LynxDB SQL | Live SQL tables via `/ch?default_format=JSON`: `system.build_info`, `disks`, `processes`, `tables`, `parts`, `query_log`, `part_log`, `ingest_log`, `error_log`, `memory` |

## Run Locally (OrbStack / Docker)

Prerequisites: one or more local `lynxdb server` instances listening on `0.0.0.0:3100` (and optionally `0.0.0.0:3101`), plus Docker or OrbStack.

```bash
cd packaging/grafana
docker compose up -d
```

Open:
- Grafana: `http://localhost:3000` (anonymous admin enabled for local dev; default login `admin` / `admin`)
- Prometheus: `http://localhost:9090` (targets at `/targets`, alert rules at `/alerts`)

Stop the local stack:

```bash
docker compose down
```

## Import Into an Existing Grafana

Every file under `dashboards/*.json` is a standard Grafana Dashboard JSON model (`schemaVersion: 39`) using datasource template variables (`${datasource}` and `${sql_datasource}`):

1. In Grafana, open **Dashboards -> Import** and upload any JSON file from `packaging/grafana/dashboards/`, or mount the directory with `provisioning/dashboards/dashboards.yaml`.
2. Select your Prometheus datasource when prompted.
3. For `lynxdb-system-tables.json` and the SQL section of `lynxdb-lake.json`, install `yesoreyeram-infinity-datasource` version `3.7.1` (`grafana cli plugins install yesoreyeram-infinity-datasource 3.7.1`), add your LynxDB host URLs to `allowedHosts`, and set the `SQL Node` (`$node`) variable to your LynxDB server base URLs.

For Kubernetes (`kube-prometheus-stack`), authenticated SQL headers, and full setup instructions, see [docs/site/docs/operations/grafana.md](../../docs/site/docs/operations/grafana.md).

## Multi-Node and Authenticated Deployments

- **Multi-node scraping**: Add every LynxDB target under `scrape_configs` (or use Kubernetes `ServiceMonitor` / `kubernetes_sd_configs`). All Prometheus panels filter by `job=~"$job"` and `instance=~"$instance"` and aggregate safely across nodes.
- **Authentication**: When `--auth` is enabled on LynxDB, `/metrics` serves server-wide metrics anonymously and includes per-index metrics (`lynxdb_storage_*`, `lynxdb_ingest_index_*`) when Prometheus sends a `query` or `admin` Bearer token via `authorization.credentials_file`.
- **Alerting**: Load `prometheus/alerts.yml` in Prometheus or convert the rules into a `PrometheusRule` CRD for Alertmanager.
