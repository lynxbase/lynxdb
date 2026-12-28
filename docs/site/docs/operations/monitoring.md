---
title: Monitoring
description: Monitor LynxDB health and performance -- health, status and stats endpoints, the status command, Prometheus metrics, request logs and query profiles.
---

# Monitoring LynxDB

LynxDB reports its health and load through REST endpoints, a Prometheus `/metrics` endpoint, its request log and CLI commands. This page lists what each one shows and what to watch.

## Health Check

`GET /health` is meant for load balancers and container orchestrators. It needs no API key:

```bash
curl http://localhost:3100/health
```

```json
{"data":{"status":"healthy","reasons":[],"version":"dev"}}
```

The HTTP code stays `200 OK` while the server accepts requests. For a check that also fails on `degraded` or `unhealthy`, run [`lynxdb health`](../cli/status.md#health).

```bash
lynxdb health --quiet --timeout 3s || echo "LynxDB health check failed"
```

For routing traffic, check [`GET /ready`](../api/server.md#get-ready) or run `lynxdb health --ready`. A `503` response lists the reasons to take the server out of rotation. Keep the liveness probe on `/health` so a storage problem does not cause a restart loop.

## Server Status

`GET /api/v1/status` sums up the server:

```bash
curl -s http://localhost:3100/api/v1/status
```

```json
{
  "data": {
    "events": {"total": 60},
    "health": "healthy",
    "reasons": [],
    "queries": {"active": 0},
    "retention": {"oldest_event": "2026-02-10T08:12:03Z"},
    "storage": {"used_bytes": 6803},
    "uptime_seconds": 8,
    "version": "dev"
  }
}
```

| Field | Meaning |
|-------|---------|
| `events.total` | Events held by all indexes |
| `storage.used_bytes` | Bytes of the part files of all indexes |
| `queries.active` | Admitted queries, including streams and jobs still stopping |
| `retention.policy` | The `retention` setting, such as `168h0m0s`; absent when retention is `0` |
| `retention.oldest_event` | Time of the oldest event held |

`GET /api/v1/stats` breaks the same numbers down by index and counts the query jobs the server keeps:

```bash
curl -s http://localhost:3100/api/v1/stats
```

```json
{
  "data": {
    "index_count": 2,
    "indexes": [
      {"name": "main", "events": 26, "bytes": 3978, "parts": 1,
       "first_event": "2026-02-10T08:12:03.045Z", "last_event": "2026-02-10T10:45:00.5Z"},
      {"name": "nginx", "events": 34, "bytes": 2825, "parts": 1,
       "first_event": "2026-11-17T15:43:19.088137Z", "last_event": "2026-11-17T15:43:19.088137Z"}
    ],
    "jobs": {"canceling": 0, "canceled": 0, "done": 0, "error": 0, "running": 0},
    "newest_event": "2026-11-17T15:43:19Z",
    "oldest_event": "2026-02-10T08:12:03Z",
    "part_count": 2,
    "storage_bytes": 6803,
    "total_events": 60,
    "uptime_seconds": 8
  }
}
```

Both endpoints sync the database before they answer, so they count every event ingested before the request.

`parts` is the number of immutable part files an index holds. The store merges parts in the background, so the count rises with ingest and falls again as merges finish. A count that only grows means merges cannot keep up with ingest.

The CLI shows the same information:

```bash
lynxdb status
```

```text
  LynxDB dev — uptime 0m — healthy

  Storage  6.6 KB
  Events   60 total
  Parts    2
  Indexes  2
  Indexes        main (43%), nginx (57%)
  Oldest         2026-02-10T08:12:03Z
  Newest         2026-11-17T15:43:19Z
```

```bash
lynxdb status --format json   # the fields of /api/v1/stats
lynxdb indexes                # events, bytes, parts, retention and time range per index
```

## Prometheus Metrics

Scrape `GET /metrics` for server metrics, including the Go runtime and process series. When authentication is off, the response also includes index names. When authentication is on, supply a [scrape key](#scrape-configuration) with `query` or `admin` scope to include index names. A request without a key still returns server metrics. An invalid key returns `401`, and an ingest-only key returns `403`. For prebuilt Grafana dashboards and Prometheus alert rules, see [Grafana Dashboards](./grafana.md).

### HTTP requests

Use `sum by (route, status) (rate(lynxdb_http_requests_total{status=~"429|5.."}[5m]))` to see which routes are refusing requests or returning server errors.

| Metric | Labels | Description |
|---|---|---|
| `lynxdb_http_requests_total` | `route`, `method`, `status` | Completed requests, including early rejections |
| `lynxdb_http_request_duration_seconds` | `route` | Time to serve the request, including streaming the response (histogram) |
| `lynxdb_http_requests_in_flight` | | Requests currently being served, including the scrape itself |

The API and OTLP HTTP listeners report route patterns such as `/api/v1/query/jobs/{id}` and `/{index}/_bulk`. Unknown routes use `unmatched` and nonstandard methods use `OTHER`. The counters include `/health`, `/ready` and `/metrics`. Each scrape sees the count of earlier completed scrapes.

### Storage and retention

Use `count by (version) (lynxdb_build_info)` to check the versions running across servers. Each server reports a value of 1. A local build, for example, reports `lynxdb_build_info{version="dev"} 1`.

| Metric | What it measures |
|---|---|
| `lynxdb_storage_free_bytes` | Bytes available to the server on the index volume at scrape time, or `NaN` if the filesystem check fails |
| `lynxdb_storage_pending_write_bytes` | Input bytes of accepted events awaiting a committed flush across all indexes, including retries |
| `lynxdb_storage_flush_duration_seconds` | Time to write and commit a nonempty flush (histogram) |
| `lynxdb_storage_merge_duration_seconds` | Time to merge sorted runs and commit their replacement (histogram) |
| `lynxdb_storage_merge_input_bytes_total` | Bytes of parts replaced by merges |
| `lynxdb_storage_merge_output_bytes_total` | Bytes of parts produced by merges |
| `lynxdb_retention_passes_total` | Completed passes, including failed passes |
| `lynxdb_retention_passes_failed_total` | Passes that failed on one or more indexes |
| `lynxdb_retention_last_pass_timestamp_seconds` | Unix time when the last pass finished, or 0 before the first completion |
| `lynxdb_retention_events_removed_total` | Events removed by age or size limits |
| `lynxdb_retention_partitions_removed_total` | Partitions removed by age or size limits |
| `lynxdb_retention_bytes_removed_total` | Committed part bytes removed by age or size limits |
| `lynxdb_retention_size_events_total` | Events removed by index and server size limits |
| `lynxdb_retention_size_bytes_total` | Committed part bytes removed by index and server size limits |

### Memory pools

The server anchors subsystem memory pools to `GOMEMLIMIT` when set, or to 85% of host or cgroup v2 `memory.max` RAM otherwise. Each per-pool series carries `pool="ingest|merge|cache|query"`.

| Metric | Labels | Description |
|---|---|---|
| `lynxdb_memory_effective_limit_bytes` | | Effective process memory ceiling in bytes |
| `lynxdb_memory_pool_limit_bytes` | `pool` | Configured byte limit of the pool |
| `lynxdb_memory_pool_used_bytes` | `pool` | Bytes currently reserved in the pool |
| `lynxdb_memory_pool_peak_bytes` | `pool` | Peak bytes reserved in the pool since startup |
| `lynxdb_cache_evicted_for_query_bytes_total` | | L1 cache bytes evicted on demand to satisfy query memory pressure |
| `lynxdb_merge_workers_active` | | Background merge workers currently holding a server-wide worker permit |
| `lynxdb_merge_runs_backlog` | | Committed runs due across open indexes, including inputs of active jobs until commit |
| `lynxdb_query_workers_cap` | | Current effective per-query scan worker ceiling |
| `lynxdb_spill_disk_used_bytes` | | Disk bytes currently reserved by out-of-core spill scratch files |
| `lynxdb_spill_disk_limit_bytes` | | Effective disk byte quota for out-of-core spill scratch files |

One [merge job](../configuration/storage.md#merge-scheduling) can use several workers. A zero value of `lynxdb_storage_runs_to_merge` can mean that active jobs have claimed all remaining work. Check that `lynxdb_storage_merges_running` is also zero before treating the backlog as drained.

The histograms count only successful commits. For example, `rate(lynxdb_storage_merge_duration_seconds_count[5m])` gives merges per second, including explicit compaction. Merge bytes measure part sizes on disk. A retention pass runs at startup and once a minute. If one index fails, the removal counters still include partitions successfully removed from other indexes.

### Per-index metrics

A scrape includes up to 100 indexes ranked by committed bytes, breaking ties by index name in ascending order. `lynxdb_storage_indexes_omitted` counts the indexes left out. The selection can change between scrapes. Use the server counters above for totals across all indexes.

Each series below carries an `index` label. Dropping an index removes its series. Recreating it starts its counters at zero.

| Metric | What it measures |
|---|---|
| `lynxdb_ingest_index_events_total` | Events accepted into this index |
| `lynxdb_ingest_index_bytes_total` | [Ingest bytes](#ingest) submitted to this index |
| `lynxdb_ingest_index_refused_total` | Refused events attributed to this index |
| `lynxdb_storage_events` | Events visible to queries, including buffered events |
| `lynxdb_storage_bytes` | Bytes in committed parts |
| `lynxdb_storage_parts` | Committed parts |
| `lynxdb_storage_merges_running` | Merges in progress |
| `lynxdb_storage_runs_to_merge` | Runs due for merge, excluding inputs already being merged |
| `lynxdb_storage_buffered_bytes` | Input bytes of accepted events waiting for a committed flush, excluding line separators |
| `lynxdb_retention_index_events_removed_total` | Events removed by retention |
| `lynxdb_retention_index_partitions_removed_total` | Partitions removed by retention |
| `lynxdb_retention_index_bytes_removed_total` | Committed part bytes removed by retention |

### Health reasons

Use the PromQL expression `lynxdb_health_reason == 1` to alert on each active problem. The server samples the gauge at scrape time. Each reason returns to 0 when it clears.

| `reason` | When it is active |
|---|---|
| `low_disk_space` | Ingest is paused because free space fell below [`storage.min_free_space`](../configuration/storage.md#free-disk-space) or a write exhausted the volume or quota. |
| `disk_space_unknown` | The server cannot check available space on the volume. |
| `index_unavailable` | Startup set an index aside. Check the server log for the index name, restore the files and restart. |
| `write_failed` | A flush awaits a successful retry, a storage error prevented index creation, or the manifest cannot accept changes. A successful index creation clears the creation error. A failed manifest that cannot roll back requires a restart after repair. |
| `retention_failed` | The last retention pass failed on at least one index. The server retries every minute. |
| `merge_backlog` | An index has at least 64 runs due for merging, the threshold at which merges stop yielding to ingest. |

### Ingest

Compare `rate(lynxdb_ingest_protocol_events_total[5m])` across `native` (NDJSON, raw or Parquet), `bulk` (Elasticsearch bulk and single documents), `hec`, `otlp` (HTTP and gRPC) and `syslog`. [Index counters](#per-index-metrics) use the destination index. For example, HEC writes to `main` even when its payload names a Splunk index.

Protocol and index byte counters measure NDJSON submitted to the database, including line separators and refused rows, plus the size of successfully loaded Parquet files. Receivers convert events to NDJSON before counting bytes. Bulk action lines are excluded.

Refusal counters include invalid records, expired events and events the database could not accept. Requests rejected before the server can count events appear in HTTP metrics. Refusals alone never create an index. Use protocol totals to include events with no live destination index.

| Metric | Labels | Description |
|--------|--------|-------------|
| `lynxdb_ingest_protocol_events_total` | `protocol` | Events accepted by the database |
| `lynxdb_ingest_protocol_bytes_total` | `protocol` | Input bytes by protocol |
| `lynxdb_ingest_protocol_refused_total` | `protocol` | Events refused by a receiver or the database |
| `lynxdb_ingest_request_duration_seconds` | `protocol` | HTTP request time, gRPC log export handler time or syslog batch processing time (histogram) |
| `lynxdb_ingest_events_total` | | Events reported by successful ingest batches, including expired events in bulk and receiver batches |
| `lynxdb_ingest_events_expired_total` | | Events refused for being older than the retention |
| `lynxdb_ingest_batches_total` | | Batches ingested |
| `lynxdb_ingest_bytes_total` | | NDJSON bytes taken by `/api/v1/ingest`, `/api/v1/ingest/raw` and the bulk routes |
| `lynxdb_ingest_errors_total` | | Batches the database refused |
| `lynxdb_ingest_buffer_used_bytes` | | Bytes currently reserved by buffered, unwritten, in-flight, and spare ingest buffers across all indexes |
| `lynxdb_ingest_buffer_limit_bytes` | | Configured or auto-sized shared ingest buffer memory ceiling in bytes |
| `lynxdb_ingest_buffer_wait_seconds` | | Time spent waiting for shared ingest buffer headroom (histogram) |
| `lynxdb_ingest_rejected_total` | `reason` | Ingest requests rejected by memory governance (`buffer_full`) |
| `lynxdb_ingest_dropped_records_total` | `source`, `reason` | Records dropped by a receiver |
| `lynxdb_ingest_decompression_rejected_total` | `stage`, `encoding` | Requests refused with `413` by `ingest.max_body_size` or `ingest.limits.*` |
| `lynxdb_ingest_listener_up` | `listener` | `1` while the `es`, `otlp_http` or `otlp_grpc` listener is bound |
| `lynxdb_ingest_es_bulk_requests_total` | `result` | Elasticsearch bulk requests |
| `lynxdb_ingest_es_bulk_items_total` | `action`, `result` | Elasticsearch bulk items |
| `lynxdb_ingest_es_bulk_duration_seconds` | | Time per bulk request (histogram) |
| `lynxdb_ingest_es_handshake_total` | `kind` | Elasticsearch handshake and setup probes |
| `lynxdb_ingest_otlp_requests_total` | `signal`, `encoding`, `result` | OTLP requests |
| `lynxdb_ingest_otlp_records_total` | `signal`, `result` | OTLP log records |
| `lynxdb_ingest_otlp_request_bytes` | | Decompressed OTLP/HTTP body sizes (histogram) |
| `lynxdb_syslog_messages_received_total` | `transport`, `dialect` | Syslog messages, when syslog is on |
| `lynxdb_syslog_messages_dropped_total` | `transport`, `reason` | Dropped syslog messages |
| `lynxdb_syslog_parse_errors_total` | `dialect` | Syslog messages that did not parse |
| `lynxdb_syslog_active_connections` | | Open TCP syslog connections |

### Queries

Use `sum by (reason) (increase(lynxdb_query_rejections_total[5m]))` to separate query concurrency refusals (`TOO_MANY_REQUESTS`) from per-IP rate limits (`RATE_LIMITED`) and invalid queries such as `SYNTAX_ERROR`. Rejections count the final 4xx response from query, stream and explain requests. Polling a job does not count as another query.

| Metric | Labels | Description |
|--------|--------|-------------|
| `lynxdb_queries_running` | | Admitted queries, including background jobs and streams |
| `lynxdb_query_rejections_total` | `reason` | Query requests rejected with a 4xx response |
| `lynxdb_query_duration_seconds` | `result_type` (`events`, `aggregate`) | Query duration (histogram) |
| `lynxdb_query_errors_total` | `type` | Failed queries by error code, including `QUERY_TIMEOUT` and `QUERY_INTERNAL_ERROR` |
| `lynxdb_panics_recovered_total` | | Panics recovered across the server since process start. Several workers can panic in one failed query. |

### What to Watch

- The rate of `lynxdb_ingest_events_total`: a drop points at shippers or the network.
- `lynxdb_ingest_errors_total` and `lynxdb_ingest_dropped_records_total`: any sustained increase.
- `lynxdb_ingest_listener_up` at `0` for a listener you configured.
- The p99 of `lynxdb_query_duration_seconds`.
- `rate(lynxdb_query_errors_total{type="QUERY_TIMEOUT"}[5m])` counts execution timeouts per second, including background jobs, streams, analyzed plans and internal queries. Disconnects and job promotions do not count as timeouts.
- `lynxdb_query_errors_total` by `type`: queries that compiled but failed while they ran.
- `status=429` in the [request log](#request-log): queries refused because `query.max_concurrent` queries were running.

### Scrape Configuration

For per-index metrics with authentication on, put the query key in a file readable by Prometheus and add the `authorization` block below. Omit the block for anonymous scrapes.

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'lynxdb'
    scrape_interval: 30s
    metrics_path: '/metrics'
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/lynxdb.key
    static_configs:
      - targets: ['lynxdb:3100']
```

Kubernetes `ServiceMonitor`:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: lynxdb
  namespace: lynxdb
spec:
  selector:
    matchLabels:
      app: lynxdb
  endpoints:
    - port: http
      path: /metrics
      interval: 30s
```

## Request Log

The server logs every HTTP request except `/health` and `/ready` at `INFO` to stdout, with its method, path, status, `duration_ms`, remote address, request ID and, for queries, the `query_id`:

```text
time=2026-11-17T16:49:30.931+01:00 level=INFO msg="http request" method=POST path=/api/v1/query status=200 duration_ms=18 remote=127.0.0.1:60671 query_id=qry_0df6d3917e47b479 request_id=18e8dfd823b-0002
```

The `query_id` is the same one that query responses carry in `meta.query_id` and the `X-Query-ID` header.

## Query Profiling

`--analyze` adds a profile to a query's output:

```bash
lynxdb query 'source=main level=ERROR | stats count() by service' --analyze
```

```text
  ══════ Query Profile ══════

  Phase Breakdown:
    exec            207µs    12%   ████████████████████
                 ──────────
    total             1ms
```

`exec` is the time the server spent running the query; `total` includes the round trip. `lynxdb explain` prints the plan the server runs, with the columns each scan reads; see [Performance Tuning](/docs/operations/performance-tuning#query-shape).

## Monitoring Checklist

For production deployments, monitor at least:

- [ ] `/health`: uptime
- [ ] The rate of `lynxdb_ingest_events_total`: shipper failures
- [ ] Disk use of the data directory, and `storage_bytes` in `/api/v1/stats`: capacity
- [ ] The p99 of `lynxdb_query_duration_seconds`: latency
- [ ] `queries.active` in `/api/v1/status` against `query.max_concurrent`: concurrency
- [ ] `part_count` in `/api/v1/stats`: merges keeping up with ingest

## Next Steps

- [Grafana Dashboards](/docs/operations/grafana) -- deploy the bundled Grafana dashboards and Prometheus alerts
- [Performance Tuning](/docs/operations/performance-tuning) -- act on what the metrics show
- [Troubleshooting](/docs/operations/troubleshooting) -- diagnose common issues
- [Retention Policies](/docs/operations/retention) -- manage data lifecycle
- [Query Settings](/docs/configuration/query) -- tune concurrency and timeouts
