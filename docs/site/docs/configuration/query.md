---
title: Query Settings
description: Concurrency, the synchronous wait, result limits and job lifetime of LynxDB queries.
---

# Query Settings

Set `query.timeout` to stop long-running queries. The default of `5m` gives the server a minute to report a timeout before the CLI's default `6m` wait expires. The timer starts when the database admits a query and includes its subqueries. Background jobs keep their original deadline.

| Key | Env var | Default | Description |
|-----|---------|---------|-------------|
| `query.max_concurrent` | `LYNXDB_QUERY_MAX_CONCURRENT` | `32` | Queries running at once. Excess queries wait in the admission queue when `max_queued` and `queue_timeout` are positive, or fail with `429 TOO_MANY_REQUESTS`. Minimum `1`. Needs a restart. |
| `query.max_concurrent_per_key` | `LYNXDB_QUERY_MAX_CONCURRENT_PER_KEY` | `0` | Default per-key concurrent query soft cap. `0` uses `max(4, max_concurrent/2)` when auth is enabled, uncapped otherwise. Needs a restart. |
| `query.max_workers` | `LYNXDB_QUERY_MAX_WORKERS` | `0` | Per-query scan worker cap. `0` uses all `GOMAXPROCS` when idle and dynamically caps to `max(1, 3*GOMAXPROCS/4)` under active ingest or recent flush pressure. Reloadable. |
| `query.max_queued` | `LYNXDB_QUERY_MAX_QUEUED` | `128` | Maximum queries waiting in the admission queue for a slot or memory headroom. `0` rejects immediately. Needs a restart. |
| `query.queue_timeout` | `LYNXDB_QUERY_QUEUE_TIMEOUT` | `10s` | Maximum time a query waits in the admission queue before returning `429 TOO_MANY_REQUESTS` with `Retry-After`. `0` rejects immediately. Needs a restart. |
| `query.timeout` | `LYNXDB_QUERY_TIMEOUT` | `5m` | Maximum execution time. `0` disables the server limit. Negative values are invalid. Reloads apply to new queries. |
| `query.sync_timeout` | `LYNXDB_QUERY_SYNC_TIMEOUT` | `30s` | How long `POST /api/v1/query` without `wait` waits for the result. A query still running then is answered with its job handle (`202`, `{"data":{"type":"job","job_id":"qry_...","status":"running",...}}`) and keeps running. Minimum `1s`. Reloadable. |
| `query.job_ttl` | `LYNXDB_QUERY_JOB_TTL` | `5m` | How long a finished job and its rows stay available under `/api/v1/query/jobs/{id}`. Finished jobs are swept once a minute. Minimum `1s`. Needs a restart. |
| `query.default_result_limit` | `LYNXDB_QUERY_DEFAULT_RESULT_LIMIT` | `1000` | Rows per response when the request sets no `limit`. Minimum `1`. Reloadable. |
| `query.max_result_limit` | `LYNXDB_QUERY_MAX_RESULT_LIMIT` | `50000` | Largest `limit` a request can ask for; a larger one is lowered to it. At least `default_result_limit`. Reloadable. |
| `query.max_query_length` | none | `1048576` | Longest accepted query text in bytes; a longer one gets `400 QUERY_TOO_LARGE`. `0` disables the check. Reloadable. |
| `query.max_memory` | `LYNXDB_QUERY_MAX_MEMORY` | `0` | Hard memory limit for one query, including subqueries and retained job results. `0` auto-sizes to `min(32gb, 80% of query.max_total_memory)`. A query exceeding it fails with `422 QUERY_MEMORY_LIMIT`. Reloadable. |
| `query.max_total_memory` | `LYNXDB_QUERY_MAX_TOTAL_MEMORY` | `0` | Shared memory limit across all running queries and retained job results. `0` auto-sizes to `45%` of effective host or cgroup memory (elastic up to `60%` by evicting cold cache entries above the `5%` floor). Above `90%` usage, new queries wait in the admission queue until usage drops to `85%` or `queue_timeout` expires with `429 TOO_MANY_REQUESTS` and `Retry-After`. Reloadable. |
| `query.max_time_range` | `LYNXDB_QUERY_MAX_TIME_RANGE` | `0s` | Widest time span any scan of a query (including subsearches) may cover. Wider or lower-unbounded queries fail at admission with `400 TIME_RANGE_TOO_WIDE` before taking a slot or opening data blocks. `0s` disables the server-wide limit. Per-index overrides can be set with `PUT` or `PATCH /api/v1/indexes/{index}`. Reloadable. |

A request can [shorten execution time](../api/query.md#execution-timeout) with `timeout`. The server stops the workers when the limit expires and releases their slot after cleanup. The timer ends before NDJSON writes begin. A slow reader holds the slot and result memory until the stream ends.

`lynxdb query --file`, including `--file -` for standard input, runs the query in the CLI process, not on the server, so these settings do not apply to it.

## Complete Example

```yaml
query:
  max_concurrent: 32
  max_concurrent_per_key: 0
  max_queued: 128
  queue_timeout: "10s"
  timeout: "5m"
  sync_timeout: "30s"
  job_ttl: "15m"
  default_result_limit: 1000
  max_result_limit: 50000
  max_query_length: 1048576
  max_memory: 0
  max_total_memory: 0
  max_time_range: 0s
```

## Tuning Guidelines

| Workload | Change |
|----------|--------|
| Many concurrent users or dashboards | Raise `max_concurrent` or `max_queued`; excess queries queue up to `queue_timeout` before returning `429`. |
| High-cardinality `stats`, `sort`, or `join` concurrency | Leave `max_memory: 0` and `max_total_memory: 0` for automatic host-sized caps, or set `max_total_memory` to bound aggregate query RAM explicitly. |
| API clients that need fast answers | Lower `sync_timeout` and poll the returned job, or send `"wait": 0` to get a job at once. |
| Clients that come back for results later | Raise `job_ttl`. |
| Bulk export of raw events | Use `POST /api/v1/query/stream` instead of raising `max_result_limit`. |

For writing faster queries, see [PPL performance](../ppl/performance.md).

## Related

- [PPL overview](../ppl/overview.md)
- [Query API](../api/query.md)
- [Server Settings](./server.md)
- [Performance Tuning](../operations/performance-tuning.md)
