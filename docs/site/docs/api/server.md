---
sidebar_position: 10
title: REST API health, metrics and configuration
sidebar_label: Server
description: Health checks, Prometheus metrics, status and stats snapshots, runtime configuration, API keys and profiling endpoints.
---

# Server API

Server statistics and index metadata describe the whole store. These routes reject the [`restrict` parameter](./query.md#row-and-field-restrictions) with `400 VALIDATION_ERROR`.

## GET /health

The health check lives at `/health`, outside `/api/v1`. It never requires authentication and is not rate limited.

```bash
curl -s localhost:3100/health
```

```json
{"data": {"status": "degraded", "reasons": ["insufficient disk space for ingest"], "version": "dev"}}
```

The server answers `200 OK` while it can serve requests, including when storage is unhealthy. Use the HTTP code for liveness. Check `data.status` for storage problems or run [`lynxdb health`](../cli/status.md#health).

- `healthy` means `reasons` is empty.
- `degraded` reports low or unknown free space, an index set aside at startup, a failed retention pass or a merge backlog.
- `unhealthy` reports a write failure. The response includes all other active reasons too.

The [health metrics](../operations/monitoring.md#health-reasons) describe when each reason clears. `version` is the version of the binary, `dev` for a build from source.

## GET /ready

Use `/ready` to decide whether to route traffic to a server. It needs no API key and is exempt from rate limits. A ready server answers `200 OK`.

```json
{"data":{"ready":true,"reasons":[]}}
```

The server answers `503 Service Unavailable` with the reasons while it opens indexes and starts receivers, while it drains requests and closes the database, when free space falls below [`storage.min_free_space`](../configuration/storage.md), or while it reports a storage write failure.

```json
{"data":{"ready":false,"reasons":["opening indexes"]}}
```

During startup and shutdown, `/health` answers `200` with `degraded`. Other requests receive `503`. Low disk space pauses ingest and leaves queries available. A server with an index set aside, a failed retention pass or a merge backlog stays ready if it can still write.

## GET /metrics

Scrape `/metrics` outside `/api/v1` for Prometheus text metrics. Server metrics are public. When authentication is on, send a key with `query` or `admin` scope to include per-index metrics. An invalid key returns `401` and an ingest-only key returns `403`.

See [Prometheus metrics](../operations/monitoring.md#prometheus-metrics) for metric names, the index limit and scrape configuration.

## GET /api/v1/status

A compact snapshot of the server:

```bash
curl -s localhost:3100/api/v1/status
```

```json
{
  "data": {
    "version": "dev",
    "uptime_seconds": 137,
    "health": "healthy",
    "reasons": [],
    "storage": {"used_bytes": 53424},
    "events": {"total": 1060},
    "queries": {"active": 0},
    "memory": {
      "effective_limit_bytes": 58411555225,
      "cache_evicted_for_query_bytes": 0,
      "pools": {
        "ingest": {"limit_bytes": 8761733283, "used_bytes": 0, "peak_bytes": 0},
        "merge": {"limit_bytes": 11682311045, "used_bytes": 0, "peak_bytes": 0},
        "cache": {"limit_bytes": 11682311045, "used_bytes": 0, "peak_bytes": 0},
        "query": {"limit_bytes": 26285199852, "used_bytes": 0, "peak_bytes": 0}
      }
    },
    "retention": {"oldest_event": "2025-01-15T08:00:00Z"}
  }
}
```

| Field | Description |
|---|---|
| `health`, `reasons` | The same status and reasons as `GET /health` |
| `storage.used_bytes` | Size of the files of every index |
| `events.total` | Events stored |
| `queries.active` | Admitted queries, including streams and jobs still stopping |
| `memory.effective_limit_bytes` | Process memory ceiling (`GOMEMLIMIT` when set, otherwise 85% of host or cgroup RAM) |
| `memory.cache_evicted_for_query_bytes` | L1 cache bytes evicted on demand to satisfy query memory pressure |
| `memory.pools` | Byte `limit_bytes`, `used_bytes` and `peak_bytes` for the `ingest`, `merge`, `cache` and `query` pools |
| `retention.policy` | The `retention` setting, when events expire |
| `retention.oldest_event` | Time of the oldest event, when there is one |

## GET /api/v1/stats

The indexes, their totals and the jobs, as used by `lynxdb status`:

```bash
curl -s localhost:3100/api/v1/stats
```

```json
{
  "data": {
    "uptime_seconds": 137,
    "storage_bytes": 53424,
    "filter_bytes": 9216,
    "ngram_bytes": 4608,
    "total_events": 1060,
    "index_count": 3,
    "part_count": 4,
    "merges_running": 0,
    "runs_to_merge": 0,
    "oldest_event": "2025-01-15T08:00:00Z",
    "newest_event": "2026-11-17T15:43:40Z",
    "indexes": [
      {"name": "backend", "events": 26, "bytes": 3978, "filter_bytes": 512, "ngram_bytes": 256, "parts": 1, "merges_running": 0, "runs_to_merge": 0, "first_event": "2026-02-10T08:12:03.045Z", "last_event": "2026-02-10T10:45:00.5Z", "sort_key": [], "time_fields": ["_time", "timestamp", "@timestamp", "time", "ts"], "partition": "1d", "part_dictionary": false, "word_index": true, "ngram_filter": true},
      {"name": "main", "events": 1000, "bytes": 46638, "filter_bytes": 8192, "ngram_bytes": 4096, "parts": 2, "merges_running": 0, "runs_to_merge": 0, "first_event": "2025-01-15T08:00:00.105Z", "last_event": "2026-11-17T15:43:40.839562Z", "sort_key": [], "time_fields": ["_time", "timestamp", "@timestamp", "time", "ts"], "partition": "1d", "part_dictionary": false, "word_index": true, "ngram_filter": true},
      {"name": "nginx", "events": 34, "bytes": 2808, "filter_bytes": 512, "ngram_bytes": 256, "parts": 1, "merges_running": 0, "runs_to_merge": 0, "first_event": "2026-11-17T15:43:40.867817Z", "last_event": "2026-11-17T15:43:40.867817Z", "sort_key": [], "time_fields": ["_time", "timestamp", "@timestamp", "time", "ts"], "partition": "1d", "part_dictionary": false, "word_index": true, "ngram_filter": true}
    ],
    "jobs": {"running": 0, "done": 8, "error": 0, "canceling": 0, "canceled": 0}
  }
}
```

| Field | Description |
|---|---|
| `storage_bytes`, `total_events`, `part_count` | Totals over the indexes |
| `merges_running`, `runs_to_merge` | Merges under way and sorted runs still to be merged, over the indexes; the store is quiet when both are 0. [`POST /api/v1/indexes/{index}/compact`](./ingest.md#post-indexesindexcompact) merges an index at once |
| `filter_bytes` | The part of `storage_bytes` that the token filters take; each index entry has it too |
| `ngram_bytes` | The part of `filter_bytes` that 4-gram and character-fallback filters take; each index entry has it too |
| `oldest_event`, `newest_event` | Times of the oldest and newest event, in whole seconds; absent without events |
| `indexes` | One entry per index, as in [`GET /api/v1/indexes`](./ingest.md#get-indexes) |
| `jobs` | Jobs the server keeps, by state |

Event totals and time bounds include buffered rows. Part counts and storage bytes cover committed parts.

## GET /api/v1/config

Returns the running configuration. Needs `admin` scope when authentication is on.

```bash
curl -s localhost:3100/api/v1/config
```

The top-level keys of `data` are `listen`, `data_dir`, `retention`, `log_level`, `storage`, `query`, `ingest`, `http`, `syslog`, `tls`, `auth` and `profiles`. `query.timeout` is a duration string such as `5m0s`. The server reports `query.sync_timeout`, `query.job_ttl` and HTTP durations in integer nanoseconds. See [Configuration](../configuration/overview.md) for each section.

## PATCH /api/v1/config

Merges a JSON object into the running configuration, validates the result and applies it the same way a `SIGHUP` reload does. Needs a root key when authentication is on.

Accepted top-level keys: `listen`, `data_dir`, `retention`, `log_level`, `storage`, `query`, `ingest`, `http`, `syslog`, `tls`, `auth`. Nested objects merge member by member. Any other key, nested ones included, an empty patch, a value of the wrong type, or a config that fails validation answers `400 VALIDATION_ERROR`.

```bash
curl -s -X PATCH localhost:3100/api/v1/config \
  -H 'Content-Type: application/json' \
  -d '{"log_level": "debug", "query": {"timeout": "2m"}}'
```

The response holds the resulting configuration in `data.config`. New queries use the updated `query.timeout`. Running jobs retain their deadline. Use `"0s"` to disable the server limit.

A patch may change only the settings that take effect at once: `log_level`, `query.timeout`, `query.sync_timeout`, `query.max_memory`, `query.max_total_memory`, `query.default_result_limit`, `query.max_result_limit`, `query.max_query_length`, `ingest.max_batch_size`, `ingest.max_line_bytes`, `ingest.es_compat.enabled`, `ingest.splunk_hec.enabled`, `http.shutdown_timeout`, and the syslog `index`, `sourcetype`, `default_timezone`, `default_hostname`, `batch_size` and `batch_timeout`. A patch that changes any other setting answers `400 VALIDATION_ERROR` naming it and changes nothing, so `GET /api/v1/config` reports only settings in effect:

```json
{"error": {"code": "VALIDATION_ERROR", "message": "these settings take effect only at startup: listen, retention", "suggestion": "Change them in the config file and restart the server"}}
```

The change lives only in the running process. Edit the config file as well to keep it after a restart.

## API keys

These endpoints exist only when authentication is on; otherwise they answer `404 NOT_FOUND`. They all need a root key; any other key answers `403 FORBIDDEN`.

### POST /api/v1/auth/keys

```bash
curl -s -X POST localhost:3100/api/v1/auth/keys \
  -H 'Authorization: Bearer <root-token>' \
  -H 'Content-Type: application/json' \
  -d '{"name": "filebeat", "scope": "ingest", "expires_in": "90d", "description": "edge shipper"}'
```

| Field | Description |
|---|---|
| `name` | Key name (required) |
| `scope` | `ingest`, `query`, `admin` or `full` (default `full`) |
| `expires_in` | A Go duration (`720h`) or a count of days, weeks or years (`30d`, `4w`, `1y`); `never` or empty for no expiry |
| `description` | Free text |

The response (`201`) holds the key and its plaintext token, which is shown only this once:

```json
{
  "data": {
    "id": "ak_EQcWtLGOrPfq",
    "name": "filebeat",
    "prefix": "lynx_ak_EQcWtLGOrPfq",
    "scope": "ingest",
    "description": "edge shipper",
    "expires_at": "2027-02-15T16:47:01.300723+01:00",
    "is_root": false,
    "created_at": "2026-11-17T15:47:01.326646Z",
    "last_used_at": "0001-01-01T00:00:00Z",
    "token": "lynx_ak_EQcWtLGOrPfq_R0CsTy4Qwb8DwkNhFdnXsiVpzz63FfkC",
    "api_key": "ak_EQcWtLGOrPfq:lynx_ak_EQcWtLGOrPfq_R0CsTy4Qwb8DwkNhFdnXsiVpzz63FfkC"
  }
}
```

`api_key` is `id:token`, the value to base64-encode for the `ApiKey` scheme. A key without expiry has `expires_at` `0001-01-01T00:00:00Z`, and a key never used has that `last_used_at`. A missing `name`, an unknown `scope` or an unparsable `expires_in` answers `400 VALIDATION_ERROR`.

### GET /api/v1/auth/keys

Lists keys as `{"data": {"keys": [...]}}` with the same fields minus `token` and `api_key`.

### DELETE /api/v1/auth/keys/\{id\}

Revokes a key and answers `204`. An unknown ID answers `404 NOT_FOUND`; revoking the last root key answers `409 LAST_ROOT_KEY`.

### POST /api/v1/auth/rotate-root

Replaces the root key used to call it:

```json
{
  "data": {
    "id": "rk_9EB9RHIWv61H",
    "name": "root",
    "prefix": "lynx_rk_9EB9RHIWv61H",
    "token": "lynx_rk_9EB9RHIWv61H_wR4y9ojfljoQoaF1LlqsajAIxNKu8iS2",
    "is_root": true,
    "created_at": "2026-11-17T15:47:21.381866Z",
    "revoked_key_id": "rk_kZCEAKYUaACk"
  }
}
```

The token of the replaced key stops working at once.

See [`lynxdb auth`](../cli/auth.md) for the CLI and [TLS & Authentication](../deployment/tls-auth.md) for setup.

## Profiling

The Go runtime profiles are served under `/api/v1/debug/pprof/`: the index, `profile`, `trace`, `heap`, `allocs`, `goroutine`, `mutex`, `block`, `threadcreate`, `cmdline` and `symbol`. They follow API authentication like other `/api/v1` routes; any valid key can read them.

```bash
go tool pprof http://localhost:3100/api/v1/debug/pprof/profile?seconds=30
```

`mutex` and `block` profiles hold samples only when the server runs with `--profile-runtime`.

## Related

- [API overview](./overview.md)
- [Configuration overview](../configuration/overview.md)
- [`lynxdb config`](../cli/config-cmd.md)
- [Monitoring](../operations/monitoring.md)
