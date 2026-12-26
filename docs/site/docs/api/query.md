---
sidebar_position: 3
title: REST API PPL queries, jobs and streaming
sidebar_label: Query
description: Run PPL queries over HTTP - sync, async and hybrid modes, the result envelope, error codes, explain, the PPL catalog, jobs and NDJSON streaming.
---

# Query API

Queries are written in [OpenSearch PPL](../ppl/overview.md). Every query starts with a source (`source=main ...`) or a source command such as `describe main`, followed by `| command` stages.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/query` | Run a query and return the result or a job handle |
| `GET` | `/api/v1/query` | Same, with query-string parameters |
| `POST` | `/api/v1/query/stream` | Run a query and stream the rows in the requested format |
| `GET` | `/api/v1/query/explain` | Compile a query and return its plans without running it |
| `GET` | `/api/v1/catalog` | List the PPL commands and functions and their support level |
| `GET` | `/api/v1/query/jobs` | List jobs |
| `GET` | `/api/v1/query/jobs/{id}` | Get a job's state and result |
| `DELETE` | `/api/v1/query/jobs/{id}` | Cancel a job |

When authentication is on, these endpoints need a key with `query` scope, except `DELETE /query/jobs/{id}`, which needs `admin` scope, and `GET /query/explain` and `GET /catalog`, which accept any valid key.

Each query pins the buffered events and disk parts of its source indexes. It sees every event whose ingest request completed before the query started.

## Row and field restrictions

Send `restrict` to limit the events and fields a query can read. This request counts only payments events. A command in the query sees `team`, `card` and every member of `user` as missing.

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q":"source=web | stats count() by status",
       "restrict":{"filter":"team=\"payments\"","hide":["team","card","user.*"]}}'
```

The URL parameter takes the same object encoded as JSON. Use it on GET or POST, including `/query/stream`, `/query/explain`, the job routes, `/fields`, field values and `/histogram`.

```bash
curl -sG localhost:3100/api/v1/query \
  --data-urlencode 'q=source=web | stats count() by status' \
  --data-urlencode 'restrict={"filter":"team=\"payments\"","hide":["team","card","user.*"]}'
```

- `filter` takes one boolean PPL `where` condition without subqueries. Only true passes. For example, `card != "1"` drops an event missing `card`. The condition applies to every index read, including reference tables in joins and lookups. A synthetic row from `makeresults` reads no index.
- `hide` takes an array of names or prefixes with one trailing `*`. The name `user` hides the field and all its descendants. Use `user.*` for descendants only or `user*` for all names starting with `user`. Empty names, empty path components, other wildcards and whitespace are invalid. Event order, time bounds and histograms require `_time`. Patterns matching `_time` or its alias `@timestamp` are refused.
- Supply a filter, a nonempty hide list, or both. Invalid restrictions and unknown keys return `400 VALIDATION_ERROR`. Each layer filters before hiding. The URL layer runs first. A body filter can see only the rows and fields left by the URL layer.
- Full-text search and field discovery see only visible data. Hide any independent copy of sensitive content too, including `_raw` when it contains the original text. Restricted responses omit storage counters and missing-field warnings. Explain shows the policy in both plans, so keep secrets out of conditions.
- Job listing and polling require the same filter text and ordered hide list for every layer. A mismatch omits the job from listings and returns `404` by ID. For a job submitted with both URL and body restrictions, repeat the URL parameter on the job route, outer layer first and body layer second. Other routes reject duplicate `restrict` parameters.
- The server refuses `restrict` on other routes, including index metadata, columns, partitions and server statistics.

A proxy must enforce its own URL layer on every read, prevent direct access to the server and reject client-supplied URL policies or explicitly construct the ordered job parameters itself. Allow callers to narrow the request in the JSON body. Use a PPL literal encoder for dynamic values and URL-encode the JSON separately. Keep query strings out of proxy logs. Before routing requests to a server, verify a malformed restriction returns `400 VALIDATION_ERROR`. Older servers can silently ignore it.

## POST /query

### Request body

| Field | Type | Description |
|---|---|---|
| `q` | string | The PPL query. Required unless `query` is set |
| `query` | string | Alias for `q` |
| `from` | string | Start of the time range, inclusive |
| `to` | string | End of the time range, exclusive |
| `earliest`, `latest` | string | Aliases for `from` and `to` |
| `limit` | integer | Rows to return. Default `query.default_result_limit` (1000), capped at `query.max_result_limit` (50000) |
| `offset` | integer | Rows to skip before `limit` applies |
| `exact_total` | boolean | Count all result rows before paging. Defaults to `false` |
| `restrict` | object | [Row and field restrictions](#row-and-field-restrictions) |
| `timeout` | string | [Execution timeout](#execution-timeout), such as `500ms` or `2m` |
| `wait` | number | Execution mode, see [below](#execution-modes) |
| `format` | string | `json`, `ndjson`, `csv`, `tsv`, `arrow`, or `parquet` |
| `arrow_compression` | string | Optional `zstd` compression of Arrow IPC buffers |

Unknown or duplicate body fields return `400 VALIDATION_ERROR` on both query POST routes.

`from` and `to` take one of these forms:

- `now`.
- A relative time: a count of `s`, `m`, `h`, `d` or `w` back from now, such as `-15m`, `-1h`, `-7d` or `-2w`.
- A snap, `@` and a unit, which truncates a relative time or now to the start of that unit in UTC; a week starts on Monday. `-1d@d` is the start of yesterday, `@d` the start of today, `@w` the start of this week.
- An absolute time: `2026-11-17T08:00:00Z`, `2026-11-17T08:00:00.250+01:00`, `2026-11-17T08:00:00`, `2026-11-17 08:00:00`, `2026-11-17 08:00` or `2026-11-17`. A time without a zone is UTC.

Any other value, such as `yesterday`, `1h30m` or `-1h@x`, answers `400 VALIDATION_ERROR` with a message that quotes the value and lists these forms.

`from` and `to` narrow every scan of the query, those of its subsearches included; bounds the query sets itself (`source=main earliest=-1h`) still apply, and the narrower of the two wins. Without `from`, `to` or bounds in the query, the query reads all time.

### Event results

An event search returns the newest matching events first. An explicit `sort` sets the order for its output. For example, this query returns the three most recent matching errors.

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main level=ERROR status>=500 | fields host, status, path | head 3"}'
```

```json
{
  "data": {
    "type": "events",
    "events": [
      {"host": "api-02", "status": 500, "path": "/api/v1/orders"},
      {"host": "web-01", "status": 503, "path": "/api/v1/users"},
      {"host": "api-01", "status": 503, "path": "/api/v1/search"}
    ],
    "total": 3,
    "has_more": false
  },
  "meta": {"took_ms": 0.19, "query_id": "qry_f8b21fe1891075c3", "rows": 3}
}
```

Each event is a JSON object keyed by field name. An event holds only the fields it has: a field it lacks is absent, not `null`. `total` counts events before API pagination. When the search stops before counting every match, `total_exact: false` marks it as a lower bound. See [limits and pagination](#limits-and-pagination).

### Aggregate results

A query whose result comes from `stats`, `timechart`, `chart`, `top`, `rare`, `describe` or `transpose`, possibly followed by commands that keep its rows (such as `eval`, `where`, `sort`, `head`, `fields`), returns a table:

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main status>=500 | stats count() as errors, avg(response_time) as avg_ms by host | eval avg_ms = round(avg_ms, 1) | sort - errors | head 3"}'
```

```json
{
  "data": {
    "type": "aggregate",
    "columns": ["errors", "avg_ms", "host"],
    "rows": [
      [48, 439, "api-02"],
      [43, 355.4, "web-02"],
      [41, 439.3, "web-03"]
    ],
    "total_rows": 3,
    "has_more": false
  },
  "meta": {"took_ms": 0.218, "query_id": "qry_ff9a60bb26c70c81", "rows": 3}
}
```

`columns` lists the columns the query fixes, in its order. Columns the query does not fix follow: the built-in fields first (`_time`, `_raw`, `index`, `_source`, `_sourcetype`, `source`, `sourcetype`, `host`, in that order), then the others alphabetically. Each entry of `rows` follows `columns`, with `null` where a row has no value. `total_rows` counts rows before `offset` and `limit`.

Times are written as RFC 3339 text and durations as integer nanoseconds.

Queries that start with `explain` (`explain source=main | stats count() by host`) return a one-row table with a `plan` column holding the logical and optimized plans as text. [`GET /query/explain`](#get-queryexplain) returns the same plans as structured JSON.

### Response meta

| Field | Description |
|---|---|
| `took_ms` | Time the query ran, in milliseconds |
| `query_id` | Job ID, also sent as the `X-Query-ID` header |
| `rows` | Rows the query produced, before `offset` and `limit` |
| `warnings` | Present when a query reads a field absent from the indexes it scans, for example `no event of the index main holds the field nosuchfield` |

### Execution timeout

Send a positive Go duration to bound execution, including subqueries and background work.

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q":"source=main | stats count() by host","timeout":"10s"}'
```

The server uses the shorter of `timeout` and [`query.timeout`](../configuration/query.md) (default `5m`). A longer request is clamped to the server limit. With `query.timeout: 0`, only an explicit request limit applies. Omit `timeout` to inherit the server setting. A malformed, zero or negative request duration returns `400 VALIDATION_ERROR`.

If the deadline expires while the caller waits, including a tie with `wait`, the server waits for worker cleanup and returns HTTP `422`.

```json
{"error":{"code":"QUERY_TIMEOUT","message":"the query ran for 10.002s, exceeding the 10s limit of timeout; job qry_1f2e3d4c5b6a7988 was canceled"}}
```

A restricted query reports `restricted query timed out`. If the caller already received a handle, poll it for `status: "error"` and `error.code: "QUERY_TIMEOUT"`. Returning a handle never resets the deadline. The same server limit applies to queries behind field values, restricted field listings and histograms.

### Execution modes

Every query runs as a job. `wait` decides when the server answers:

| `wait` | Mode | Behavior |
|---|---|---|
| absent or `null` | sync | Wait for the result. If the query runs longer than `query.sync_timeout` (default 30s), answer `202 Accepted` with a job handle |
| `0` | async | Answer `202 Accepted` with a job handle at once |
| `N` > 0 | hybrid | Wait up to `N` seconds. Answer `200` with the result if it finishes in time, otherwise `202` with a job handle |

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main | stats count() as n, avg(response_time) as avg_ms by level", "wait": 0}'
```

```json
{
  "data": {
    "type": "job",
    "job_id": "qry_2d2d123959b57199",
    "status": "running",
    "progress": {"status": "running", "elapsed_ms": 0}
  },
  "meta": {"query_id": "qry_2d2d123959b57199"}
}
```

Poll [`GET /query/jobs/{id}`](#get-queryjobsid) for the result. A job keeps running after its handle is returned, whether or not the client stays connected. A client that disconnects while a sync or hybrid query is still waiting cancels the job.

### Limits and pagination

- `limit` defaults to `query.default_result_limit` (1000) and is capped at `query.max_result_limit` (50000). A `limit` of zero or less takes the default.
- `offset` skips rows before `limit` applies. `has_more` is `true` when rows remain after the returned page.
- A bounded event search finds the first `offset + limit` rows and one additional match for `has_more`. A PPL `head` limits the query result itself. For example, `head 20` followed by an API limit of 20 returns `has_more: false`.
- Equal sort keys on events retain their position in the snapshot. For equal timestamps this is source order, manifest publication order for disk parts in each pinned source, then block and row position. Wildcard source names expand alphabetically. Pages of the same snapshot use this rule at every offset. Separate requests acquire fresh snapshots, so writes and compaction between requests can change page boundaries.
- `total` and `meta.rows` are exact when the executor counts all matches. An early stop reports a lower bound with `total_exact: false` and `meta.rows_exact: false`. Omitted flags mean exact. `has_more` is always exact. Request `exact_total: true` when displaying a page count. Aggregations compute all their groups, and `total_rows` counts the groups before pagination. Streams and retained background jobs count their complete query results.
- A deep offset retains a longer prefix. Requests whose offset, effective limit and lookahead overflow an integer return `400 VALIDATION_ERROR`.

For example, `{"q":"source=main level=ERROR","limit":20}` can return 20 events with `"total":21,"total_exact":false,"has_more":true`. At least 21 errors matched. Once a newest-first scan has found an additional match, it skips any block whose latest possible match falls strictly before the last event on the page. It can then read the selected fields of the visible events without reading them for the extra match. `meta.stats.skipped_by_time` includes these blocks.

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main | stats count() as n by path | sort - n", "limit": 3, "offset": 2}'
```

```json
{
  "data": {
    "type": "aggregate",
    "columns": ["n", "path"],
    "rows": [[110, "/api/v1/users"], [107, "/api/v1/search"], [101, "/api/v1/health"]],
    "total_rows": 10,
    "has_more": true
  },
  "meta": {"took_ms": 0.102, "query_id": "qry_fe23c50e143ae202", "rows": 10}
}
```

### Errors

Errors use the `error` envelope. Compile errors carry the position of the problem, the tokens the parser expected, and a hint:

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main | where status >"}'
```

```json
{
  "error": {
    "code": "SYNTAX_ERROR",
    "message": "syntax error at line 1, column 29: expected an expression",
    "position": {"line": 1, "column": 29},
    "expected": ["expression"]
  }
}
```

```json
{
  "error": {
    "code": "SEMANTIC_ERROR",
    "message": "semantic error at line 1, column 50: field status not found (available fields: n, host)",
    "position": {"line": 1, "column": 50},
    "suggestion": "available fields: n, host"
  }
}
```

That second error comes from `source=main | stats count() as n by host | where status > 500`: after `stats`, only `n` and `host` exist.

| Field | Description |
|---|---|
| `code` | Machine-readable code from the table below |
| `message` | `<kind> error at line L, column C: <detail>`, with the hint in parentheses when there is one |
| `position` | `{"line", "column"}` of the start of the problem, 1-based |
| `expected` | Tokens the parser would have accepted (syntax errors only) |
| `suggestion` | A hint, such as the fields available at that point |

| Code | HTTP | Meaning |
|---|---|---|
| `SYNTAX_ERROR` | 400 | The query does not match the PPL grammar: unknown command, missing expression, unbalanced quotes or brackets. Queries over 256 KiB, nested deeper than 256 levels, or with more than 1000 commands in one pipeline also fail with this code |
| `SEMANTIC_ERROR` | 400 | The query is well formed but refers to a field that does not exist at that point, or uses a command inconsistently (invalid regex, a parse pattern without named groups, a negative count) |
| `TYPE_ERROR` | 400 | Operand types do not fit: `where 1 + 2`, a malformed `DATE` literal, comparing incompatible types |
| `PLANNING_ERROR` | 400 | The query parsed but no plan could be built for it |
| `QUERY_TIMEOUT` | 422 | The query reached its execution limit |
| `UNSUPPORTED_COMMAND` | 422 | A PPL command LynxDB does not run, such as `ml` or `kmeans` |
| `UNSUPPORTED_FUNCTION` | 422 | A PPL function LynxDB does not run, such as `geoip` |
| `UNSUPPORTED_FEATURE` | 422 | A command option or language feature LynxDB does not run, such as `patterns method=brain` or `bin ... bins=10`. A construct that compiles but that the executor cannot run answers the same when it runs |
| `NOT_FOUND` | 404 | A source of the query names an index there is not: `no such index: <name>`. A pattern such as `logs-*` may match no index, and `main` is there before its first event |
| `EXECUTION_ERROR` | 500 | The query failed while running |
| `QUERY_INTERNAL_ERROR` | 500 | LynxDB recovered a panic. Use the query ID in the message to find the stack in the server log. A background job reports the same error with `status: "error"`. |
| `QUERY_TOO_LARGE` | 400 | The query is longer than `query.max_query_length` bytes |
| `TIME_RANGE_TOO_WIDE` | 400 | At least one scan of the query (including subsearches) covers a wider time range than `query.max_time_range` (or an index override) allows, or has no lower time bound |
| `TOO_MANY_REQUESTS` | 429 | `query.max_concurrent` queries are already running, or the per-IP rate limit was hit. The `Retry-After` header says when to retry |
| `VALIDATION_ERROR` | 400 | The request is malformed: no query, an unknown `format`, an unparsable `from` or `to`, `from` after `to`, an unsupported field on `/query/stream`, an invalid job status filter |
| `INVALID_JSON` | 400 | The body is not valid JSON |

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main | patterns method=brain msg"}'
```

```json
{
  "error": {
    "code": "UNSUPPORTED_FEATURE",
    "message": "unsupported_feature error at line 1, column 31: patterns method=brain is not supported; use method=simple_pattern",
    "position": {"line": 1, "column": 31}
  }
}
```

See [PPL errors](../ppl/errors.md) for the error kinds in detail and the [feature matrix](../ppl/feature-matrix.md) for what each command and function supports.

## GET /query

Runs a query from query-string parameters, in sync mode, and returns the same envelope as `POST /query`.

| Parameter | Description |
|---|---|
| `q` | The PPL query (required) |
| `from`, `to` | Time range |
| `limit`, `offset` | Rows to return and rows to skip |
| `exact_total` | Set to `true` to count all matches |
| `timeout` | [Execution timeout](#execution-timeout) |
| `format` | `json`, `ndjson`, `csv`, `tsv`, `arrow`, or `parquet` |
| `arrow_compression` | Optional `zstd` for Arrow IPC |

```bash
curl -s -G localhost:3100/api/v1/query \
  --data-urlencode 'q=source=main status>=500 | stats count() as errors by host | sort - errors' \
  --data-urlencode 'limit=2'
```

```json
{
  "data": {
    "type": "aggregate",
    "columns": ["errors", "host"],
    "rows": [[48, "api-02"], [43, "web-02"]],
    "total_rows": 5,
    "has_more": true
  },
  "meta": {"took_ms": 0.204, "query_id": "qry_398ea83db1049ca2", "rows": 5}
}
```

## Output formats

Both query routes accept `format` in the URL or POST body. The body takes priority, followed by the URL and then the HTTP `Accept` header. The default is JSON for pages and NDJSON for streams. Errors and asynchronous job handles use JSON.

| Format | Media type | Representation |
|---|---|---|
| `json` | `application/json` | Standard result envelope for pages, array of row objects for streams |
| `ndjson` | `application/x-ndjson` | One row per line followed by `__meta` |
| `csv` | `text/csv` | Header and comma-separated rows, with doubled quotes inside quoted fields |
| `tsv` | `text/tab-separated-values` | Header and tab-separated rows, with backslash escapes |
| `arrow` | `application/vnd.apache.arrow.stream` | Arrow IPC stream with UTC nanosecond timestamps and JSON text for mixed types |
| `parquet` | `application/vnd.apache.parquet` | Single Zstd-compressed file |

CSV and TSV use UTF-8, empty cells for nulls and RFC3339 timestamps in UTC. Paged exports include `X-LynxDB-Total`, `X-LynxDB-Total-Exact`, `X-LynxDB-Rows` and `X-LynxDB-Has-More`. Check the `X-LynxDB-Error` trailer before accepting an exported file. A failed transfer can leave an incomplete file.

For CSV, TSV, Arrow and Parquet, `fields` sets the output order. Open scans use the visible fields in the snapshot, with `_time` first and the rest in alphabetical order. Sources without schema metadata use the first batch. Select explicit fields if later batches can introduce new columns.

Request HTTP compression with `Accept-Encoding: zstd, gzip`. Responses under 1 KiB normally stay uncompressed. Parquet and Arrow with `arrow_compression=zstd` use only internal compression.

```bash
curl -fsS localhost:3100/api/v1/query/stream -H 'Content-Type: application/json' \
  -d '{"q":"source=main | fields _time, host, status","format":"arrow"}' -o events.arrows
```

## POST /query/stream

By default, streams one JSON object per row as NDJSON (`Content-Type: application/x-ndjson`) as columnar blocks are produced, then writes a `__meta` line with `total`, `took_ms`, `stats` (for unrestricted columnar queries), `io` (when remote storage I/O occurred), and `warnings` (if any).

The body accepts `q` or `query`, `from` or `earliest`, `to` or `latest`, `timeout` and `restrict`. It also accepts `lang`, `no_cache`, `format` and `arrow_compression`. `limit`, `offset`, and `wait` are rejected with `400 VALIDATION_ERROR`. There is no row cap: limit the output with `head` in the query.

```bash
curl -s localhost:3100/api/v1/query/stream \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=main | stats count() as n by level"}'
```

```json
{"n":294,"level":"ERROR"}
{"n":359,"level":"INFO"}
{"n":347,"level":"WARN"}
{"__meta":{"total":3,"took_ms":0}}
```

- Scans without `sort`, `stats`, or other blocking operators stream rows incrementally with bounded `O(block)` memory in scan order. Blocking plans (`sort`, `stats`, `join`) emit rows as soon as the blocking stage finishes.
- Errors before the first byte is written return the normal HTTP error status and JSON error envelope.
- Errors after rows are on the wire keep HTTP `200` and terminate the stream with `{"__meta":{"error":{"code":"...","message":"..."},"total":N,"took_ms":M}}` so clients distinguish a truncated stream from a complete export.
- If the server recovers a panic after sending rows, the HTTP status stays `200` and an `__error` line replaces `__meta`. Discard the partial result. For example, `{"__error":{"code":"QUERY_INTERNAL_ERROR","message":"query qry_1f2e3d4c5b6a7988 failed with an internal error"}}`.
- The [execution timeout](#execution-timeout) applies to query execution. A timeout before the first write returns JSON with `422 QUERY_TIMEOUT`. A slow client holds the query slot while flushing and propagates backpressure to scan workers.
- `took_ms` is a whole number of milliseconds.
- Closing the connection while the query runs cancels scan workers and remote prefetches immediately.

## GET /query/explain

Compiles a query and returns its logical plan, optimized plan and scan hints without running it.

| Parameter | Description |
|---|---|
| `q` or `query` | The PPL query (required) |
| `from`, `to` | Time range; it counts toward `has_time_bounds` and `estimated_cost` |
| `timeout` | [Execution timeout](#execution-timeout) for `analyze=true` |
| `analyze` | `true` also runs the query and adds its time and row count as `execution` |

```bash
curl -s -G localhost:3100/api/v1/query/explain \
  --data-urlencode 'q=source=main status>=500 | stats count() as errors by host | sort - errors | head 5'
```

```json
{
  "data": {
    "is_valid": true,
    "errors": [],
    "parsed": {
      "result_type": "aggregate",
      "estimated_cost": "high",
      "uses_full_scan": true,
      "fields_read": ["_time", "host", "status"],
      "search_terms": null,
      "has_time_bounds": false,
      "logical_plan": "Limit(5)\n└─ Sort(errors DESC NULLS LAST)\n   └─ Project(errors, host)\n      └─ Aggregate(errors = count() BY host)\n         └─ Filter(status >= 500)\n            └─ Scan(main)\n",
      "optimized_plan": "TopN(5, errors DESC NULLS LAST)\n└─ Project(errors, host)\n   └─ Aggregate(errors = count() BY host)\n      └─ Filter(status >= 500)\n         └─ Scan(main) columns=[_time, host, status]\n",
      "compile_ms": 0.042,
      "optimizer_rules": [{"name": "sort-limit-to-topn", "count": 1}],
      "source_scope": {"type": "single", "sources": ["main"], "total_sources_available": 3}
    }
  }
}
```

| Field | Description |
|---|---|
| `result_type` | `events` or `aggregate`, the shape `POST /query` would return |
| `estimated_cost` | `low` when the scan has both time bounds and search terms or field predicates, `medium` with one of them, `high` with neither |
| `uses_full_scan` | `true` when the scan has neither time bounds nor search terms or field predicates |
| `fields_read` | Columns the scan reads, or `null` when it reads whole events |
| `search_terms` | Free-text terms of the query, or `null` |
| `has_time_bounds` | Whether the query or the request bounds time |
| `logical_plan`, `optimized_plan` | The plan before and after optimization, as text trees |
| `compile_ms` | Compile time |
| `optimizer_rules` | Rules that changed the plan and how often each fired |
| `source_scope` | The indexes the query reads: `type` (`single`, `list`, `glob` or `all`), `sources` or `pattern`, and `total_sources_available`, the number of indexes |

With `analyze=true` on a valid query, the response adds `execution`:

```json
"execution": {"took_ms": 0.069, "rows": 5}
```

An invalid query still answers `200`, with `is_valid: false` and the compile errors. Each error has `kind` (`syntax`, `semantic`, `type`, `unsupported_command`, `unsupported_function`, `unsupported_feature`), `message`, and, when known, `position`, `expected` and `suggestion`:

```json
{
  "data": {
    "is_valid": false,
    "errors": [
      {
        "kind": "semantic",
        "message": "field status not found",
        "position": {"line": 1, "column": 50},
        "suggestion": "available fields: n, host"
      }
    ]
  }
}
```

A missing `q`, an unparsable `from` or `to` answer `400 VALIDATION_ERROR`, and a query over `query.max_query_length` answers `400 QUERY_TOO_LARGE`.

The CLI equivalent is [`lynxdb explain`](../cli/explain.md).

## GET /catalog

Returns the PPL commands and functions LynxDB knows, with their support level. Editors and clients use it for completion and validation.

```bash
curl -s localhost:3100/api/v1/catalog
```

```json
{
  "data": {
    "language": "ppl",
    "commands": [
      {"name": "ad", "support": "unsupported", "notes": "it runs the OpenSearch ML Commons plugin, which LynxDB does not have"},
      {"name": "bin", "support": "partial", "notes": "span= with numeric and time units; bins, minspan, aligntime, start, end and logarithmic spans are unsupported"},
      {"name": "dedup", "support": "full"}
    ],
    "functions": [
      {"name": "round", "kind": "scalar", "category": "math", "support": "full", "doc": "x rounded half away from zero to d decimal places (default 0)."},
      {"name": "if", "kind": "scalar", "support": "full", "lowering": "CASE"},
      {"name": "geoip", "kind": "scalar", "support": "unsupported", "unsupported": "LynxDB has no GeoIP database"},
      {"name": "avg", "kind": "aggregate", "category": "aggregation", "support": "full", "doc": "Arithmetic mean of the numeric values."}
    ]
  }
}
```

| Field | Description |
|---|---|
| `commands[].support` | `full`, `partial` or `unsupported` |
| `commands[].notes` | What a partial command supports, or why a command is unsupported |
| `functions[].kind` | `scalar` or `aggregate` |
| `functions[].support` | `full` or `unsupported` |
| `functions[].category` | Function family, such as `math`, `string` or `aggregation` |
| `functions[].lowering` | The function or operator a PPL alias compiles to |
| `functions[].notes` | Details of how an aggregate function counts or computes |
| `functions[].doc` | One-line description |
| `functions[].unsupported` | Why the function is not supported |

The catalog is fixed for a given binary. Responses carry `ETag` and `Cache-Control: public, max-age=86400`; a request with a matching `If-None-Match` gets `304 Not Modified`. The same data is rendered in [Commands](../ppl/commands.md) and [Functions](../ppl/functions.md).

## GET /query/jobs

Lists the jobs, the latest first. Every query run through `POST` or `GET /query` is a job; a finished job is forgotten `query.job_ttl` (default 5m) after it ends.

| Parameter | Description |
|---|---|
| `status` | `running`, `canceling`, `done`, `error` or `canceled` |

```bash
curl -s 'localhost:3100/api/v1/query/jobs?status=running'
```

```json
{
  "data": {
    "jobs": [
      {
        "job_id": "qry_1dc74244284168b9",
        "query": "source=main | join type=cross [ source=main ] | stats count() as n",
        "status": "running",
        "created_at": "2026-11-17T15:50:29.981615Z"
      }
    ]
  }
}
```

## GET /query/jobs/\{id\}

Returns one job. `status` is `running`, `canceling`, `done`, `error` or `canceled`, and the shape depends on it. Running and canceling jobs report elapsed time. A canceling job still holds its query slot.

Running:

```json
{
  "data": {
    "type": "job",
    "job_id": "qry_1dc74244284168b9",
    "status": "running",
    "query": "source=main | join type=cross [ source=main ] | stats count() as n",
    "created_at": "2026-11-17T15:50:29.981615Z",
    "progress": {"status": "running", "elapsed_ms": 1256}
  },
  "meta": {"query_id": "qry_1dc74244284168b9"}
}
```

Done: `results` holds the same object as `data` of a sync response, with at most `query.default_result_limit` rows, and `meta.rows` counts every row.

```json
{
  "data": {
    "type": "job",
    "job_id": "qry_2d2d123959b57199",
    "status": "done",
    "query": "source=main | stats count() as n, avg(response_time) as avg_ms by level",
    "created_at": "2026-11-17T15:44:47.307993Z",
    "completed_at": "2026-11-17T15:44:47.308683708Z",
    "results": {
      "type": "aggregate",
      "columns": ["n", "avg_ms", "level"],
      "rows": [
        [347, 411.21325648414984, "WARN"],
        [359, 414.4930362116992, "INFO"],
        [294, 408.1224489795918, "ERROR"]
      ],
      "total_rows": 3,
      "has_more": false
    }
  },
  "meta": {"took_ms": 0.69, "query_id": "qry_2d2d123959b57199", "rows": 3}
}
```

A job whose own request took the whole answer, a sync or hybrid query answered in time, keeps no rows: it is listed and reads back `done` with `completed_at` and `meta.rows`, without `results`.

Failed or canceled: `error` holds `code` and `message`.

```json
{
  "data": {
    "type": "job",
    "job_id": "qry_1dc74244284168b9",
    "status": "canceled",
    "query": "source=main | join type=cross [ source=main ] | stats count() as n",
    "created_at": "2026-11-17T15:50:29.981615Z",
    "error": {"code": "EXECUTION_ERROR", "message": "context canceled"}
  },
  "meta": {"took_ms": 2638.104, "query_id": "qry_1dc74244284168b9"}
}
```

An unknown ID answers `404 NOT_FOUND`.

## DELETE /query/jobs/\{id\}

A key with `query` scope can cancel jobs submitted with that key. Canceling another key's job returns `403 FORBIDDEN`. Admin, full and root keys can cancel any job. Cancellation checks the key ID, so you can omit the original `restrict` layers. With authentication off, anyone can cancel a job.

```bash
curl -s -X DELETE localhost:3100/api/v1/query/jobs/qry_1dc74244284168b9
```

```json
{"data": {"job_id": "qry_1dc74244284168b9", "status": "canceling", "canceled": false}}
```

The server waits up to one second for the job to stop. If it returns `canceling`, poll `GET /query/jobs/{id}` until the job reaches a terminal state. To list jobs still stopping, use `GET /query/jobs?status=canceling`.

| Status at response time | `canceled` | `completed_at` |
|---|---|---|
| `canceling` | `false` | Absent |
| `canceled` | `true` | Time the workers stopped and released the slot |
| `done` or `error` | `false` | Time the job finished |

## Related

- [API overview](./overview.md): authentication, envelopes, endpoint map
- [Histogram](./histogram.md)
- [`lynxdb query`](../cli/query.md)
- [PPL overview](../ppl/overview.md), [PPL errors](../ppl/errors.md), [feature matrix](../ppl/feature-matrix.md)
