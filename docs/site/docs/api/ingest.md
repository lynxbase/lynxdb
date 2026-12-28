---
sidebar_position: 2
title: REST API log ingestion and indexes
sidebar_label: Ingest
description: NDJSON and Parquet event ingest, raw log text ingest, and how to create, inspect and delete indexes or change their retention.
---

# Ingest API

| Endpoint | Use it for | Body |
|---|---|---|
| `POST /api/v1/ingest` | Structured events | NDJSON, one JSON object per line, or a [Parquet file](#parquet-files) |
| `POST /api/v1/ingest/raw` | Log files and streams | Log text, one event per line |

Shippers that speak Elasticsearch, Splunk HEC or OTLP can also use the [compatibility endpoints](./compatibility.md). When authentication is on, the ingest endpoints need a key with `ingest` scope.

## How events are stored

Every index keeps its events in a columnar store of its own. An index comes into being with its first events, taking the server's `storage.sort_key`, `storage.time_fields`, `storage.partition`, `storage.part_dictionary`, `storage.word_index` and `storage.ngram_filter` as its settings, or with [`PUT /indexes/{index}`](#put-indexesindex), which gives it settings of its own. The settings are written to the index's directory before it takes events, and the index keeps them: changes to these defaults affect only indexes created afterwards.

- **Time.** An event's time is the value of the first of the index's time fields that it holds; `storage.time_fields` gives `_time`, `timestamp`, `@timestamp`, `time` and `ts`. The value is a number of seconds, milliseconds, microseconds or nanoseconds since the Unix epoch, told apart by its size, or text in one of the [forms that raw ingest reads](#post-ingestraw). An event without one gets the time it arrived.
- **Text.** `POST /ingest` takes JSON objects only and counts any other line as failed. `POST /ingest/raw` keeps a line of text as an event holding it in `_raw`. A JSON event has no `_raw`.
- **Fields.** The members of a nested object are read as columns named by their path, such as `order.id`. A query result holds only the fields an event has: a field the event lacks is absent, not `null`.
- **One field, several values.** A dotted key and a nested object name the same field: `{"a.b": 1}` and `{"a": {"b": 1}}` both hold `a.b`. An event that has values for one field both ways, at any depth, or under a key repeated in one object, keeps all of them as an array in the order they appear: `{"a.b":"flat","a":{"b":"nested"}}` holds `a.b` as `["flat","nested"]`, and a search for either value finds it. This holds on every route that takes JSON events, the Elasticsearch bulk endpoints, Splunk HEC and local mode included.
- **Retention.** Events are removed, partition by partition, once their partition ended longer ago than `retention` (7 days by default). An event that arrives for such a partition is not stored: the answer counts it as `expired`, and the `lynxdb_ingest_events_expired_total` metric counts it for every protocol. `retention: 0s` disables age retention. Size limits still apply. See [Retention](../operations/retention.md).
- **Visibility.** A query sees events whose ingest requests completed before it started, including events still in memory. The store writes buffered events on its flush interval (one second by default) or when the buffer fills. The Elasticsearch bulk endpoints, and Splunk HEC requests that carry an acknowledgement channel, make the events durable before they answer.

Index names hold letters, digits, `.`, `-` and `_`, do not start with `.`, and are at most 255 bytes. Any other name answers `400 VALIDATION_ERROR`.

While [disk space is low](../configuration/storage.md#free-disk-space), both HTTP ingest routes return `503 LOW_DISK_SPACE` with `Retry-After: 1`. If a request stops partway through, the message reports how many lines the server already took. Retrying those lines can duplicate events. OTLP over gRPC returns `Unavailable`.

## POST /ingest

Takes NDJSON and appends it, line by line and unchanged, to one index: the `index` query parameter, else the `X-Index` header, else `main`.

```bash
curl -s -X POST 'localhost:3100/api/v1/ingest?index=demo' --data-binary $'{"_time":"2026-11-17T08:00:00Z","level":"info","msg":"user login","user_id":42}
{"timestamp":"2026-11-17T08:00:05Z","level":"error","msg":"payment failed","order":{"id":7,"total":19.5}}
plain text line
'
```

```json
{"data": {"accepted": 2, "failed": 1, "expired": 0}}
```

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=demo | sort _time"}'
```

```json
{
  "data": {
    "type": "events",
    "events": [
      {"_time": "2026-11-17T08:00:00Z", "level": "info", "msg": "user login", "user_id": 42},
      {"_time": "2026-11-17T08:00:05Z", "level": "error", "msg": "payment failed", "order.id": 7, "order.total": 19.5, "timestamp": "2026-11-17T08:00:05Z"}
    ],
    "total": 2,
    "has_more": false
  },
  "meta": {"took_ms": 0.103, "query_id": "qry_f12636a8a2a0b0b4", "rows": 2}
}
```

`accepted` counts the lines stored as events; `failed` counts the lines that are not JSON objects and `expired` the events older than the retention, neither of which is stored. Blank lines are skipped. A body in which no line is a JSON object answers `400 INVALID_REQUEST`; send log text to [`POST /ingest/raw`](#post-ingestraw).

`POST /ingest` and `POST /ingest/raw` are bounded by `ingest.max_body_size` alone, as sent and after `gzip`, `zstd` or `snappy` decoding. A body over it stores nothing and answers `413`, naming the setting:

```json
{"error": {"type": "request_body_too_large", "reason": "compressed body exceeds limit 4096 set by ingest.max_body_size"}, "status": 413}
```

A body sent without `Content-Length`, and a compressed body, is appended as it is read. When it grows past the limit the reply is `413 INVALID_REQUEST`; when it is cut short or does not decode the reply is `400 INVALID_REQUEST`. Either message ends with the lines taken before that point:

```json
{"error": {"code": "INVALID_REQUEST", "message": "request body is cut short or does not decode; the 17371 lines before that were taken"}}
```

Sending such a body again repeats the lines already taken.

## Parquet files

`POST /ingest` takes a Parquet file as its body: one sent with `Content-Type: application/vnd.apache.parquet`, or a body that starts with the bytes `PAR1` of a Parquet file. Each row becomes an event and each column a field. The index is the `index` query parameter, else the `X-Index` header, else `main`.

```bash
curl -s -X POST 'localhost:3100/api/v1/ingest?index=otel_logs' \
  -H 'Content-Type: application/vnd.apache.parquet' \
  -T otel/part_000.parquet
```

```json
{"data": {"accepted": 1000000, "failed": 0, "expired": 0, "combined_fields": ["ResourceAttributes.host.name"], "folded_into_time": ["Timestamp", "TimestampTime"]}}
```

`accepted`, `failed` and `expired` count what an NDJSON body's do; `failed` is always 0. `combined_fields` lists the fields for which some rows had values under a dotted name and a nested path, and kept them all as an array, as [JSON events do](#how-events-are-stored); it is absent when there are none. `folded_into_time` lists the timestamp and date columns whose every value is the event's time cut to one unit, such as the column that gives the time and a copy of it in whole seconds; it is absent when there are none. `binary_as_string=true` reads binary columns as text, see the table below. `cores=N` bounds the cores that the load keeps busy at once, decoding and writing together, so that queries on a busy server keep the others; without it the load uses every core.

The file loads whole or not at all:

- Its events become visible together, once the whole file has loaded. A query that runs during the load sees none of them.
- A file that is cut short, damaged or unreadable stores no events. The answer is `400 INVALID_REQUEST`, and its message names the row group where reading stopped, such as `row group 17 of 1624: ...`. Loading the file again therefore stores no event twice.
- Rows refused one at a time do not fail the file: a row older than the retention is counted as `expired`.

The server keeps the body in a file under its data directory while it loads it, because a Parquet file is read from its end, and removes it afterwards. A load therefore needs free disk space for the file besides the events it stores, while the memory it takes does not grow with the size of the file. The row groups of a file are read on all cores at once; a file of one row group is read on one. `ingest.max_body_size` bounds the body as it does an NDJSON body, so raise it to the size of the largest file: `LYNXDB_INGEST_MAX_BODY_SIZE=64gb`. Authentication, the index settings and retention apply as for NDJSON.

| Column | Field |
|---|---|
| `INT8` to `INT64`, `UINT8` to `UINT32` | Integer |
| `UINT64` | Integer; a value above 9223372036854775807 keeps every digit, as a JSON number that large does |
| `FLOAT`, `DOUBLE`, `FLOAT16` | Float |
| `BOOLEAN` | Boolean |
| `STRING`, `ENUM`, `JSON` | Text |
| `DECIMAL` with scale 0 | Integer, every digit kept beyond 64 bits |
| `DECIMAL` of up to 15 digits | Float |
| `DECIMAL` of more digits | Text with every digit: `1234567890.1234567890` |
| `TIMESTAMP`, in milliseconds, microseconds or nanoseconds, and `INT96` | Text in the layout of `_time`, in UTC: `2024-05-01T12:34:56.789Z`. A timestamp not adjusted to UTC is read as UTC |
| `DATE` | The time at 00:00 UTC: `2024-02-29T00:00:00Z` |
| `TIME` | The time of day: `12:34:56.5` |
| `UUID` | Text in the 8-4-4-4-12 form: `5b8efff7-9803-8103-d269-b633813fc60c` |
| Binary without a string annotation, of variable or fixed length | Lowercase hex, in every row: a 16-byte trace ID becomes `5b8efff798038103d269b633813fc60c`. With `binary_as_string=true`, UTF-8 text, each invalid byte replaced by U+FFFD |
| `BSON`, `INTERVAL`, geometry | Lowercase hex |
| List, or a repeated field | An array; a null element stays `null` |
| Struct | A field per member, named by its path: `resource.host` |
| Map | A field per key, named by the map and the key: `ResourceAttributes.host.name`. A key that is not text names the field by its text |
| Null | No field: the event lacks it, as it lacks a JSON member that is not there |

A map key that holds a dot, such as `host.name`, names the same field as a `host` struct with a `name` member; a row that has values for one field under both keeps them all as an array, in the order of the file's columns.

An event's time is the value of the first of the index's time fields that is a column of the file, or a member of a struct in it. In a file that has none of them, its first timestamp column gives the time, so a file of OpenTelemetry logs takes its `Timestamp` without settings. A row without a value there gets the time the load began, and so does a timestamp outside the years 1677 to 2262, which a time in nanoseconds cannot hold. The column that gives the time stays a field of its own, except a column named `_time`, and queries see its text as before. The store keeps the text of timestamp columns as numbers, and as differences from the event times where they follow them, so a column in `folded_into_time` takes next to no space. Free-text search does not look at the index's [time fields](../ppl/search-and-types.md#lynxdb-behavior); a term or a `where` on one reads its values.

Files written by DuckDB, Apache Arrow and pyarrow, Polars, ClickHouse, Spark and parquet-mr load, uncompressed or compressed with snappy, gzip, zstd, LZ4 (both the Hadoop framing of the `LZ4` codec and `LZ4_RAW`) or brotli, in data pages of version 1 or 2.

## POST /ingest/raw

Takes log text, one event per line. The index is the `X-Index` header, else the `index` query parameter, else `main`.

| Header | Default | Description |
|---|---|---|
| `X-Index` | `main` | Target index |
| `X-Source` | `http` | `source` of the text lines |
| `X-Source-Type` | `raw` | `sourcetype` of the text lines |
| `X-Host` | | `host` of the text lines |

Each header holds at most 256 characters; a longer one answers `400 VALIDATION_ERROR`.

- A line that is a JSON object (its first non-blank character is `{`) passes unchanged, without the labels.
- Any other line becomes an event with the line in `_raw`, the labels as `source`, `sourcetype` and `host`, and:
  - its timestamp as `_time`: the first time that starts at the beginning of the line or after a space, tab, quote, `[`, `(`, `>` or `=` within its first 100 bytes. A time is written in one of three forms, its seconds with or without a fraction after a point or a comma:
    - RFC 3339, with `T` or a space between date and time, and `Z`, an offset with or without a colon, or no zone, which is UTC: `2026-11-17T08:00:00Z`, `2026-11-17T08:00:00.123+01:00`, `2026-11-17 08:00:00,123`;
    - syslog, using the latest occurrence at or before receipt in UTC: `Nov 17 08:00:00`, `Nov  7 08:00:00`;
    - access log: `17/Nov/2026:08:00:00 +0000`.

    A line without one gets the time it arrived;
  - its `key=value` pairs as fields. Integers, decimals and `true`/`false` keep their type, so `status>=500` compares numbers.
- Syslog messages also yield the [syslog fields](../configuration/syslog.md#extracted-fields). `X-Host` overrides the host in the message.
- Blank lines are skipped. A line longer than 1 MiB ends the request.

```bash
curl -s -X POST localhost:3100/api/v1/ingest/raw \
  -H 'X-Index: rawdemo' \
  -H 'X-Source: api-gateway' \
  -H 'X-Host: gw-01' \
  --data-binary $'2026-11-17T08:00:00.000Z level=warn path=/api/users latency_ms=812 slow request\n{"level":"info","msg":"json passes unchanged"}\n'
```

```json
{"data": {"accepted": 2, "failed": 0, "expired": 0}}
```

The two events read back as:

```json
{"_raw": "2026-11-17T08:00:00.000Z level=warn path=/api/users latency_ms=812 slow request", "_time": "2026-11-17T08:00:00Z", "host": "gw-01", "latency_ms": 812, "level": "warn", "path": "/api/users", "source": "api-gateway", "sourcetype": "raw"}
{"_time": "2026-11-17T15:46:41.906133Z", "level": "info", "msg": "json passes unchanged"}
```

Pipe command output the same way:

```bash
kubectl logs deploy/api --since=1h | \
  curl -s -X POST localhost:3100/api/v1/ingest/raw \
    -H 'X-Source: api-gateway' \
    --data-binary @-
```

When the body is cut off, by `ingest.max_body_size` or by a line over 1 MiB, after some events were stored, the response is `200` with `truncated: true` and a `warning`. When nothing was stored, it answers `400 INVALID_REQUEST`.

## GET /indexes

Lists the indexes with what they hold:

```bash
curl -s localhost:3100/api/v1/indexes
```

```json
{
  "data": {
    "indexes": [
      {"name": "backend", "events": 26, "bytes": 3978, "filter_bytes": 128, "ngram_bytes": 64, "parts": 1, "merges_running": 0, "runs_to_merge": 0, "first_event": "2026-02-10T08:12:03.045Z", "last_event": "2026-02-10T10:45:00.5Z", "sort_key": [], "time_fields": ["_time", "timestamp", "@timestamp", "time", "ts"], "partition": "1d", "retention": "7d", "retention_size": "0", "part_dictionary": false, "word_index": true, "ngram_filter": true},
      {"name": "main", "events": 1000, "bytes": 46638, "filter_bytes": 1024, "ngram_bytes": 512, "parts": 2, "merges_running": 0, "runs_to_merge": 2, "first_event": "2025-01-15T08:00:00.105Z", "last_event": "2026-11-17T15:43:40.839562Z", "sort_key": [], "time_fields": ["_time", "timestamp", "@timestamp", "time", "ts"], "partition": "1d", "retention": "7d", "retention_size": "0", "part_dictionary": false, "word_index": true, "ngram_filter": true}
    ]
  }
}
```

| Field | Description |
|---|---|
| `name` | Index name |
| `events` | Events stored |
| `bytes` | Size of the index's files |
| `filter_bytes` | Part of `bytes` used by all token-filter pages |
| `ngram_bytes` | Part of `filter_bytes` used by 4-gram and character-fallback filters |
| `parts` | Columnar files the index holds |
| `folded_into_time` | Sorted names of timestamp columns whose values all equal `_time` rounded down to one unit per column, including buffered events. Absent when none qualify. |
| `merges_running` | Merges of the index's files under way |
| `runs_to_merge` | Sorted runs that background merging is still to merge, those of a past partition that waits for events to stop arriving included; the index is quiet when this and `merges_running` are both 0 |
| `writes_by_tier` | What the parts written since the index was opened held, by tier: `tier` 0 for the runs that flushes write and higher for merges, with every tier above 7 counted as 7; `parts`, `rows` and `blocks`; `blocks_copied`, the blocks a merge took over as their source stored them; `blocks_listed`, those whose lists of words were built. Absent before the first write |
| `first_event`, `last_event` | Times of the earliest and latest event; absent for an index without stored events |
| `retention` | Effective age limit for this index. `0s` disables age-based expiry. |
| `retention_override` | Explicit age limit, including `0s`. Absent when the index follows the server default. |
| `max_time_range_override` | Explicit query time range limit, including `0s`. Absent when the index follows `query.max_time_range`. |
| `sort_key`, `time_fields`, `partition`, `retention_size`, `part_dictionary`, `word_index`, `ngram_filter` | The settings of the index, see [`PUT /indexes/{index}`](#put-indexesindex) |

For example, `"folded_into_time": ["Timestamp", "TimestampTime"]` can mean that `Timestamp` equals the event time and `TimestampTime` gives it in whole seconds. The rule covers Parquet timestamps and dates and RFC 3339 strings from any ingest route. Missing and null values do not count. A conflicting value removes the column while that event remains in the index. Older parts without this metadata cannot confirm a column they contain until rewritten.

Query an index with `source=<name>`:

```bash
curl -s localhost:3100/api/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"q": "source=backend | stats count() by level"}'
```

## GET /indexes/\{index\}

Describes one index as an entry of [`GET /indexes`](#get-indexes) does:

```bash
curl -s localhost:3100/api/v1/indexes/bluesky
```

```json
{"data": {"name": "bluesky", "events": 2, "bytes": 889, "filter_bytes": 64, "ngram_bytes": 32, "parts": 1, "merges_running": 0, "runs_to_merge": 0, "first_event": "2024-11-21T16:25:49.000167Z", "last_event": "2024-11-21T16:25:49.00028Z", "sort_key": ["kind", "commit.operation", "commit.collection", "did"], "time_fields": ["time_us"], "partition": "1d", "retention": "7d", "retention_size": "0", "part_dictionary": false, "word_index": true, "ngram_filter": true}}
```

An index that does not exist answers `404 NOT_FOUND`.

## PUT /indexes/\{index\}

Creates an index with settings of its own, before any event arrives. Declare as the sort key the fields that the queries of the index filter and group by, the most selective last, so that its files are written in that order:

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/bluesky \
  -H 'Content-Type: application/json' \
  -d '{"sort_key": ["kind", "commit.operation", "commit.collection", "did"], "time_fields": ["time_us"], "partition": "1d"}'
```

```json
{"data": {"name": "bluesky", "events": 0, "bytes": 0, "filter_bytes": 0, "ngram_bytes": 0, "parts": 0, "merges_running": 0, "runs_to_merge": 0, "sort_key": ["kind", "commit.operation", "commit.collection", "did"], "time_fields": ["time_us"], "partition": "1d", "retention": "7d", "retention_size": "0", "part_dictionary": false, "word_index": true, "ngram_filter": true}}
```

| Setting | Default | Value |
|---|---|---|
| `sort_key` | `storage.sort_key` | Up to 32 field paths whose values order the rows of the index, the first the most significant; `[]` orders them by time |
| `time_fields` | `storage.time_fields` | Up to 32 field paths whose value becomes the time of an event, tried in their order |
| `partition` | `storage.partition` | The span of time whose events are kept apart, from `1m` to `366d`, such as `1h` or `1d`; retention drops whole partitions |
| `retention` | Server `retention` | Age limit such as `365d` or `6h`. Set `0` to disable age-based expiry. Size limits still apply. |
| `retention_size` | `0` | Maximum committed part bytes for this index, as bytes or a size such as `20gb`. Zero disables the index limit. [Size retention](../operations/retention.md#limit-storage-by-size) can remove the last partition. |
| `max_time_range` | Server `query.max_time_range` | Widest query time span allowed for scans reading this index, such as `90d` or `6h`. Set `0` to disable the limit for this index. |
| `part_dictionary` | `storage.part_dictionary` | `true` keeps one dictionary per part for the string columns whose values repeat across its blocks, `false` none; see [Part dictionary](../configuration/storage.md#part-dictionary) for what it costs and gains |
| `word_index` | `storage.word_index` | `true` keeps in each block lists of the rows of the frequent words of large text columns, `false` none; see [Word index](../configuration/storage.md#word-index) |
| `ngram_filter` | `storage.ngram_filter` | `true` keeps per-block 4-gram (and high-entropy character) filters for substring, wildcard and regex pruning, `false` none; see [N-gram filter](../configuration/storage.md#n-gram-filter) |

Every setting is optional, and the body may be left out. A field path names a nested member by its path, such as `commit.collection`; it has no empty segment and no control character, and a list names it once.

A new index returns `201`. For an existing index, `PUT` returns `200` if all supplied settings match or `409 CONFLICT` if any differ. Use [PATCH](#patch-indexesindex) to change retention.

```json
{"error": {"code": "CONFLICT", "message": "columnar: the index exists with other settings: index bluesky has sort_key [kind commit.operation commit.collection did], not [did]", "suggestion": "Use PATCH to change retention. Other settings require a new index."}}
```

It needs `ingest` or `admin` scope when authentication is on.

## PATCH /indexes/\{index\}

Change mutable policy overrides (`retention` and/or `max_time_range`) of an existing index without restarting the server. With authentication on, this requires `admin` scope.

```bash
curl -s -X PATCH localhost:3100/api/v1/indexes/audit \
  -H 'Content-Type: application/json' \
  -d '{"retention":"365d","max_time_range":"90d"}'
```

Send `retention`, `max_time_range`, or both. Use `0` to disable a limit for the index or `null` to resume following the server setting. A successful request returns `200` with the updated [index](#get-indexesindex). A missing index returns `404 NOT_FOUND`.

New ingest requests use the updated limit immediately. Shortening it permanently removes expired partitions on the next [retention pass](../operations/retention.md#how-retention-works).

## DELETE /indexes/\{index\}

Permanently remove the index, its events and its settings. With authentication on, this requires `admin` scope. Stop writers first if the index should stay deleted.

```bash
curl -s -X DELETE localhost:3100/api/v1/indexes/old-staging
```

```json
{"data":{"index":"old-staging","events":26,"bytes":3978}}
```

The `200` response counts buffered and committed events. `bytes` counts committed part files, as in [GET /indexes](#get-indexes). A missing index returns `404 NOT_FOUND`.

Running queries keep their snapshots. Disk space for open parts becomes available when the last reader releases them. New queries see a missing index. As with any absent index, an explicit source name returns `404` except for `main`, which reads as empty. Ingesting a new event under the same name creates an index with server defaults.

## POST /indexes/\{index\}/compact

Writes the events ingested so far, merges the files of every partition of the index into one sorted run, and answers when that is done. Background merging gets there too, but only after a partition has gone without new events for a while; call this at the end of a bulk load so that the queries that follow read merged files. The request takes as long as the merge; queries that run meanwhile read the files as they were until the merge commits. It needs `ingest` or `admin` scope when authentication is on.

```bash
curl -s -X POST localhost:3100/api/v1/indexes/main/compact
```

```json
{"data": {"index": "main", "parts_before": 6, "parts": 1, "bytes_before": 48210, "bytes": 46638, "seconds": 0.08}}
```

| Field | Description |
|---|---|
| `parts_before`, `bytes_before` | Files and their size once the pending events were written |
| `parts`, `bytes` | Files and their size after the merge |
| `seconds` | Time the request took, the write of the pending events included |

An index that does not exist answers `404 NOT_FOUND`; a server that is shutting down answers `503 SHUTTING_DOWN` and leaves the files as they were.

## Partition management

List the nonempty partitions of an index in ascending event-time order. The server flushes buffered events for that index before listing them. While disk space is low, the list covers only committed parts. Queries still include buffered events.

```bash
curl -s localhost:3100/api/v1/indexes/web/partitions
```

```json
{"data":{"partitions":[{"start":"2026-10-01T00:00:00Z","end":"2026-10-02T00:00:00Z","events":1000,"bytes":46638,"parts":2}]}}
```

Each interval includes `start` and excludes `end`. The `bytes` field counts the live part files in that interval. An empty index returns `{"data":{"partitions":[]}}`. Use the exact start returned by the server for a drop or detach. A date alone means midnight UTC.

| Method and path (under `/api/v1`) | Request body | Result |
|---|---|---|
| `GET /indexes/{index}/partitions` | | List partitions |
| `DELETE /indexes/{index}/partitions/{start}` | | Permanently remove the partition |
| `POST /indexes/{index}/partitions/{start}/detach` | `{"to":"/mnt/archive/web-20261001"}` | Write the archive and remove the partition |
| `POST /indexes/{index}/partitions/attach` | `{"from":"/mnt/archive/web-20261001"}` | Copy the archived parts into the index |

Each successful change returns `200` with a single partition in `data`, including its event and byte totals. Existing queries retain their snapshots. New queries see the entire change at once. Disk space occupied by removed parts becomes available after their last reader releases them. Later ingest can create a new partition for the same interval.

Archive paths are absolute paths on the server outside its data directory. Detach needs a new directory name in an existing, writable parent. Attach preserves the archive and requires a target index with matching `partition`, `sort_key`, `time_fields` and `part_dictionary`. Create the index before attaching on another server. The normal retention policy applies to imported partitions.

With authentication on, listing requires `query` or `admin`. All three changes require `admin`. A missing index or partition returns `404`. An occupied interval, incompatible settings or an existing detach destination returns `409`. A malformed archive or an unaligned start returns `400`.

## Errors

| HTTP | Code | When |
|---|---|---|
| 400 | `VALIDATION_ERROR` | An invalid index name or index setting, an `X-Index`, `X-Source`, `X-Source-Type` or `X-Host` header longer than 256 characters, `binary_as_string` other than `true` or `false`, or `cores` other than a positive integer |
| 400 | `INVALID_JSON` | Invalid index settings object in `PUT` or `PATCH /indexes/{index}` |
| 400 | `INVALID_REQUEST` | The body could not be read, or a Parquet body is not a file that loads; nothing of it was stored |
| 400 | | The `Content-Encoding` is not `gzip`, `zstd` or `snappy`: `{"error": {"type": "invalid_request", ...}, "status": 400}` |
| 401 | `AUTH_REQUIRED`, `INVALID_TOKEN` | Missing or wrong credentials |
| 403 | `FORBIDDEN` | The key lacks `ingest` scope |
| 404 | `NOT_FOUND` | `GET /indexes/{index}` or `POST /indexes/{index}/compact` names an index that does not exist |
| 409 | `CONFLICT` | `PUT /indexes/{index}` asks for other settings than the index has |
| 413 | `INVALID_REQUEST` | The body of `POST /ingest`, sent without `Content-Length`, grows past `ingest.max_body_size` |
| 413 | | The body is over its size limit: `{"error": {"type": "request_body_too_large", ...}, "status": 413}`, with a `reason` that names the setting |
| 422 | `MERGE_MEMORY_LIMIT` | A compaction or Parquet load needs more than [`storage.merge_memory`](../configuration/storage.md#merge-memory) even with no other merges running |
| 429 | `TOO_MANY_REQUESTS` | The per-IP rate limit (`http.rate_limit`) was hit |
| 503 | `LOW_DISK_SPACE` | Ingest paused for low disk space. Retry after `Retry-After`. |
| 503 | `SHUTTING_DOWN` | The server is stopping; retry after `Retry-After` |
| 500 | `INTERNAL_ERROR` | The events could not be stored |

## Related

- [`lynxdb ingest`](../cli/ingest.md): send files and pipes, Parquet files included
- [Compatibility endpoints](./compatibility.md): Elasticsearch, Splunk HEC, OTLP
- [Ingest data guide](../guides/ingest-data.md)
- [Ingest configuration](../configuration/ingest.md)
