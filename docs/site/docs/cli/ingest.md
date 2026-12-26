---
sidebar_position: 5
title: lynxdb ingest
sidebar_label: ingest
description: Send log lines, NDJSON, CSV, Elasticsearch bulk and Parquet files to a LynxDB server.
---

# ingest

`lynxdb ingest` sends files, or standard input, to a running server.

```bash
lynxdb ingest [file ...] [flags]
```

**Alias:** `i`

With no file, or with `-`, it reads standard input. A file may be a glob pattern, such as `'otel/part_*.parquet'`; quote it so the shell does not expand it. On a terminal it shows a progress bar for a file and a running count for standard input. To query a file without a server, use [`lynxdb query --file`](./query.md#local-mode-files-and-stdin) instead.

## Formats

`--format` names the input format:

| Format | Input | Sent to |
|--------|-------|---------|
| `text` | Log lines. The server keeps a JSON object line as it is and turns every other line into an event with its text in `_raw`, its timestamp and its `key=value` fields. | `POST /api/v1/ingest/raw` |
| `json` | An array or a sequence of objects, including multiline objects. | `POST /api/v1/ingest`, one object per event |
| `ndjson` | One JSON object per line, stored as it is. | `POST /api/v1/ingest` |
| `csv` | A header row, then one row per event. | `POST /api/v1/ingest`, one JSON object per row |
| `esbulk` | An Elasticsearch bulk request body: action and document lines. | `POST /_bulk` |
| `parquet` | A Parquet file, sent in one request and loaded whole or not at all. | `POST /api/v1/ingest` |
| `auto` | The default: picks one of the above. | |

`auto` takes input that starts with the bytes of a Parquet file as Parquet, whatever its name. Otherwise it goes by the file extension first: `.ndjson` and `.jsonl` are NDJSON, `.csv` is CSV, and `.tsv` is CSV with a tab delimiter. Otherwise the first non-empty line decides: an Elasticsearch bulk action line, such as `{"index":{"_index":"web"}}`, means `esbulk`, an array or the start of a multiline object means `json`, and a complete object means `json` in a `.json` file or `ndjson` elsewhere. Other input is text. On a terminal the CLI says which format it picked.

The CLI skips a line longer than 1 MiB (1,048,576 bytes excluding the line ending) and warns on stderr with the file name and line number. It skips the affected CSV row, JSON record or bulk action with its document. A CSV header must fit the limit. A JSON array can hold many small elements on one line. The CLI limit is fixed.

The server takes the time of a JSON, NDJSON, CSV or bulk event from the first of its [time fields](../configuration/storage.md#event-time) the event holds; the CLI does not parse timestamps.

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--format` | `auto` | Input format: `auto`, `text`, `json`, `ndjson`, `csv`, `esbulk`, `parquet` |
| `--index` | `main` | Target index; it is created by its first events. For `esbulk`, the index of the actions that name none |
| `--source` | | `source` of the events: every text line, and each JSON, NDJSON or CSV event that has no `source` (`default_source` in `.lynxdbrc` applies when the flag is absent) |
| `--sourcetype` | | `sourcetype` of the events, applied like `--source` |
| `--delimiter` | `,` | CSV field delimiter, one character; `'\t'` for tab |
| `--batch-size` | `5000` | Lines, rows or bulk actions per request, from 1 to 1,000,000; a Parquet file is one request |
| `--binary-as-string` | `false` | Read binary Parquet columns without a string annotation as UTF-8 text instead of hex |
| `--cores` | `0` | The most cores the server keeps busy loading a Parquet file, decoding and writing together; `0` means all of them |

A flag that does not apply to the input fails the command: `--delimiter` on input that is not CSV, `--binary-as-string` and `--cores` on input that is not Parquet, and `--source` or `--sourcetype` on Elasticsearch bulk or Parquet input. On `ingest`, `--format` names the input format; the global output `--format` does not apply.

## Text

Empty lines are skipped. The CLI sends `--index`, `--source` and `--sourcetype` as the `X-Index`, `X-Source` and `X-Source-Type` headers; without them the server uses `main`, `http` and `raw`. A JSON object line is stored unchanged, without `source` or `sourcetype`.

```bash
lynxdb ingest access.log
lynxdb ingest access.log --source web-01 --sourcetype nginx
cat app.log | lynxdb ingest --source app
zcat archive.log.gz | lynxdb ingest --sourcetype nginx
kubectl logs deploy/api --since=1h | lynxdb ingest --source k8s-api
lynxdb ingest huge.log --batch-size 20000
```

## JSON

An array such as `[{"age":25},{"age":30}]` gives two events. Elements that are not objects become events with a single `value` field. A sequence of objects also gives one event per object, even when an object spans several lines. For standard input, use `--format json` when the first object fits on one line and later objects span several lines.

```bash
lynxdb ingest people.json --format json --index people
lynxdb query 'source=people | stats avg(age)'
```

The CLI sends events in batches. A JSON syntax error stops the file. Batches already accepted by the server stay stored.

## NDJSON

Each line is sent as it is. With `--source` or `--sourcetype`, the CLI adds those members to each object that lacks them. A line that is not a JSON object is counted as failed by the server.

With this `events.ndjson`:

```json
{"timestamp":"2026-01-15T08:00:00Z","host":"web-01","status":200,"user":"alice"}
{"timestamp":"2026-01-15T08:00:05Z","host":"web-02","status":503,"user":"bob","source":"lb"}
```

```bash
lynxdb ingest events.ndjson --index demo --source api
lynxdb query 'source=demo | fields _time, host, status, source'
```

```json
{"_time":"2026-01-15T08:00:00Z","host":"web-01","source":"api","status":200}
{"_time":"2026-01-15T08:00:05Z","host":"web-02","source":"lb","status":503}
```

## CSV

The first row names the fields. Each later row becomes a JSON object with one member per non-empty column: a value written as a JSON number, such as `19.90` or `-3`, is a number, and any other value, including `02134`, is a string. `--source` and `--sourcetype` set those members on rows without such a column. A row that does not parse stops the command with an error.

With this `orders.csv`:

```text
timestamp,order_id,amount,country,note
2026-01-15T08:00:00Z,1001,19.90,DE,
2026-01-15T08:01:00Z,1002,5,US,"gift, wrapped"
```

```bash
lynxdb ingest orders.csv --index orders --sourcetype shop
lynxdb query 'source=orders | fields _time, order_id, amount, country, note, sourcetype'
```

```json
{"_time":"2026-01-15T08:00:00Z","amount":19.9,"country":"DE","order_id":1001,"sourcetype":"shop"}
{"_time":"2026-01-15T08:01:00Z","amount":5,"country":"US","note":"gift, wrapped","order_id":1002,"sourcetype":"shop"}
```

```bash
lynxdb ingest export.tsv
lynxdb ingest export.txt --format csv --delimiter ';'
```

## Elasticsearch bulk

Action and document lines, as the Elasticsearch `_bulk` API takes them or as tools export them, go to the server's [Elasticsearch-compatible endpoint](../api/ingest.md). Each `index` or `create` action's `_index` names the index of its document; `--index` names the index of the actions that name none (`POST /{index}/_bulk`), and `main` is used without it. The server stores each document unchanged and rejects `update` and `delete` actions; the CLI counts rejected actions as failed.

```bash
lynxdb ingest dump.json --format esbulk
lynxdb ingest dump.json --index archive
```

## Parquet

A Parquet file goes to the server in one request, which answers once the file has loaded: its events become visible together, and a file that does not load stores none of them. Each row becomes an event and each column a field, with the types that [the Ingest API](../api/ingest.md#parquet-files) lists; the server takes each event's time from its time fields, or from the file's first timestamp column when it has none of them. The server's `ingest.max_body_size` must be at least the size of the file.

On a server that answers queries while it loads, `--cores` leaves it the other cores: `--cores 8` on a 32-core server keeps at most 8 busy with the load.

```bash
lynxdb ingest 'otel/part_*.parquet' --index otel_logs
lynxdb ingest 'otel/part_*.parquet' --index otel_logs --cores 8
lynxdb ingest traces.parquet --binary-as-string
cat export.parquet | lynxdb ingest --index archive
```

When some rows held values of one field under a dotted name and a nested path, the summary names those fields: each such row keeps all of the values as an array.

## Several files

With several files, or a glob pattern that matches several, the CLI sends them one after another and prints a summary for each and one for all. A file that fails does not stop the others: the CLI goes on, then lists the files that failed and exits with code 1. A Parquet file that failed stored nothing, so sending the failed files again stores no event twice.

## Events that were not stored

The server reports, per batch, how many events it accepted, how many failed, such as an NDJSON line that is not a JSON object, and how many expired: events older than the server's [retention](../configuration/storage.md), which it does not store. The summary line counts accepted events. When any failed or expired, a warning on stderr follows it:

```text
  ✔ Ingested 997 events in 3ms (277,178 events/sec)
  ⚠  3 of 1,000 events were not stored: 1 failed, 2 expired (older than the server's retention).
```

A second warning counts the events dropped when the server cut a request body at `ingest.max_body_size`; reduce `--batch-size` or raise the limit. `--quiet` drops the summary and the warnings; the exit code is 0 either way.

## See also

- [Ingest API](../api/ingest.md)
- [query](./query.md) to query what you loaded
- [server](./server.md) for the syslog, OTLP, Elasticsearch and HEC receivers
