---
sidebar_position: 2
title: lynxdb query
sidebar_label: query
description: Run PPL or SQL queries against a LynxDB server, local files, standard input, or S3 Parquet and Iceberg lakes.
---

# query

Run a [PPL](../ppl/overview.md) query against a server, local files, standard input, or an external S3 Parquet or Iceberg lake. Use `--sql` or `--lang sql` to run a [SQL](../sql/overview.md) query instead.

```
lynxdb query '<PPL query>' [flags]
lynxdb query --file <path|glob|-> '<PPL query>' [flags]
lynxdb query --lake <uri> '<PPL query>' [flags]
lynxdb query --sql '<SQL query>' [flags]
```

**Alias:** `q`

A PPL server query starts with a source, for example `source=main`, and continues with `| command` stages:

```bash
lynxdb query 'source=main level=ERROR | stats count() as errors by host | sort - errors'
```

Quote the query with single quotes so the shell leaves `|`, `>` and double-quoted strings alone. Several arguments are joined with spaces into one query.

To show the 20 newest errors from the last hour, run:

```bash
lynxdb query --since 1h 'source=main level=ERROR | head 20'
lynxdb query --file access.ndjson --since 1h 'source=main level=ERROR | head 20'
```

Both modes use descending event time for a search. Use `sort` to select another order.

## Flags

| Flag | Short | Default | Modes | Description |
|------|-------|---------|-------|-------------|
| `--since` | `-s` | | all | Read events from this time until now: `15m`, `-1h`, `1d@d`, `@d`, `2026-11-24` |
| `--from` | | | all | Start of the time range, inclusive: `-1h`, `-1d@d`, `@d`, `now`, `2026-11-24T09:00:00Z` |
| `--to` | | | all | End of the time range, exclusive, in the forms of `--from` |
| `--timeout` | | `6m` for remote queries, none locally | all | Client deadline for the whole query. An explicit value also requests a server execution limit. |
| `--copy` | | `false` | server | Copy the result rows to the clipboard as TSV |
| `--sql` | | `false` | all | Run SQL instead of PPL (shorthand for `--lang sql`) |
| `--lang` | | `ppl` | all | Query dialect: `ppl`, `sql`, or `auto` |
| `--file` | `-f` | | local | Query a file or glob pattern, or standard input for `-`, in process |
| `--input-format` | | `auto` | local | Read `text`, `json`, `ndjson`, `csv`, `tsv` or `parquet`. Cannot be combined with `--raw` |
| `--raw` | | `false` | local | Do not detect a log format while loading |
| `--binary-as-string` | | `false` | local, lake | Read binary Parquet columns without a string annotation as UTF-8 text instead of hex |
| `--source` | | file path or `stdin` | local | `source` field of the loaded text lines |
| `--sourcetype` | | | local | `sourcetype` field of the loaded text lines |
| `--lake` | | | lake | Query an external S3 Parquet prefix or Apache Iceberg table URI directly |
| `--index-prefix` | | | lake | Shadow S3 prefix containing `.lxidx` sidecars and manifest for `--lake` (mutually exclusive with `--index-dir`) |
| `--index-dir` | | | lake | Local directory containing `.lxidx` sidecars and manifest for `--lake` (mutually exclusive with `--index-prefix`) |
| `--no-sidecar` | | `false` | lake | Disable `.lxidx` sidecars and scan raw Parquet directly |
| `--output` | `-o` | | all | Write the result rows to a file instead of stdout; a name ending in `.parquet` writes [Parquet](./output-formats.md#parquet) unless `--format` names another format |
| `--analyze` | | `false` | all | Print an execution profile instead of the statistics line |
| `--fail-on-empty` | | `false` | all | Exit with code 6 when the query returns no rows |
| `--explain` | | `false` | all | Print the compiled plans and exit without running the query |

Ctrl+C and `SIGTERM` cancel a running query and exit with code 130. Both server and client timeouts exit with code 5. The CLI prints the server’s `QUERY_TIMEOUT` message for inline and polled queries. If the CLI deadline expires first, it closes the request or cancels the job by ID and reports the outcome. If the connection fails before the handle arrives, the CLI cannot confirm the final job state.

`--copy` fails on local queries.

### Time range

`--since`, `--from` and `--to` select events by their time, in `[from, to)`. Each takes one of these forms:

- `now`.
- A relative time, a count of `s`, `m`, `h`, `d` or `w` back from now: `-15m`, `-1h`, `-7d`, `-2w`.
- A snap, which truncates a relative time or now to the start of a unit in UTC: `-1d@d` is the start of yesterday, `@d` the start of today, `@h` the start of this hour, `@w` the start of this week, a Monday.
- A date or time: `2026-11-24`, `2026-11-24 09:00`, `2026-11-24 09:00:00`, `2026-11-24T09:00:00`, `2026-11-24T09:00:00Z`, `2026-11-24T09:00:00.250+01:00`. A time without a zone is UTC.

`--since` also reads a relative time without its leading `-`: `--since 15m` is `--since -15m`, and `--since 1d@d` is `--since -1d@d`.

| Flags | Events read |
|---|---|
| `--since X` | From X until now |
| `--from X` | From X until now |
| `--to Y` | Every event before Y |
| `--from X --to Y` | From X until Y; none when X equals Y |
| none | All time, unless the query sets its own range with `earliest=` and `latest=`, or `default_since` of [`.lynxdbrc`](./overview.md#project-defaults-lynxdbrc) sets one for a server query |

`--since` together with `--from` or `--to`, a value in none of these forms, `--from` after `--to`, and a start after now (`--since`, `--from` alone or `default_since`) fail before any input loads or any request is sent, with exit code 2 and a message that names the flag or `default_since`:

```bash
lynxdb query --file access.log --since 15m --from -1h 'stats count()'
```

```
  ✖ ERROR: --since and --from cannot be used together
```

In server mode, relative times and snaps go to the server as text, so the server resolves them on its own clock. On a local query they count back from the moment the input finished loading, so lines without a timestamp, which take their load time, fall inside `--since 1m` or `--from -1m`.

## Server mode

Without `--file` or `--lake`, `lynxdb query` normally sends PPL to `POST /api/v1/query` or SQL to `POST /api/v1/sql` on the server named by `--server` (see [Query API](../api/query.md) and [SQL HTTP](../sql/http-and-system-tables.md)). Streaming and native Parquet exports use separate API endpoints (see [Output Formats](./output-formats.md)). It never reads standard input in server mode, so it behaves the same in a terminal, a pipeline, a CI step or a cron job.

```bash
lynxdb query 'source=main status>=500 | top 10 path' --since 24h
lynxdb query 'source=main | stats count() by host' \
  --from 2026-01-15T00:00:00Z --to 2026-01-16T00:00:00Z
lynxdb query 'source=main | stats count() by host' --from -1d@d --to @d
lynxdb query 'source=main level=ERROR | stats count()' --from 2026-01-15T08:00:00Z
lynxdb q 'source=main | timechart span=5m count() by level' --since 1h
```

Without `--timeout` the CLI sends no execution override. The server defaults to [`query.timeout`](../configuration/query.md) of `5m`. For example, `--timeout 10s` shortens both limits. A longer flag cannot extend the server limit.

A query sees events acknowledged before it started, including buffered events. Every query runs on the server as a job. The server answers inline when the job finishes within the requested wait (up to 30 seconds or the CLI timeout, whichever is shorter). Otherwise it answers with the job handle, and the CLI polls the job and prints the result when it finishes, until `--timeout` expires. `lynxdb jobs` lists the jobs.

When the server cannot be reached and standard input is not a terminal, the connection error also shows the same query with `--file -`, in case the input was meant to be queried.

## Local mode: files and stdin

With `--file`, the CLI runs the query without a server; `--file -` reads standard input:

1. It compiles the query first, so a query that does not compile fails before any input is read.
2. For uncompressed local Parquet files, it can scan the files directly. Otherwise it opens a temporary database and loads the input into `main`.
3. It runs the query in process, prints the result, and removes any temporary database directory.

```bash
lynxdb query --file access.log 'stats count() by status'
lynxdb query --file '/var/log/app/*.log' 'level=ERROR | stats count() by source'
cat app.log | lynxdb query --file - 'where response_time > 500 | stats count() by path'
zcat archive.log.gz | lynxdb 'status>=500 | top 10 path'
```

`--file` takes a path, a glob pattern or `-`; quote a glob so the shell does not expand it. `lynxdb '<query>'`, a query with no command, is short for `lynxdb query --file - '<query>'`; it fails when standard input is a terminal.

A local query may leave out the source; it then reads `main`, the index the input is loaded into:

- A query that starts with `|`, such as `| where status >= 500`, runs as `source=main | where status >= 500`.
- A query whose first word names a command, such as `stats count() by host`, runs as `source=main | stats count() by host`.
- Otherwise the leading words are search terms: `level=ERROR timeout | stats count()` runs as `search source=main level=ERROR timeout | stats count()`.

A leading word that is a misspelled command (`wher`) or an unsupported Splunk command (`tail`) fails with `unknown command`; prefix it with `search` or quote it (`"tail"`) to search for the word itself. A server query has no default source, and a `|` at the start of any query must be followed by a command: `| tstats count` fails with `unknown command "tstats"`.

The CLI detects the input format separately for each file. Use `--input-format` for standard input or to override detection. `--format` selects the output.

```bash
lynxdb query --file people.csv 'stats avg(age)'
cat people.tsv | lynxdb query --file - --input-format tsv --format json 'stats avg(age)'
```

Files ending in `.csv` or `.tsv` use the first row as field names. Each later row becomes one event, with numbers and empty cells handled as in [CSV ingest](./ingest.md#csv). JSON arrays yield one event per element. A JSON object can span several lines. Use [`--input-format json`](./ingest.md#json) for a mix of compact and multiline objects on standard input. For these formats and NDJSON, `--source` and `--sourcetype` fill missing fields.

For text input, the CLI extracts fields while loading each line.

- A line that is a JSON object is stored as it is: its members become fields, and the first of the [time fields](../configuration/storage.md#event-time) it holds becomes its time. It has no `_raw`.
- Any other line becomes an event with the line in `_raw`, the timestamp found in the line as its time (the load time when there is none), its `key=value` pairs as fields, and the fields `source` (the file path, `stdin` or `--source`) and `sourcetype` (`--sourcetype`, absent by default).
- The CLI samples up to 20 lines to detect a log format. When it finds Apache/Nginx combined log format or syslog, it extracts that format's fields from the text lines as well (for combined: `client_ip`, `ident`, `user`, `timestamp`, `request`, `method`, `uri`, `protocol`, `status`, `bytes`, `referer`, `user_agent`) and says so on stderr:

  ```
    ℹ Detected Combined (100% of lines); fields are extracted while loading. Use --raw to disable.
  ```

`--raw` turns format detection off; the timestamp and `key=value` extraction still apply. With detection on, the CLI also recognizes individual syslog messages in plain text. The same [line limit](./ingest.md#formats) applies to local queries and CLI ingest.

When every matching file starts with the Parquet magic bytes (`PAR1`), input format is `auto` or `parquet`, and no `--source` or `--sourcetype` override is set, the CLI scans Parquet directly without writing temporary native index parts. This does not depend on the filename extension. Mixed inputs and metadata overrides use the temporary [Parquet load](../api/ingest.md#parquet-files) path instead. A Parquet file wrapped in another compression format (for example, `.parquet.gz`) must be decompressed before querying; Parquet's internal compression is supported. Both paths can read only the columns needed by the query. Parquet columns retain their supported types; `--binary-as-string` reads binary columns without a string annotation as text instead of hex. `--source` and `--sourcetype` do not add fields to Parquet rows.

Use a file path or a glob for direct Parquet reads; standard input is handled by the temporary load path. Local gzip-compressed text or NDJSON is detected and decompressed automatically, for example:

```bash
lynxdb query --file access.ndjson.gz --sql 'SELECT service, count(*) AS n FROM main GROUP BY service'
```

```bash
lynxdb query --file 'otel/*.parquet' 'where SeverityNumber >= 17 | stats count() by ServiceName'
lynxdb query --file events.parquet 'level=error' -o errors.parquet
```

A local query prints statistics to stderr, so stdout carries only rows:

```bash
lynxdb query --file access.log --format csv 'stats count() by level' > levels.csv
```

## Lake mode

With `--lake`, the CLI queries an external S3 Parquet prefix or Iceberg table directly, without a running LynxDB server or loading the data into its native storage. Do not combine `--lake` with `--file`. The external source is `main` (the default source for PPL, `FROM main` in SQL).

See [SQL lake examples](../sql/getting-started.md#query-s3-parquet-and-iceberg-lakes) for URI and snapshot examples and [`index-lake`](./index-lake.md) for optional sidecar indexes. `--lake` is not a general-purpose reader for arbitrary remote gzip or NDJSON files.

## Plans: `--explain`

`--explain` compiles the query in the CLI and prints the logical plan, the optimized plan and the optimizer rules that fired. It reads no input and contacts no server. A local query that starts with `explain`, such as `explain level=ERROR | stats count()`, prints the same plans and reads no input either.

```bash
lynxdb query --explain 'source=main level=ERROR | stats count() as n by host | sort - n | head 3'
```

```
Logical plan:
Limit(3)
└─ Sort(n DESC NULLS LAST)
   └─ Project(n, host)
      └─ Aggregate(n = count() BY host)
         └─ Filter(level = "ERROR")
            └─ Scan(main)

Optimized plan:
TopN(3, n DESC NULLS LAST)
└─ Project(n, host)
   └─ Aggregate(n = count() BY host)
      └─ Filter(level = "ERROR")
         └─ Scan(main) columns=[_time, host, level] prune=level = "ERROR"

Optimizer rules:
  prune-scan x1
  sort-limit-to-topn x1
```

To see how the server plans a query, with its result type, cost class and the fields it reads, use [`lynxdb explain`](./explain.md). [Pipeline execution](../ppl/pipeline-execution.md) explains the operators in these plans.

## Profiles: `--analyze`

`--analyze` prints an execution profile to stderr after the rows, in place of the statistics line: the time spent in each phase and the total, and for a local query the rows loaded and returned.

```bash
lynxdb query 'source=main level=ERROR | stats count() by host' --analyze
lynxdb query --file access.log 'level=ERROR | stats count() by host' --analyze
```

```
  ══════ Query Profile ══════

  Phase Breakdown:
    parse             1µs     0%   █
    exec            187µs     0%   ████████████████████
    serialize        80µs     0%   ████████
                 ──────────
    total            39ms

  Rows:  1,000 scanned  →  5 results
```

With `--format json`, the profile is printed as JSON.

## Errors

A query that does not compile prints the query with a caret under the position and the compiler's message, then exits with code 4:

```bash
lynxdb query --file access.log 'source=main | where status >'
```

```ppl
  source=main | where status >
                              ^

  ✖ ERROR: syntax error at line 1, column 29: expected an expression
```

Unsupported commands and functions fail the same way, with a message that names what is missing. [PPL errors](../ppl/errors.md) lists every error code. [Exit codes](./overview.md#exit-codes) lists the other failures.

## Output

Rows go to stdout in the format chosen by `--format`; statistics, hints and warnings go to stderr.

A query can come back with warnings: what the query could not know to be an error, such as a field that none of the indexes it reads holds. The CLI prints each on its own `⚠` line after the rows, in server and local mode, unless `--quiet` is set. Warnings do not change the exit code.

- On a terminal, `auto` prints a table, or a bare value for a single-column, single-row result, followed by a footer with the row count and the time the query took. `--verbose` adds the full statistics block.
- When stdout is not a terminal, `auto` prints one JSON object per row and the statistics as one JSON line on stderr. `--no-stats` drops the statistics.

```bash
lynxdb query 'source=main | stats count() by host' --format csv > hosts.csv
lynxdb query 'source=main level=ERROR | fields _time, host, path' --since 1h | jq -r .path
lynxdb query 'source=main | stats count() as n by status | sort - n' --format table
lynxdb query 'source=main level=ERROR' --since 1h -o errors.parquet
```

[Output Formats](./output-formats.md) describes each format, and [Parquet](./output-formats.md#parquet) the column types of a Parquet file.

## Scripting

```bash
# Fail a CI step when errors appear
lynxdb query 'source=main level=ERROR' --since 15m --fail-on-empty --quiet > /dev/null \
  && echo "errors in the last 15 minutes"

# Pull rows from the server, then aggregate them locally
lynxdb query 'source=main status>=500 | fields _raw' --since 1h --format raw \
  | lynxdb 'stats count() by path'

# Copy a result to paste into a spreadsheet
lynxdb query 'source=main | stats count() by host' --copy
```

## See also

- [explain](./explain.md) for server-side plans
- [Search semantics](../ppl/search-and-types.md) for how `source=main error` and `field=value` terms match
- [PPL command guide](../ppl/command-guide.md)
- [Output Formats](./output-formats.md)
