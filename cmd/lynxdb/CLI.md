# LynxDB CLI Reference

`lynxdb` is one binary: the LynxDB server and its command-line client. Queries are written in OpenSearch PPL (Piped Processing Language) and compiled by `pkg/query`.

```
lynxdb [command] [flags]
```

User documentation lives in `docs/site/docs/cli/`; the query language is described in `docs/site/docs/ppl/`.

## Contents

- [Global flags](#global-flags)
- [Connection settings](#connection-settings)
- [Root command](#root-command)
- Query: [query](#query), [explain](#explain), [fields](#fields)
- Load data: [ingest](#ingest), [index-lake](#index-lake)
- Server: [server](#server)
- Inspect: [status](#status), [indexes](#indexes), [jobs](#jobs)
- Manage partitions: [partitions](#partitions)
- Authentication: [login](#login), [logout](#logout), [auth](#auth)
- Configuration: [config](#config)
- Utilities: [version](#version), [completion](#completion)
- [Output formats](#output-formats)
- [Exit codes](#exit-codes)
- [Signals](#signals)

## Global flags

Persistent flags on the root command (`root.go`):

| Flag | Short | Default | Env var | Description |
|------|-------|---------|---------|-------------|
| `--server` | | `http://localhost:3100` | `LYNXDB_SERVER` | Server address |
| `--token` | | | `LYNXDB_TOKEN` | API key for authentication |
| `--profile` | `-p` | | `LYNXDB_PROFILE` | Connection profile name |
| `--config` | | | | Config file path (`LYNXDB_CONFIG` when unset) |
| `--format` | `-F` | `auto` | | `auto`, `json`, `ndjson`, `table`, `markdown`, `csv`, `tsv`, `raw`, and `parquet` for `query` |
| `--quiet` | `-q` | `false` | | Suppress non-data output, including error messages |
| `--verbose` | `-v` | `false` | | Show extra detail |
| `--no-stats` | | `false` | | Suppress query statistics |
| `--no-color` | | `false` | | Disable colored output |
| `--theme` | | `auto` | | Human output theme: `auto`, `dark`, `light`, `plain` |
| `--compact` | | `false` | | Compact human output |
| `--max-rows` | | `0` | | Maximum rows in human table output (`0` = all) |
| `--max-width` | | `0` | | Maximum width of human table output (`0` = terminal width) |
| `--null-value` | | | | Placeholder for null or empty values in human table output |
| `--debug` | | `false` | | Debug logging to stderr |
| `--tls-skip-verify` | | `false` | `LYNXDB_TLS_SKIP_VERIFY` | Skip TLS certificate verification (`true`, `1`, `yes`) |

`ingest` defines its own `--format` (input format) and `login` its own `--token`; they shadow the global flags on those commands.

## Connection settings

Server address, first match wins: `--server`, the URL of the selected profile, `LYNXDB_SERVER`, `http://localhost:3100`.

API key: `--token`, then the selected profile's token (only for that profile's URL), then `LYNXDB_TOKEN`, then the credentials file written by `lynxdb login` (`<user config dir>/lynxdb/credentials.yaml`, keyed by server URL). An unknown profile is a usage error instead of falling back to another server.

`.lynxdbrc` (nearest one in the current directory or a parent) sets client defaults that apply when the flag is absent:

```yaml
profile: prod
default_format: table
default_since: 6h         # lynxdb query on a server with no --since, --from or --to
default_source: web       # --source on query, ingest
```

A `server` key in `.lynxdbrc` is ignored with a warning on stderr: the file can come with any directory, and the API key goes to the server.

## Root command

| Invocation | Behavior |
|------------|----------|
| `lynxdb` | Welcome screen with quick-start hints; never reads stdin |
| `cat app.log \| lynxdb '<PPL query>'` | Loads stdin and runs the query, like `lynxdb query --file -` |
| `lynxdb '<PPL query>'` with stdin on a terminal | Error: a bare query needs piped stdin |
| `lynxdb <word>`, or several arguments, naming no command | Error: unknown command; a lone word is never read as a query |

---

## query

```
lynxdb query '<PPL query>' [flags]
```

Alias `q`. Runs a PPL query. Arguments are joined with spaces.

Ctrl+C and `SIGTERM` cancel a running query and exit with code 130. Both server and client timeouts exit with code 5. The CLI prints the server’s `QUERY_TIMEOUT` message for inline and polled queries. If the CLI deadline expires first, it closes the request or cancels the job by ID and reports the outcome. If the connection fails before the handle arrives, the CLI cannot confirm the final job state.

**Modes**

- **Server** (default): `POST /api/v1/query` to `--server`, whatever stdin is. A query the server promotes to an asynchronous job (HTTP 202) is polled until it finishes or `--timeout` expires (default 6 minutes). When the server is unreachable and stdin is not a terminal, the connection error suggests `--file -`.
- **Local** (`--file <path|glob>`, `--file -` for stdin): the query is compiled first, then the input is loaded into the index `main` of a database the CLI opens in a temporary directory, the query runs in process, and the directory is removed. Each CSV or TSV data row, JSON object, JSON array element or text line is one event. Detection runs separately for each file. The CLI skips oversized records as described under [ingest](#ingest). A JSON object line is stored as it is; any other line keeps its text in `_raw`, its timestamp as the event time and its `key=value` pairs as fields. Up to 20 lines are checked for combined (Apache/Nginx) and syslog formats, whose fields are extracted while loading; `--raw` disables that detection. The fields `source` and `sourcetype` of a text line are the file path, `stdin` or `--source`, and `--sourcetype`. A Parquet file, told by its first bytes, loads as `POST /api/v1/ingest` loads one, reading only the columns the query uses. A local query that names no source reads `main`: `| where x > 1` and `where x > 1` run as `source=main | where x > 1`, and leading search terms, as in `error | stats count()`, run as `search source=main error | stats count()`. A leading word that is a misspelled command (`wher`) or an unsupported Splunk command (`tail`) fails with `unknown command`; use `search` or quotes to search for it. In every mode a leading `|` must be followed by a command.
- **Lake** (`--lake <s3-prefix-or-iceberg-uri>`): executes directly against external S3 Apache Parquet prefixes or Apache Iceberg v2/v3 tables without rehydrating data into LynxDB `.part` files. Pass `--index-prefix <s3-uri>` to accelerate queries via `.lxidx` sidecars across Tier 0 (0-Parquet-GET metadata counts), Tier 1 (selective page fetch with two-stage late materialization and SIMD verification), and Tier 2 (automatic hybrid fallback to raw Parquet scanning). Pass `--lake-snapshot <id>` to pin an Iceberg snapshot or `--no-sidecar` for raw Tier 2 A/B comparison.
- **Plan only** (`--explain`, or a local query that starts with `explain`): compiles in the CLI and prints the logical plan, optimized plan and optimizer rules. Reads no input, needs no server.

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--since` | `-s` | | Events from this time until now; also an offset without its `-` (`15m`, `1d@d`) |
| `--from` | | | Start of the time range, inclusive; alone, until now |
| `--to` | | | End of the time range, exclusive; alone, everything before it |
| `--file` | `-f` | | Query a local file or glob instead of the server; `-` reads stdin |
| `--sourcetype` | | | `sourcetype` of loaded text lines; local mode |
| `--source` | | | `source` of loaded text lines; local mode |
| `--output` | `-o` | | Write results to a file |
| `--timeout` | | `6m` | Client deadline. Only an explicit value also limits server execution, capped by `query.timeout` (default `5m`). Local queries have no default timeout |
| `--analyze` | | `false` | Execution profile in place of the statistics |
| `--fail-on-empty` | | `false` | Exit with code 6 when there are no rows |
| `--copy` | | `false` | Copy results to the clipboard as TSV; server mode |
| `--explain` | | `false` | Print the compiled plans without running the query |
| `--input-format` | | `auto` | Local input format, `auto`, `text`, `json`, `ndjson`, `csv`, `tsv` or `parquet` |
| `--raw` | | `false` | Disable log format detection; local mode |
| `--binary-as-string` | | `false` | Read binary Parquet columns without a string annotation as text, not hex; local and lake modes |
| `--lake` | | | External S3 Parquet prefix or Apache Iceberg table URI to query directly |
| `--index-prefix` | | | Shadow S3 prefix holding `.lxidx` sidecars and manifest for `--lake` |
| `--lake-snapshot` | | `0` | Apache Iceberg snapshot ID to query (`0` selects current snapshot) |
| `--no-sidecar` | | `false` | Disable `.lxidx` sidecars and scan raw Parquet via Tier 2 for A/B comparison |
| `--workers` | | `0` | Maximum concurrent lake query workers (`0` defaults to `GOMAXPROCS`) |
| `--endpoint` | | | Custom S3 endpoint URL for `--lake` source bucket |
| `--region` | | | AWS region for `--lake` source bucket |
| `--index-endpoint` | | | Custom S3 endpoint URL for `--index-prefix` (defaults to `--endpoint`) |
| `--index-region` | | | AWS region for `--index-prefix` (defaults to `--region`) |
| `--force-path-style` | | `false` | Use path-style S3 URLs for `--lake` |
| `--anonymous` | | `false` | Send unsigned S3 requests for `--lake` |
| `--cache-dir` | | | Local NVMe L2 cache directory for `--lake` (empty disables disk cache) |
| `--time-field` | | | Parquet column names to use as event timestamp for `--lake` |

Time flags select events in `[from, to)` and take `now`, an offset back from now (`-15m`, `-1h`, `-7d`, `-2w`), a snap to the start of a unit in UTC, after an offset or alone (`-1d@d`, `@d`, `@w` for Monday), or a date or time (`2026-01-15`, `2026-01-15 08:00`, `2026-01-15T08:00:00Z`; UTC without a zone). `--since` with `--from` or `--to`, a value in no such form, `--from` after `--to`, and a start after now (`--since`, `--from` alone or `default_since`) are usage errors (exit 2) raised before any input loads or any request is sent. Relative times go to the server as text and resolve on its clock; a local query resolves them after its input loads.

```bash
# Server
lynxdb query 'source=main level=ERROR | stats count() as errors by host | sort - errors'
lynxdb query 'source=main status>=500 | top 10 path' --since 24h
lynxdb query 'source=main | stats count() by host' --from 2026-01-15T00:00:00Z --to 2026-01-16T00:00:00Z
lynxdb query 'source=main | stats count() by host' --from -1d@d --to @d
lynxdb q 'source=main | timechart span=5m count() by level' --since 1h
lynxdb query 'source=main | stats p95(response_time) as p95, dc(user) as users by host' --format table

# Local
lynxdb query --file access.log 'stats count() by status'
lynxdb query --file '/var/log/app/*.log' 'level=ERROR | stats count() by source'
cat app.log | lynxdb query --file - 'where response_time > 500 | stats count() by path'
cat app.log | lynxdb 'where response_time > 500 | stats count() by path'
lynxdb query --raw --file app.log '"connection refused" | head 20'

# Plans and profiles
lynxdb query --explain 'source=main level=ERROR | stats count() as n by host | sort - n | head 3'
lynxdb query 'source=main level=ERROR | stats count() by host' --analyze

# Scripting
lynxdb query 'source=main level=FATAL' --since 15m --fail-on-empty --quiet > /dev/null
lynxdb query 'source=main | stats count() by host' --format csv > hosts.csv
lynxdb query 'source=main status>=500 | fields _raw' --since 1h --format raw \
  | lynxdb 'stats count() by path'
```

Output: rows go to stdout, statistics and the query's warnings to stderr. On a terminal the statistics are a summary footer (rows, time); otherwise one JSON line. A query that does not compile prints the query with a caret under the error position and exits with 4.

Server queries see buffered events as soon as ingest acknowledges them. Use `lynxdb jobs` to list queries.

## explain

```
lynxdb explain '<PPL query>' [flags]
```

Compiles the query on the server (`GET /api/v1/query/explain`) and prints the logical plan, the optimized plan, the optimizer rules that fired, and scan hints: result type, cost class, search terms, fields read and source scope.

| Flag | Default | Description |
|------|---------|-------------|
| `--analyze` | `false` | Run the query and print its execution profile after the plan |

```bash
lynxdb explain 'source=main level=ERROR | stats count() by host'
lynxdb explain 'source=main status>=500 | top 10 path' --format json
lynxdb explain --analyze 'source=main level=ERROR | stats count()'
```

A query that does not compile prints the error under the query and exits with 1.

## fields

```
lynxdb fields [name] [flags]
```

Alias `f`. Field catalog from the server: each field and the indexes that hold it. With a name, its indexes and top 20 values; with `--values`, its top 50 values and their counts. `--since`, `--from` and `--to` apply to `--values` only.

| Flag | Short | Description |
|------|-------|-------------|
| `--values` | | Top values for the named field |
| `--since` | `-s` | Events of `--values` from this time until now, as on `query` |
| `--from` | | Start of the time range of `--values`, as on `query` |
| `--to` | | End of the time range of `--values`, as on `query` |
| `--source` | | Only this index |
| `--prefix` | | Only fields whose names start with this prefix |

```bash
lynxdb fields
lynxdb fields status --values --since 1h
lynxdb fields --prefix st
```

---

## ingest

```
lynxdb ingest [file ...] [flags]
```

Alias `i`. Sends files, or stdin when the file is `-` or absent, to the server in batches. A file may be a glob pattern. With several files, one that fails does not stop the others; the command lists the failed files and exits 1. `--format` names the input:

- `text`: log lines to `POST /api/v1/ingest/raw`; the server extracts each line's time and fields and keeps a JSON object line as it is. `--source`, `--sourcetype` and `--index` go as the `X-Source`, `X-Source-Type` and `X-Index` headers.
- `json` reads one event per array element or object, including multiline objects. Elements that are not objects go in the `value` field.
- `ndjson`: JSON object lines, sent as they are to `POST /api/v1/ingest`; `--source` and `--sourcetype` are added to objects that lack them.
- `csv`: a header row, then one JSON object per row to `POST /api/v1/ingest`, keyed by the header, with JSON-number values as numbers and empty values left out.
- `esbulk`: an Elasticsearch bulk body to `POST /_bulk`, or `POST /{index}/_bulk` with `--index`. `--source` and `--sourcetype` are rejected.
- `parquet`: a Parquet file in one request to `POST /api/v1/ingest` with `Content-Type: application/vnd.apache.parquet`; the server loads it whole or not at all. `--binary-as-string` sends `binary_as_string=true` and `--cores N` sends `cores=N`; `--source` and `--sourcetype` are rejected.
- `auto` (default): input that starts with `PAR1` is `parquet`; otherwise `.ndjson`/`.jsonl` NDJSON, `.csv` CSV, `.tsv` CSV with tabs; otherwise the first non-empty line: a bulk action line `esbulk`, a complete object `ndjson` (`json` in a `.json` file), an array or multiline object `json`, else `text`.

The CLI warns with the file name and line number for a line over 1 MiB and skips the affected record. The server picks each event's time from `storage.time_fields`; the CLI parses no timestamps. When the server reports events that failed or expired (older than its retention, so not stored), a warning on stderr gives the counts.

| Flag | Default | Description |
|------|---------|-------------|
| `--format` | `auto` | `auto`, `text`, `json`, `ndjson`, `csv`, `esbulk`, `parquet` |
| `--source` | | Source of the events (server default `http` for text) |
| `--sourcetype` | | Sourcetype of the events (server default `raw` for text) |
| `--index` | | Target index (server default `main`) |
| `--delimiter` | `,` | CSV delimiter, one character or `'\t'`; rejected for other formats |
| `--batch-size` | `5000` | Lines, rows or bulk actions per batch, 1 to 1,000,000 |
| `--binary-as-string` | `false` | Read binary Parquet columns without a string annotation as UTF-8 text, not hex |
| `--cores` | `0` | The most cores the server keeps busy loading a Parquet file; `0` means all |

```bash
lynxdb ingest access.log --source web-01 --sourcetype nginx
cat app.log | lynxdb ingest --index production
lynxdb ingest events.ndjson --index web
lynxdb ingest export.csv --index orders
lynxdb ingest dump.json --format esbulk
lynxdb ingest 'otel/part_*.parquet' --index otel_logs
```

---

## index-lake

```
lynxdb index-lake <s3-prefix-or-iceberg-uri> --index-prefix s3://<bucket>/<prefix>/ [flags]
```

Indexes immutable Apache Parquet and Apache Iceberg objects on S3 into `.lxidx` sidecars under a deterministic 4-hex-sharded shadow prefix without writing to the source bucket. Each worker streams files in a single 4 MiB read-ahead pass capped at 48 MiB under `mem.Budget`, publishes sidecars with `If-None-Match: *`, and maintains a Zstd-compressed Sidecar Manifest under `v1/_lxidx_manifest/`.

Runs embedded in the CLI by default without a running server. Pass `--remote` (or an explicit `--server`) to dispatch an asynchronous job via `POST /api/v1/lake/index`, pollable with `lynxdb jobs`.

| Flag | Default | Description |
|------|---------|-------------|
| `--index-prefix` | | Destination shadow S3 prefix (`s3://<bucket>/<prefix>/`, required) |
| `--workers` | `16` | Maximum concurrent file indexing workers |
| `--max-memory` | `2gb` | Aggregate memory budget across indexing workers |
| `--max-overhead` | `0.055` | Maximum `.lxidx` byte overhead relative to source Parquet size |
| `--vblock-rows` | `16384` | Rows per non-straddling virtual block (`4096..65536`) |
| `--puffin` | `false` | Wrap emitted LXIX v1 sidecars in Apache Iceberg Puffin (`PFA1`) containers |
| `--dry-run` | `false` | Scan and check the manifest without building or uploading sidecars |
| `--remote` | `false` | Submit an asynchronous job to `--server` via `POST /api/v1/lake/index` |
| `--wait` | `false` | Wait for a remote job to complete before returning |
| `--endpoint` | | Custom S3 endpoint URL for the source bucket |
| `--region` | | AWS region for the source bucket |
| `--index-endpoint` | | Custom S3 endpoint URL for `--index-prefix` (defaults to `--endpoint`) |
| `--index-region` | | AWS region for `--index-prefix` (defaults to `--region`) |
| `--force-path-style` | `false` | Use path-style S3 URLs |
| `--anonymous` | `false` | Send unsigned S3 requests |
| `--binary-as-string` | `false` | Read unannotated Parquet binary columns as UTF-8 text |
| `--time-field` | | Parquet column names to use as event timestamp (repeatable) |

```bash
lynxdb index-lake s3://otel-lake/logs/ --index-prefix s3://lynxdb-indexes/otel/
lynxdb index-lake s3://otel-lake/logs/ --index-prefix s3://lynxdb-indexes/otel/ --workers 16 --max-memory 2gb --format json
lynxdb index-lake s3://iceberg-lake/data/ --index-prefix s3://lynxdb-indexes/iceberg/ --puffin
lynxdb index-lake s3://otel-lake/logs/ --index-prefix s3://lynxdb-indexes/otel/ --remote --wait
```

---

## server

```
lynxdb server [flags]
```

Starts the server. Settings come from the config file, then `LYNXDB_*` environment variables, then these flags.

| Flag | Default | Description |
|------|---------|-------------|
| `--addr` | `localhost:3100` | Listen address |
| `--data-dir` | `~/.local/share/lynxdb` | Data directory, one directory per index; `""` keeps the indexes in a temporary directory removed at shutdown |
| `--log-level` | | `debug`, `info`, `warn`, `error` |
| `--auth` | `false` | Require API keys (needs a data directory) |
| `--tls` | `false` | Serve HTTPS; self-signed certificate in `<data-dir>/tls/` without `--tls-cert` |
| `--tls-cert` | | Certificate PEM file |
| `--tls-key` | | Private key PEM file |
| `--profile-runtime` | `false` | Mutex and block profiling (about 2-5% overhead) |
| `--syslog` | | UDP and TCP syslog address (port 5514 when omitted) |
| `--syslog-udp` | | UDP syslog address |
| `--syslog-tcp` | | TCP syslog address |
| `--syslog-tls` | `false` | TLS for TCP syslog (port 6514 when omitted) |
| `--syslog-parser` | | `auto`, `rfc5424`, `rfc3164`, `raw` |
| `--syslog-index` | | Index for syslog events |
| `--ingest-es-enabled` | `true` | Elasticsearch-compatible `_bulk` endpoint |
| `--ingest-es-version` | | Elasticsearch version advertised to clients |
| `--otlp-http-listen` | | OTLP/HTTP address; empty disables |
| `--otlp-grpc-listen` | | OTLP/gRPC address; empty disables |
| `--otlp-grpc-max-recv-bytes` | | Largest OTLP/gRPC message |
| `--ingest-max-compressed-body-bytes` | | Largest compressed shipper body |
| `--ingest-max-decompressed-body-bytes` | | Largest decompressed shipper body |

With `--auth` and no keys, the server generates a root key and prints it once. The PID is written to `<data-dir>/lynxdb.pid` (with `--data-dir ""`: `$XDG_RUNTIME_DIR` or the temp directory).

```bash
lynxdb server
lynxdb server --addr 0.0.0.0:3100 --data-dir /var/lib/lynxdb
lynxdb server --data-dir ""
lynxdb server --data-dir /var/lib/lynxdb --tls --auth
lynxdb server --syslog :514 --otlp-grpc-listen :4317
```

---

## health

```
lynxdb health [--ready] [--timeout 5s] [--quiet]
```

Checks `GET /health` or, with `--ready`, `GET /ready` without an API key. Prints the status and reasons unless `--quiet` is set. Exits 0 for healthy or ready, 3 if unreachable, 5 on timeout and 1 for any other response.

## status

```
lynxdb status
```

Alias `st`. Version, uptime, health, storage, event count, parts, indexes with their share of events, and the times of the oldest and newest events. `--format json`, `ndjson`, or stdout that is not a terminal prints one JSON object with `uptime_seconds`, `storage_bytes`, `total_events`, `index_count`, `part_count`, `oldest_event`, `newest_event`, `health`, `reasons` and `indexes`. Exits 3 when the server cannot be reached and 1, after printing, when its health is not `healthy`.

## indexes

```
lynxdb indexes
lynxdb indexes delete <name> [--yes] [--timeout <duration>]
```

`lynxdb indexes` lists each index with its event count, bytes, parts, effective retention and first and last event times. In JSON each row has `name`, `events`, `bytes`, `parts`, `retention`, `first_event` and `last_event`. A retention of `0s` disables age-based expiry.

`delete` permanently removes the index, its settings and all its events. It prompts for confirmation unless you pass `--yes` (`-y`), which is required when stdin is not a terminal. The CLI waits for completion unless you set `--timeout`. The result gives the index name, event count and bytes in committed parts. With authentication on, listing requires `query` scope and deletion requires `admin` scope.

## partitions

```bash
lynxdb partitions list web
lynxdb partitions detach web 2026-10-01 --to /mnt/archive/web-20261001
lynxdb partitions attach web /mnt/archive/web-20261001
lynxdb partitions drop web 2026-10-01
```

Each row gives the inclusive start, exclusive end, event count, bytes and part count of a partition. Use the exact start from the list, or a UTC date for a start at midnight. Drop asks for confirmation on a terminal (`--yes` skips the prompt). Detach and attach take absolute paths on the server. `--timeout` limits how long the CLI waits (default `0`, no timeout). See [partitions](../../docs/site/docs/cli/status.md#partitions) for destination requirements and retention.

## jobs

```
lynxdb jobs [job_id] [flags]
```

Lists query jobs, the latest first, shows one, or cancels one. Every server query runs as a job, kept for `query.job_ttl` after it finishes.

| Flag | Default | Description |
|------|---------|-------------|
| `--status` | | Filter: `running`, `canceling`, `done`, `error`, `canceled` |
| `--cancel` | `false` | Cancel the given job |

```bash
lynxdb jobs --status running
lynxdb jobs qry_8c5ca731a36c88d7 --cancel
```

A query key can cancel its own jobs. Admin, full and root keys can cancel any job. After waiting up to one second, `--cancel` reports whether the job was canceled, is still stopping or had already finished. Check a stopping job again with `lynxdb jobs <id>`.

---

## login

```
lynxdb login [--token <key>]
```

Verifies the key against `--server` and saves it in the credentials file. Prompts for the key when stdin is a terminal and `--token` is absent. For an `https://` server with a certificate no system CA signed, shows its SHA-256 fingerprint, asks for trust and saves the fingerprint (trust on first use).

```bash
lynxdb login --server https://logs.example.com
lynxdb login --token "$LYNXDB_TOKEN"
```

## logout

```
lynxdb logout [--all]
```

Removes saved credentials for `--server`; `--all` removes them for every server.

## auth

Manage API keys on the server. `create`, `list`, `revoke` and `rotate-root` need the root key.

| Subcommand | Flags | Description |
|------------|-------|-------------|
| `auth create` | `--name` (required), `--scope` (`full`; `ingest`, `query`, `admin`), `--expires` (`never`; `30d`, `90d`, `1y`, Go durations), `--description`, `--max-concurrent` (`0` = server default) | Create a key; the token is shown once |
| `auth list` (alias `ls`) | | List keys: ID, name, scope, max concurrent, expiry, last use, age |
| `auth update <id>` | `--max-concurrent` (`0` = server default) | Update an API key's concurrency limit |
| `auth revoke <id>` | `--yes`/`-y` | Revoke a key |
| `auth rotate-root` | `--yes`/`-y` | Replace the root key and update saved credentials |
| `auth status` | | Server, TLS mode and whether the current key authenticates |

```bash
lynxdb auth create --name shipper --scope ingest
lynxdb auth create --name dashboards --scope query --expires 90d --format json
lynxdb auth revoke ak_7fA3mNpQ --yes
```

---

## config

```
lynxdb config [subcommand] [flags]
```

Without a subcommand, prints every setting with its value and origin. `config` and `config validate` accept the override flags `--addr`, `--data-dir`, `--log-level`.

Config file search, when `--config` is unset: `LYNXDB_CONFIG`, `./lynxdb.yaml`, `$XDG_CONFIG_HOME/lynxdb/config.yaml` (or `~/.config/lynxdb/config.yaml`), `~/.lynxdb/config.yaml`, `/etc/lynxdb/config.yaml`.

| Subcommand | Flags | Description |
|------------|-------|-------------|
| `config init` | `--system` | Write the default template (`/etc/lynxdb/config.yaml` with `--system`) |
| `config validate` | | Validate, warn on unknown keys, list non-default values |
| `config reload` | | Send `SIGHUP` to the server found through its PID file |
| `config get <key>` | | Print one value and its origin |
| `config set <key> <value>` | `--dry-run` | Write one value to the config file |
| `config edit` | | Open the config file in `$EDITOR` or `$VISUAL` |
| `config path` | | Print the config file path that `init`, `set`, `edit` and `reset` use |
| `config reset` | `--dry-run` | Overwrite the config file with defaults after typed confirmation |
| `config add-profile <name>` | `--url` (required), `--token` | Add or update a connection profile; writes every effective setting back to the file |
| `config list-profiles` | | List profiles |
| `config remove-profile <name>` | | Remove a profile |

```bash
lynxdb config get retention
lynxdb config set retention 30d
lynxdb config reload
lynxdb config add-profile prod --url https://logs.example.com --token "$PROD_KEY"
lynxdb query 'source=main level=ERROR | stats count() by host' --profile prod
```

A reload reads the config file and the environment, not the server's flags. It applies `log_level`, `query.*` (except `query.max_concurrent` and `query.job_ttl`), `ingest.mode`, `ingest.max_batch_size`, `ingest.max_line_bytes`, `ingest.es_compat.enabled`, `ingest.splunk_hec.enabled`, `ingest.splunk_hec.require_token`, `http.shutdown_timeout` and the `syslog` index, sourcetype, timezone, hostname and batch settings. Other changes, `retention` and `storage.*` among them, need a restart.

---

## version

```
lynxdb version [--short | --json]
```

`--short` prints the version string; `--json` (also the default when stdout is not a terminal) prints name, version, commit, build date, Go version, OS, architecture, SIMD build state, active runtime ISA and PGO state.

## completion

```
lynxdb completion bash|zsh|fish|powershell
```

```bash
lynxdb completion bash >> ~/.bashrc
lynxdb completion zsh > "${fpath[1]}/_lynxdb"
lynxdb completion fish > ~/.config/fish/completions/lynxdb.fish
lynxdb completion powershell | Out-String | Invoke-Expression
```

Completes commands, flags, config keys, and field names and job IDs fetched from the server.

---

## Output formats

| Format | Output |
|--------|--------|
| `auto` | Terminal: table, or a bare value for a 1x1 result. Not a terminal: `json` |
| `json`, `ndjson` | One JSON object per row |
| `table` | Box-drawn table |
| `markdown` | Markdown table |
| `csv` | CSV with header |
| `tsv` | TSV with header |
| `raw` | `_raw` per row, or tab-separated `field=value` pairs |

Data goes to stdout; statistics, hints and errors go to stderr. `NO_COLOR` disables color. Another `--format` name is an error. With `json` and `ndjson`, an error is one JSON line, `{"error":{...}}`, with the members of the API's `error` object.

## Exit codes

Defined in `exitcodes.go` and mapped in `root.go`:

| Code | Meaning |
|------|---------|
| 0 | Success, including a confirmation prompt answered with no |
| 1 | Other failure |
| 2 | Required flag missing |
| 3 | Cannot connect to the server |
| 4 | Query does not compile (PPL syntax, semantic, type, planning or unsupported-feature error) or another HTTP 400 rejection |
| 5 | Query timeout |
| 6 | No rows with `--fail-on-empty` |
| 7 | Missing, invalid or insufficient API key |
| 130 | Interrupted by SIGINT or, for queries, SIGTERM |

## Signals

| Process | Signal | Action |
|---------|--------|--------|
| `lynxdb server` | `SIGINT`, `SIGTERM` | Graceful shutdown |
| `lynxdb server` | `SIGHUP` | Reload the config file |
| `lynxdb query` | `SIGINT`, `SIGTERM` | Cancel the query and exit with 130 |
| Other client commands | `SIGINT` | Stop and exit with 130 |
