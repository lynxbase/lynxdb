# LynxDB · SQL and PPL for logs on disk and S3

<img src="docs/assets/lynxdb-icon.png" alt="" width="64" align="right">

LynxDB is an open-source search and analytics database for logs, security
events, and AI telemetry. Run [SQL](https://docs.lynxdb.org/docs/sql/overview/)
or [OpenSearch PPL](https://docs.lynxdb.org/docs/ppl/overview) on a local
file, stdin, Parquet files on S3, or Apache Iceberg tables. The same binary
can answer one query and exit or run as a server for continuous ingestion.

[Documentation](https://docs.lynxdb.org/) ·
[Releases](https://github.com/lynxbase/lynxdb/releases) ·
[Benchmarks](https://benchmark.lynxdb.org/systems) ·
[Discord](https://discord.gg/RgggCFdgWK)

> LynxDB is in active development. APIs, the storage format, and query behavior
> may change between releases.

## Benchmark

![JSONBench results for 1 billion events on m6i.8xlarge: combined relative time and storage size, load time, storage size and five query times for LynxDB, ClickHouse, VictoriaLogs, Elasticsearch and OpenSearch](docs/assets/jsonbench-1000m.png)

[JSONBench](https://github.com/ClickHouse/ClickBench/tree/main/json) loads
Bluesky events as JSON and times five queries over them. The chart is its
page for 1 billion events on an AWS `m6i.8xlarge`, with five of the page's
systems selected. It shows the Combined metric, which weighs the hot run at
60%, the cold run at 20%, storage size at 10% and load time at 10%.

The LynxDB row was measured on 2026-11-20 at commit `ad9d7e3b`. The other
rows are the results published in ClickBench. The LynxDB entry and its raw
results are in
[`json/lynxdb`](https://github.com/lynxbase/ClickBench/tree/main/json/lynxdb)
of the `lynxbase/ClickBench` fork. [BENCHMARKS.md](BENCHMARKS.md) describes
the benchmarks kept in this repository.

## Install

Install the latest stable release on Linux or macOS. The installer detects
your architecture and verifies the download against the release checksum.

```sh
curl -fsSL https://lynxdb.org/install.sh | sh
lynxdb version --short
```

See the [installation guide](https://docs.lynxdb.org/docs/getting-started/install)
for Windows, Homebrew, Docker, and version pinning.

<details>
<summary>Build from source over SSH with Go 1.27 or later</summary>

```sh
git clone git@github.com:lynxbase/lynxdb.git
cd lynxdb
go build -o lynxdb ./cmd/lynxdb
```

Use `./lynxdb` in place of `lynxdb` in the commands below.

</details>

## Query logs locally

**Which service returned the most 5xx responses?** Count the failures and
find the slowest one for each service. Save these four requests in
`access.ndjson`, with durations in milliseconds.

```sh
cat > access.ndjson <<'NDJSON'
{"service":"checkout","status":200,"ms":42}
{"service":"payments","status":503,"ms":810}
{"service":"checkout","status":502,"ms":230}
{"service":"payments","status":504,"ms":1500}
NDJSON
```

**SQL** reads the file as a temporary table called `main`.

```sh
lynxdb sql --file access.ndjson '
  SELECT count(*) AS errors, service, max(ms) AS slowest_ms
  FROM main
  WHERE status BETWEEN 500 AND 599
  GROUP BY service
  ORDER BY errors DESC' --format table --no-stats
```

For the same result in **PPL**, read from stdin with `--file -`.

```sh
lynxdb query --file - '
  where status >= 500 and status < 600
  | stats count() as errors, max(ms) as slowest_ms by service
  | sort - errors' --format table --no-stats < access.ndjson
```

Both commands run without a server and return the same two rows.

```text
┌────────┬──────────┬────────────┐
│ errors │ service  │ slowest_ms │
├────────┼──────────┼────────────┤
│      2 │ payments │       1.5s │
│      1 │ checkout │      230ms │
└────────┴──────────┴────────────┘
(2 rows)
```

To search several files, use `--file 'logs/*.ndjson'` with either command.
LynxDB discards the temporary index when the command exits.
See [pipe mode](https://docs.lynxdb.org/docs/getting-started/pipe-mode)
for more input formats and shell examples.

## Search an archive on S3

The slowest request to `payments` took 1.5 seconds and returned HTTP 504.
Did those timeouts also occur before the last deploy? Set your AWS region
and credentials, then point `--lake` at an earlier partition of Parquet
files with the same fields.

```sh
lynxdb sql --lake s3://example-logs/gateway/day=2026-12-20/ "
  SELECT count(*) AS timeouts
  FROM main
  WHERE service = 'payments' AND status = 504"
```

LynxDB reads Parquet files and Apache Iceberg tables in place. For repeated
lookups, `lynxdb index-lake` writes optional indexes to local disk or a
separate S3 prefix. A trace ID search can then skip blocks that cannot
contain the ID. The original objects stay unchanged.

## Store logs on a server

Start a server with a dedicated data directory.

```sh
lynxdb server --data-dir ./lynxdb-data
```

In a second terminal, ingest the sample file into the `web` index and
count requests by status.

```sh
lynxdb ingest access.ndjson --index web
lynxdb query 'source=web | stats count() as requests by status | sort status'
```

The server listens on `localhost:3100` by default. It accepts NDJSON,
Elasticsearch `_bulk`, OpenTelemetry logs, Splunk HEC, and syslog. You can
keep logs on disk, move older partitions to S3, or use S3 as primary storage
with a local cache.

## Documentation

| Task | Guide |
| --- | --- |
| Write a query | [SQL guide](https://docs.lynxdb.org/docs/sql/overview/) · [PPL guide](https://docs.lynxdb.org/docs/ppl/overview) · [PPL features](https://docs.lynxdb.org/docs/ppl/feature-matrix) |
| Index Parquet and Iceberg on S3 | [Build indexes](https://docs.lynxdb.org/docs/cli/index-lake/) · [Follow SQS or Kafka events](https://docs.lynxdb.org/docs/guides/lake-event-driven/) |
| Send logs from a shipper | [Ingest data](https://docs.lynxdb.org/docs/guides/ingest-data) |
| Set up a persistent server | [Single-node deployment](https://docs.lynxdb.org/docs/deployment/single-node) · [Configuration](https://docs.lynxdb.org/docs/configuration/overview) |
| Automate queries and ingestion | [CLI](https://docs.lynxdb.org/docs/cli/overview) · [REST API](https://docs.lynxdb.org/docs/api/overview) |
| Read about the engine and storage | [Architecture](https://docs.lynxdb.org/docs/architecture/overview) |

## Contributing

See the [contributor guide](CONTRIBUTING.md), the [changelog](CHANGELOG.md),
and [GitHub issues](https://github.com/lynxbase/lynxdb/issues).

LynxDB draws on [OpenSearch](https://opensearch.org/) for PPL,
[ClickHouse](https://clickhouse.com/) for analytical execution,
[VictoriaLogs](https://docs.victoriametrics.com/victorialogs/) for log storage,
and Unix tools such as `grep`, `awk`, and `jq` for shell composition.

[Apache License 2.0](LICENSE)
