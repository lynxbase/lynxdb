---
sidebar_position: 1
title: Architecture Overview
description: How the LynxDB CLI, HTTP server, SQL and PPL compilers, query executors and storage paths fit together.
---

# Architecture Overview

LynxDB is a single-node log analytics database written in Go. The `lynxdb` binary runs queries locally over files or stdin, queries external Parquet and Iceberg data, starts a persistent HTTP server, and acts as a client for that server. SQL and PPL lower to a shared intermediate representation (IR) and use the same execution engine. The source determines whether the engine scans native columnar parts or external data.

The database organizes events into named indexes such as `main` or `web`. Each index owns its files, storage settings, buffers and background merges. PPL queries name indexes with `source=`, and SQL queries use `FROM`. A scan can read more than one index. Within an index, the engine keeps events in immutable columnar parts. The [storage guide](./storage.md) follows a write into native parts, and [Indexing and Pruning](./indexing.md) shows how a query skips work inside those parts.

## Process and package boundaries {#system-diagram}

```mermaid
flowchart TD
    Files["Files or stdin"] --> Local["lynxdb query in process"]
    Client["lynxdb CLI or API client"] --> HTTP["HTTP API<br/>pkg/api/rest"]
    Shippers["Elasticsearch bulk, HEC, OTLP, syslog"] --> Ingest["HTTP handlers and receiver adapters"]
    Ingest --> DB["Database<br/>pkg/database"]
    HTTP --> DB
    Local --> DB
    HTTP --> Compile["SQL/PPL compiler and IR optimizer<br/>pkg/query, pkg/sql, pkg/ppl, pkg/ir/opt"]
    Local --> Compile
    Compile -->|"Compiled plan"| DB
    DB --> Core["Index settings, registry and plan execution<br/>pkg/engine/columnar"]
    Core --> Blocks["Columnar executor<br/>pkg/colstore/exec"]
    Core --> Rows["Row operators<br/>pkg/engine/physical, pipeline"]
    Blocks -->|"Rows when needed"| Rows
    Core -->|"Append and Sync"| Store["One pkg/colstore.Store per index"]
    Blocks -->|"Scan immutable parts"| Store
    Blocks -->|"Scan external data"| External["Parquet scanner and Iceberg catalog<br/>pkg/lake"]
```

| Package | Responsibility |
| --- | --- |
| `cmd/lynxdb`, `pkg/client` | CLI commands, local input and output, HTTP client, server startup |
| `pkg/api/rest`, `pkg/ingest` | Request handling, protocol decoding, ingest conversion, query and job responses |
| `pkg/database` | Default index, query slots and jobs, request time bounds, retention |
| `pkg/ppl`, `pkg/sql`, `pkg/query`, `pkg/ir/opt` | SQL and PPL parsing and lowering, optimized plan cache and IR rewrites |
| `pkg/engine/columnar` | Store registry, source resolution, snapshots and selection of an executor for each subtree |
| `pkg/colstore`, `pkg/colstore/exec`, `pkg/vec` | Column storage, block scans, vector operations and columnar aggregation |
| `pkg/lake`, `pkg/lake/parquetscan` | External table sources and direct Parquet scanning |
| `pkg/engine/physical`, `pkg/engine/pipeline` | Physical row plan and batched iterators that compute with the columnar executor's expressions and aggregate states |

See [Project Structure](../contributing/project-structure.md) for the package and test layout.

## Local queries and the server {#two-ways-to-run}

### Files and stdin {#pipe-mode}

```bash
printf '%s\n' '{"level":"ERROR"}' '{"level":"INFO"}' '{"level":"ERROR"}' |
  lynxdb query --file - 'source=main | stats count() as n by level | sort - n'
```

For text, JSON and other inputs that require ingestion, the CLI compiles the query before reading input, creates a temporary database, and appends the converted events to `main`. JSON object lines pass through to the store. For text input, the CLI can detect a log format and extract fields before writing. It calls `Sync`, executes the plan in process, prints the result, and removes the temporary directory on close. This path uses native part files on disk and requires no running server.

Local Parquet files have a separate direct-read path. When every matched file is a Parquet file (not wrapped in gzip or another compression format), Parquet detection is enabled, and neither `--source` nor `--sourcetype` is set, the CLI scans the files without ingesting them into temporary native parts. For example, given an existing `events.parquet` with a `level` column:

```bash
lynxdb sql --file events.parquet \
  "SELECT level, count(*) AS n FROM main GROUP BY level ORDER BY n DESC"
```

For existing remote Parquet or Iceberg data, `--lake` also runs a direct query without a persistent LynxDB server. Optional sidecar indexes are separate from native parts and the source files. See [Query S3 Parquet and Iceberg lakes](../sql/getting-started.md#query-s3-parquet-and-iceberg-lakes). The lake read path is not a deployment mode for the native store.

### Server {#server-mode}

```bash
lynxdb server --data-dir /var/lib/lynxdb
```

The server recovers each index's live part set before serving requests. In local mode, the stores are under `data_dir/indexes/`; hybrid and S3-primary storage have remote parts or remote manifests as well. See [Storage](./storage.md). The default HTTP address is `localhost:3100`. The main listener serves the native API and configured protocol routes. The server also starts separate OTLP HTTP, OTLP gRPC and syslog listeners when configured.

The server process owns the stores, query jobs and retention passes. Run the CLI against the server to ingest and query the same indexes from a different process. Authentication, TLS and listener configuration live at this boundary. The [REST API](../api/overview.md) describes the public request and response formats.

## Write path

| Entry point | What reaches the store |
| --- | --- |
| `POST /api/v1/ingest` | The handler appends whole lines in chunks as the body arrives. The store parses JSON objects and keeps other nonempty lines as text. |
| `POST /api/v1/ingest/raw` | Log text passes through the text converter for timestamp and field extraction. Object lines pass through to the store. |
| Elasticsearch `_bulk` | The handler reads action and document lines, groups supported writes by target index and appends the documents. |
| Splunk HEC and OTLP | The receivers map payloads to events and run them through the ingest pipeline. Both write to `main`. HEC can use the sender's index name as event metadata. |
| Syslog | The receiver parses the message and runs it through the ingest pipeline before writing to `syslog.index` (`main` by default). |

These paths converge on the same per-index append buffers. A native request can leave an appended prefix if a later chunk fails. The store parses each JSON object into typed columns, chooses the event time, and assigns the row to a time partition when it flushes. A flush sorts the rows, writes parts, and publishes them after a manifest commit. The server can create an index with its own sort key, time fields and partition width before the first ingest. Native ingest can acknowledge buffered data. Successful Elasticsearch bulk items and HEC indexer acknowledgements wait for [sync](./storage.md#acknowledgements-and-visibility).

## Read path

```mermaid
flowchart TD
    Text["SQL or PPL text"] --> Plan["Parse, analyze, lower to IR, optimize"]
    Plan --> Bounds["Resolve request time bounds and sources"]
    Bounds --> Choose["Find the subtrees the columnar executor can run"]
    Choose --> Scan["Acquire snapshots and scan candidate blocks"]
    Scan --> Cols["Filter, project, compute or aggregate over columns"]
    Cols -->|"Columnar result"| Encode["Encode the result"]
    Cols -->|"Input for remaining operators"| Row["Batched row iterators"]
    Row --> Encode
```

`query.Compile` is shared by the server, local queries and explain. The cache holds compiled plans by query text. Source resolution, the clock for relative times and the contents of stores belong to execution. The request's `from` and `to` bounds intersect the query's time range as a half-open interval `[from, to)`.

Before it runs a native-index plan, the engine pins the buffered rows and parts of each source index. Every scan of that index uses the same snapshot, including scans in subqueries. The synchronous, asynchronous and hybrid responses differ in how long the request waits for that job. A call to `/api/v1/query/stream` uses the request context directly and can write rows as the query produces batches. Blocking operators still need to complete their work before producing the corresponding rows. The HTTP response format and the engine's internal block-by-block handoff are separate parts of the read path. See [Incremental results versus row-oriented exports](../sql/http-and-system-tables.md#incremental-results-versus-row-oriented-exports).

At execution time, the engine takes a snapshot of each store a scan needs. It resolves literal and wildcard source names and can combine several snapshots for one scan. A snapshot pins a store's parts while they are read. Each store publishes its own versions, so the combination is assembled from per-store snapshots.

The columnar planner attempts to run each supported subtree from a scan upward. For example, predicate evaluation and aggregation can stay in columns, while a join above those scans runs as a row operator. Simple columnar scans can hand batches to row operators as they read them. Other subtrees complete first, for example when their output needs a final aggregation or sort. See [Query Engine](./query-engine.md) for the plan split and [Indexing and Pruning](./indexing.md) for the block scan.

## Code entry points

- Server setup and protocol routing. [pkg/api/rest/server.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/api/rest/server.go)
- Database configuration, query entry points and retention. [pkg/database/database.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/database/database.go)
- Compilation and the executor handoff. [pkg/query/query.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/query/query.go), [pkg/engine/columnar/columnar.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/engine/columnar/columnar.go)
