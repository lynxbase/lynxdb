---
sidebar_position: 2
title: LynxDB quick start
sidebar_label: Quick start
description: Count HTTP errors in a local file with SQL or OpenSearch PPL, then run the same query against a LynxDB server.
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Quick start

Count HTTP 5xx responses by service in a sample log file using SQL or
OpenSearch PPL, then store the same events on a server and query them again.

Before you start, make sure `lynxdb` is installed. See
[Installation](./install.md) for pre-built binaries, Homebrew, Docker, or
building from source.

## Query a local file

Create `access.ndjson` with one JSON object per line.

```bash
cat > access.ndjson <<'NDJSON'
{"status":200,"service":"api"}
{"status":503,"service":"api"}
{"status":502,"service":"api"}
{"status":500,"service":"checkout"}
{"status":504,"service":"api"}
{"status":502,"service":"auth"}
{"status":500,"service":"auth"}
NDJSON
```

Run this query in the same directory (switch between **SQL** and **PPL** — your
selection syncs across the docs):

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```bash
lynxdb sql --file access.ndjson '
  SELECT count(*) AS errors, service
  FROM main
  WHERE status >= 500
  GROUP BY service ORDER BY errors DESC' \
  --format table --no-stats
```

</TabItem>
<TabItem value="ppl" label="PPL">

```bash
lynxdb query --file access.ndjson '
  source=main
  | where status >= 500
  | stats count() as errors by service
  | sort -errors' \
  --format table --no-stats
```

</TabItem>
</Tabs>

```text
┌────────┬──────────┐
│ errors │ service  │
├────────┼──────────┤
│      3 │ api      │
│      2 │ auth     │
│      1 │ checkout │
└────────┴──────────┘
(3 rows)
```

`--file` loads the input into a temporary index named `main`. The CLI deletes
it on exit. See [pipe mode](./pipe-mode.md) to query stdin or a set of files.

## Start a server

Start LynxDB in one terminal. `--data-dir` keeps the tutorial's data in a
separate directory. The default HTTP address is `localhost:3100`.

```bash
lynxdb server --data-dir ./quickstart-data
```

In a second terminal, send the sample file to the `web` index.

```bash
curl -fsS 'http://localhost:3100/api/v1/ingest?index=web' \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @access.ndjson
```

Run the same aggregation against `web`. With no file or pipe input, the
CLI sends the query to the server.

<Tabs groupId="query-lang">
<TabItem value="sql" label="SQL" default>

```bash
lynxdb sql '
  SELECT count(*) AS errors, service
  FROM web
  WHERE status >= 500
  GROUP BY service ORDER BY errors DESC' \
  --format table --no-stats
```

</TabItem>
<TabItem value="ppl" label="PPL">

```bash
lynxdb query '
  source=web
  | where status >= 500
  | stats count() as errors by service
  | sort -errors' \
  --format table --no-stats
```

</TabItem>
</Tabs>

After one upload, the query returns the same three rows. Stop the server with
`Ctrl+C` when you're done. The events stay in `quickstart-data`.

## Read a query

Both dialects compile to the same relational plan:

- **SQL**: `FROM web` selects the index, `WHERE status >= 500` filters rows,
  and `GROUP BY service` with `count(*) AS errors` aggregates by service.
- **PPL**: `source=web` selects the index, `where status >= 500` keeps matching
  events, and `stats count() as errors by service` groups and counts them.

## Next steps

- [Your first query](./first-query.md) covers filtering, aggregation, sorting, and field extraction in SQL and PPL.
- [SQL guide](../sql/overview.md) and [PPL guide](../ppl/overview.md) cover full language references.
- [Server mode](./server-mode.md) covers storage and service setup.
- [Ingest data](../guides/ingest-data.md) lists protocols and shipper settings.
