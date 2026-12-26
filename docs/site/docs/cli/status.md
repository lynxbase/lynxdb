---
sidebar_position: 7
title: lynxdb status, fields and jobs
sidebar_label: status, fields, jobs & more
description: Inspect a LynxDB server - status and health, indexes, query jobs, the field catalog and the CLI version.
---

# status, fields, jobs & more

These commands use the server named by `--server`. With `--format json` or `ndjson`, and when stdout is not a terminal, `status` and a single field or job print one JSON object, and the lists (`indexes`, `partitions list`, `fields`, `jobs`, `auth list`, `config list-profiles`) print one JSON object per item, keyed by lowercase snake_case names. `table` and `markdown` print tables, and `csv` and `tsv` rows under the table headers.

## health

```bash
lynxdb health
lynxdb health --ready --quiet --timeout 3s
```

Check [`GET /health`](../api/server.md#get-health) without sending an API key. The command uses the usual [connection settings](./overview.md), including `--server`, profiles and TLS. It prints the status and reasons, or one JSON object with `--format json`, `ndjson` or redirected stdout. `--quiet` suppresses all output.

With `--ready`, the command checks [`GET /ready`](../api/server.md#get-ready) and prints `ready` or `not ready` with any reasons. JSON output contains `ready` and `reasons`.

| Exit code | Meaning |
|---|---|
| 0 | The server reports `healthy`, or `ready: true` with `--ready`. |
| 1 | The check failed or the response was invalid. |
| 3 | The CLI cannot connect to the server. |
| 5 | The server did not respond within `--timeout` (default `5s`). |

## status

```bash
lynxdb status
```

**Alias:** `st`

Server version, uptime and health, then the storage size, the number of events, parts and indexes, each index with its share of the events, and the times of the oldest and newest events. Event counts and time ranges include buffered rows. Parts and bytes measure data committed to disk.

`status` exits with code 3 when the server cannot be reached, and with code 1, after printing the status, when the server reports a health other than `healthy`. The health line lists the reasons. With authentication on, `status` needs a key with query or admin scope to read statistics.

With `--format json` or `ndjson`, and when stdout is not a terminal, it prints one JSON object:

```bash
lynxdb status --format json
```

```json
{"uptime_seconds":1,"storage_bytes":66407,"total_events":1002,"index_count":2,"part_count":3,"oldest_event":"2025-01-15T08:00:00Z","newest_event":"2026-11-23T11:19:25Z","health":"healthy","reasons":[],"indexes":[{"name":"main","events":1000,"bytes":65772,"parts":2,"retention":"0s","first_event":"2025-01-15T08:00:00.105Z","last_event":"2026-11-23T11:19:25.207039Z"},{"name":"web","events":2,"bytes":635,"parts":1,"retention":"365d","retention_override":"365d","first_event":"2026-01-15T08:00:00Z","last_event":"2026-01-15T08:00:05Z"}]}
```

`parts` counts the immutable column files that hold an index's events on disk; see [Storage settings](../configuration/storage.md).

## indexes

```bash
lynxdb indexes
```

List each index with its event count, bytes, parts, [retention](../operations/retention.md) and first and last event times. Listing requires `query` scope when authentication is on.

The `RETENTION` column shows the index's age limit, inherited from the server unless the index has an override. A value of `0s` disables age-based expiry. Size limits still apply. JSON output includes the same duration in `retention`. To see which indexes have an override, look for `retention_override` in `lynxdb status --format json`.

```bash
lynxdb indexes --format json
```

```json
{"name":"main","events":1000,"bytes":65772,"parts":2,"retention":"0s","first_event":"2025-01-15T08:00:00.105Z","last_event":"2026-11-23T11:19:25.207039Z"}
{"name":"web","events":2,"bytes":635,"parts":1,"retention":"365d","first_event":"2026-01-15T08:00:00Z","last_event":"2026-01-15T08:00:05Z"}
```

```
┌──────┬────────┬─────────┬───────┬───────────┬──────────────────────────┬─────────────────────────────┐
│ NAME │ EVENTS │ BYTES   │ PARTS │ RETENTION │ FIRST                    │ LAST                        │
├──────┼────────┼─────────┼───────┼───────────┼──────────────────────────┼─────────────────────────────┤
│ main │  1,000 │ 64.2 KB │     2 │ 0s        │ 2025-01-15T08:00:00.105Z │ 2026-11-23T11:19:25.207039Z │
│ web  │      2 │   635 B │     1 │ 365d      │ 2026-01-15T08:00:00Z     │ 2026-01-15T08:00:05Z        │
└──────┴────────┴─────────┴───────┴───────────┴──────────────────────────┴─────────────────────────────┘
(2 rows)
2 indexes
```

## indexes delete

Permanently remove an index, its settings and all its events. With authentication on, deletion requires `admin` scope.

```bash
lynxdb indexes delete old-staging
```

Check the index name at the prompt and answer `y` to confirm. Pass `--yes` (`-y`) to skip the prompt. The command requires this flag when standard input is not a terminal.

The CLI waits for deletion to finish. Use `--timeout 30m` to limit the wait to 30 minutes. If the CLI times out, the server may still finish deleting the index.

The result includes the index name (`index`), the number of events removed (`events`) and the size of its committed parts (`bytes`). Stop writers first if the index should stay deleted. Ingesting new events under the same name creates a new index with server defaults.

## partitions

List the event-time partitions of an index to see how much space each one uses.

```bash
lynxdb partitions list web --format json
```

Each row gives `start` (inclusive), `end` (exclusive), `events`, `bytes` and `parts`. Use the exact `start` from the list when dropping or detaching a partition. A date such as `2026-10-01` means midnight UTC. Listing requires `query` or `admin` scope when authentication is on. Changes require `admin` scope. The CLI waits for the operation to finish. Set `--timeout` to bound the wait, for example `--timeout 30m`.

To move a partition, detach it into a new directory on the source server. Copy that directory to the destination server, then attach it there.

```bash
lynxdb --server https://source.example.org partitions detach web 2026-10-01 --to /mnt/archive/web-20261001
lynxdb --server https://destination.example.org partitions attach web /mnt/archive/web-20261001
```

Use absolute server paths outside the data directory. The parent of the detach directory must exist. Attach keeps the archive and requires an existing index with matching storage settings and an empty partition for that time span. If late events have filled the span since detach, attach returns a conflict. An attached partition outside the retention window expires on the next [retention pass](../operations/retention.md).

To permanently remove a partition, use `drop`. The command asks for confirmation when standard input is a terminal. Pass `--yes` to skip the prompt.

```bash
lynxdb partitions drop web 2026-10-01
```

Drop, detach and attach print the affected partition's totals. New queries see the change immediately. Queries already reading a removed partition finish with their original data, and LynxDB reclaims its files once those readers finish.

## jobs

```bash
lynxdb jobs [job_id] [flags]
```

Every query on the server runs as a job: a query that finishes within the server's synchronous wait answers inline, and a longer one answers with its job handle (`lynxdb query` waits for it). The server keeps a finished job for `query.job_ttl`. `jobs` lists the jobs, the latest first, shows one, or cancels one.

| Flag | Default | Description |
|------|---------|-------------|
| `--status` | | List only jobs in this state: `running`, `canceling`, `done`, `error`, `canceled` |
| `--cancel` | `false` | Cancel the job given as the argument |

```bash
lynxdb jobs
lynxdb jobs --status running
lynxdb jobs qry_4a30e10b34a4d6a5
lynxdb jobs qry_4a30e10b34a4d6a5 --cancel
```

A query key can cancel its own jobs. Admin, full and root keys can cancel any job. After waiting up to one second, `--cancel` reports whether the job was canceled, is still stopping or had already finished. Check a stopping job again with `lynxdb jobs <id>`.

```
┌──────────────────────┬────────┬─────────────────────────────┬─────────────────────────────────────────┐
│ ID                   │ STATUS │ CREATED                     │ QUERY                                   │
├──────────────────────┼────────┼─────────────────────────────┼─────────────────────────────────────────┤
│ qry_4a30e10b34a4d6a5 │ done   │ 2026-11-17T15:47:00.446126Z │ source=main | stats count() by host     │
│ qry_3c14688355c400cf │ done   │ 2026-11-17T15:47:00.436396Z │ source=main | stats count() by level    │
│ qry_2b36ccf3a1002827 │ done   │ 2026-11-17T15:46:16.916648Z │ source=main level=ERROR | stats count() │
└──────────────────────┴────────┴─────────────────────────────┴─────────────────────────────────────────┘
(3 rows)
```

A single job shows its state, its query, the time it has run and its error, if any. A job's progress is its state and elapsed time; a finished job also has its rows. In JSON, a single job prints the server's job document, results included, and the list prints one object per job with the keys `job_id`, `status`, `query` and `created_at`. Canceling a job needs a key with the `admin` or `full` scope when auth is on. Job IDs tab-complete when [shell completion](./completion.md) is set up.

## fields

```bash
lynxdb fields [name] [flags]
```

**Alias:** `f`

The server's field catalog: every field path that the indexes hold, with the indexes that hold it. With a field name, the indexes that hold it and its 20 most common values; with `--values`, its 50 most common values and their counts.

| Flag | Short | Description |
|------|-------|-------------|
| `--values` | | With a field name: list its top values with counts |
| `--since` | `-s` | With `--values`: only events from this time until now, such as `15m`, `-1h` or `@d` |
| `--from` | | With `--values`: start of the time range, inclusive |
| `--to` | | With `--values`: end of the time range, exclusive |
| `--source` | | Only this index |
| `--prefix` | | Only fields whose names start with this text |

`--since`, `--from` and `--to` take the forms and follow the rules of [the time range of `query`](./query.md#time-range): `--from` or `--to` works alone, and `--since` with either is a usage error.

```bash
lynxdb fields
lynxdb fields --prefix st
lynxdb fields status
lynxdb fields status --values --since 1h
lynxdb fields status --values --from -1d@d --to @d
lynxdb fields --source nginx
lynxdb fields --format json
```

```
  status — top values

┌───────┬───────┐
│ VALUE │ COUNT │
├───────┼───────┤
│ 200   │   369 │
│ 500   │    86 │
│ 503   │    72 │
│ 404   │    71 │
└───────┴───────┘
```

An unknown field name fails with the closest known names. Field names tab-complete when shell completion is set up. Use the names in queries such as `source=main | stats count() by status`.

## version

```bash
lynxdb version [--short | --json]
```

| Flag | Description |
|------|-------------|
| `--short` | Print only the version string |
| `--json` | Print name, version, commit, build date, Go version, OS and architecture as JSON |

On a terminal the command prints a short table; when stdout is not a terminal it prints the JSON form.

## See also

- [Server API](../api/server.md)
- [Fields API](../api/fields.md)
- [query](./query.md)
