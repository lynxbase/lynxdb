---
title: Retention and Data Lifecycle
description: Configure LynxDB data retention -- time partitions, whole-partition expiry and measuring storage use.
---

# Retention and Data Lifecycle

LynxDB removes whole time partitions when they expire or when their combined size exceeds a configured limit.

## Retention Policy

The global `retention` setting supplies the age limit for indexes without an override.

| Config Key | `retention` |
|---|---|
| **Env Var** | `LYNXDB_RETENTION` |
| **Default** | `7d` |
| **Applies** | At server start |

```yaml
retention: "30d"
```

```bash
# Through the environment
LYNXDB_RETENTION=30d lynxdb server

# In the config file, then restart the server
lynxdb config set retention 30d
sudo systemctl restart lynxdb
```

A duration is a Go duration (`6h`, `90m`) or a number of days (`7d`, `90d`, `365d`). `0` disables expiration by age.

## Set retention for one index

Set a longer age limit before loading historical data. For example, create `audit` with a year of retention.

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/audit \
  -H 'Content-Type: application/json' \
  -d '{"retention":"365d"}'
```

For an existing index, use [PATCH](../api/ingest.md#patch-indexesindex) with an `admin` key when authentication is on. The new limit applies immediately to incoming events. The next pass permanently removes any partitions outside the shorter window. Back up the data first if you might need it.

```bash
curl -s -X PATCH localhost:3100/api/v1/indexes/audit \
  -H 'Content-Type: application/json' \
  -d '{"retention":"90d"}'

lynxdb indexes
```

Use `{"retention":null}` to follow the server default again. Use `{"retention":0}` to disable expiry by age for this index. Both [size limits](#limit-storage-by-size) still apply.

## How Retention Works

Events are partitioned by event time. The saved partition width can differ by index. `storage.partition` defaults to `24h` for new indexes, so each partition with that width covers one UTC day.

1. A retention pass runs when the server starts and then once a minute.
2. For each index with an age limit, it removes committed partitions ending at or before `now - retention` using that index’s effective limit.
3. For each index over its `retention_size`, it removes the oldest remaining partitions until the index fits.
4. If the total still exceeds `storage.max_bytes`, it removes the oldest remaining partitions across all indexes. The server orders them by UTC start time, breaking ties by index name.
5. A removed partition's part files are deleted once no running query reads them.

- Deletion happens a whole partition at a time. With `retention: 7d` and daily partitions, the events of a day are deleted on the first pass after that day ended at least seven days ago. A row becomes eligible for removal approximately seven to eight days after its event time.
- A smaller partition width makes deletion finer and can produce more partitions.
- The event timestamp assigns the partition even when a log arrives late.

## Limit storage by size

Set a combined limit and leave room for writes and merges on the volume. Both settings take effect at startup.

```yaml
storage:
  max_bytes: 100gb
  min_free_space: 5gb
```

Set a smaller limit for an index when you [create it](../api/ingest.md#put-indexesindex).

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/web \
  -H 'Content-Type: application/json' \
  -d '{"partition":"1h","retention_size":"20gb"}'
```

The two size limits default to zero (unlimited). Use bytes or a size such as `512mb` or `2gb`. Each limit counts the `bytes` reported by `GET /api/v1/indexes`. This includes the filters in committed parts. Buffered events, temporary files and parts held only by running queries do not count. Usage can exceed the limit between passes. Every index participates in the combined limit.

:::caution
A limit smaller than the newest partition can remove the entire index contents, including recent events. Choose a partition width small enough for the busiest interval to fit. A partition can receive new events after removal.
:::

## Move or remove one partition

Run `lynxdb partitions list web` to see the time boundaries, event count and disk usage of each partition in `web`. Use its start time to [detach or drop that partition](../cli/status.md#partitions). Ingest and queries continue during the initial archive copy. Before publishing it, the server pauses writes to that index, flushes pending events and adds any new parts for the same interval. Queries keep reading throughout.

To restore the data, attach the archive to an index with the same settings and an empty interval. If the interval already falls outside the destination's retention window, its next retention pass can remove it immediately. Set the destination's retention before importing historical data.

A detach makes the archive durable before removing the live partition. After an interrupted detach, check both the partition list and the archive directory. A failure during export can leave an incomplete archive and a live partition. A failure after export can leave both complete copies. Use a fresh destination path to retry a detach of a live partition.

## Events older than the retention

Ingest refuses events from partitions already past the age cutoff. With `retention: 7d`, a log file from last month sent to the server stores nothing: raise `retention`, or set it to `0s`, before loading old data.

`POST /api/v1/ingest` and `POST /api/v1/ingest/raw` count such events as `expired` in their answer, and `lynxdb ingest` prints the count:

```json
{"data": {"accepted": 1, "failed": 0, "expired": 1}}
```

Every protocol counts them in the `lynxdb_ingest_events_expired_total` metric, and the server logs the count at `WARN` once a minute while it grows:

```text
time=2026-11-23T11:49:10.180+01:00 level=WARN msg="ingest refused events older than the retention" events=889
```

## Monitoring Retention

Check the oldest event and the storage in use:

```bash
lynxdb status
```

```text
  Oldest         2026-02-10T08:12:03Z
```

```bash
lynxdb status --format json | jq '{total_events, storage_bytes, oldest_event}'
```

Each removed partition produces one `WARN` record. The reason is `age`, `retention_size` or `max_bytes`. Age removals include the cutoff in UTC.

```text
time=2026-11-17T17:03:37.221+01:00 level=WARN msg="retention removed partition" index=main start=2026-11-15T00:00:00.000Z events=26 bytes=3978 reason=max_bytes
```

A pass that fails for an index logs `msg="retention failed"` with the index and the error, and the next pass tries again.

## Changing server defaults

Changes to `retention`, `storage.max_bytes` and `storage.min_free_space` take effect after a restart. A `lynxdb config reload` leaves it unapplied and logs it as a change that needs a restart.

```bash
# Keep more
lynxdb config set retention 90d
sudo systemctl restart lynxdb

# Keep less (the first pass after the restart deletes the expired partitions)
lynxdb config set retention 7d
sudo systemctl restart lynxdb
```

:::caution
Decreasing the server retention deletes expired partitions at the first pass after the restart in indexes that inherit the setting. This cannot be undone. Take a backup first if you may need the data.
:::

## Estimating Storage Needs

Compression depends on the data, so measure it on your own logs. Ingest a representative sample into a test index and compare its size with the size of the input:

```bash
lynxdb ingest sample.log --index sizing
lynxdb indexes
```

`BYTES` is the size of the index's part files. Multiply the bytes per day by the retention period in days, plus one partition, for the disk the data needs.

## Next Steps

- [Storage Settings](/docs/configuration/storage) -- `partition`, `flush_interval` and `time_fields`
- [Backup and Restore](/docs/operations/backup-restore) -- protect against data loss
- [Performance Tuning](/docs/operations/performance-tuning) -- tune ingest and queries
