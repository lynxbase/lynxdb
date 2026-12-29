---
title: Storage Settings
description: Configure the data directory, time partitions, flushing, event time and retention of the LynxDB columnar store.
---

# Storage Settings

The `storage` section sets defaults for new indexes and the flush interval for all stores. The top-level `data_dir` and `retention` control where the server stores events and when it drops old partitions.

| Key | Env var | Default | Description |
|-----|---------|---------|-------------|
| `data_dir` | `LYNXDB_DATA_DIR` | `$XDG_DATA_HOME/lynxdb` or `~/.local/share/lynxdb` | Root directory of the indexes. Empty keeps them in a temporary directory that is removed at shutdown. |
| `retention` | `LYNXDB_RETENTION` | `7d` | Default age limit. `0` disables age retention for indexes that inherit it. |
| `storage.min_free_space` | `LYNXDB_STORAGE_MIN_FREE_SPACE` | `0` | Pause ingest below this much free space on the index volume, for example `2gb`. Zero disables the threshold. A full disk still pauses ingest. |
| `storage.max_bytes` | `LYNXDB_STORAGE_MAX_BYTES` | `0` | Remove the oldest partitions above this combined size of all indexes. Zero disables the limit. |
| `storage.max_open_fds` | `LYNXDB_STORAGE_MAX_OPEN_FDS` | `0` | [Local part and sidecar file descriptors](#local-part-mappings-and-file-descriptors) across all indexes. Zero means unlimited. Hot-reloadable. |
| `storage.max_mapped_parts` | `LYNXDB_STORAGE_MAX_MAPPED_PARTS` | `0` | [Admission target for local part and sidecar mappings](#local-part-mappings-and-file-descriptors) across all indexes. Zero means unlimited. Hot-reloadable. |
| `storage.merge_memory` | `LYNXDB_STORAGE_MERGE_MEMORY` | `0` | [Memory for merges](#merge-memory) across all indexes, for example `16gb`. Zero auto-sizes to 20% of effective host or cgroup memory (`RootPool.Merge`). Hot-reloadable. |
| `storage.merge_workers` | `LYNXDB_STORAGE_MERGE_WORKERS` | `0` | Server-wide cap on concurrent background merge workers across all indexes. Zero enables automatic adaptive pacing (`max(2, GOMAXPROCS/4)` under contention, ramping to `storage.merge_boost_workers` under backlog, and using all `GOMAXPROCS` when idle). Hot-reloadable. |
| `storage.merge_fan_in` | `LYNXDB_STORAGE_MERGE_FAN_IN` | `0` | Number of runs per tier combined in one tiered merge (`0` means `16`; otherwise `2` to `64`). Hot-reloadable. |
| `storage.merge_max_concurrent` | `LYNXDB_STORAGE_MERGE_MAX_CONCURRENT` | `0` | Maximum concurrent merge jobs per index and per partition (`0` caps each partition at `max(2, min(4, GOMAXPROCS/4))` while letting distinct partitions and explicit `Compact()` run in parallel up to the worker pool and merge budget). Hot-reloadable. |
| `storage.merge_backlog` | `LYNXDB_STORAGE_MERGE_BACKLOG` | `0` | Schedulable tiered run watermark at which merge workers reach full boost (`0` means `64`; worker boost and non-yielding merge writes start at half). Hot-reloadable. |
| `storage.merge_boost_workers` | `LYNXDB_STORAGE_MERGE_BOOST_WORKERS` | `0` | Busy-backlog worker ceiling in auto mode (`0` means `GOMAXPROCS/2`, capped at `GOMAXPROCS`). Hot-reloadable. |
| `storage.lone_rewrite_workers` | `LYNXDB_STORAGE_LONE_REWRITE_WORKERS` | `0` | Server-wide cap on concurrent single-run flush and deferred-index rewrites across indexes (`0` means up to `2`). Hot-reloadable. |
| `storage.merge_defer_word_index_tier` | `LYNXDB_STORAGE_MERGE_DEFER_WORD_INDEX_TIER` | `0` | Defer word index, n-gram filter, and dictionary construction on local intermediate merge outputs below this tier (`0` builds indexes on every merge). Quiet closed-partition passes, higher tiers, explicit `Compact()`, and cold compaction rewrite deferred parts with full indexes. Hot-reloadable. |
| `storage.spill_dir` | `LYNXDB_STORAGE_SPILL_DIR` | `""` | Scratch directory for out-of-core spill files. Empty defaults to `<data_dir>/spill`. |
| `storage.max_spill_bytes` | `LYNXDB_STORAGE_MAX_SPILL_BYTES` | `0` | Hard disk byte cap for out-of-core spill files. Zero auto-sizes to `min(64gb, 50% of free space on spill_dir)`. |
| `storage.partition` | `LYNXDB_STORAGE_PARTITION` | `24h` (shown as `1d`) | Default partition width for a new index. `0` means `24h`. |
| `storage.flush_interval` | `LYNXDB_STORAGE_FLUSH_INTERVAL` | `0s` | Age at which buffered input becomes eligible for a timed flush (`0` means one second). Hot-reloadable. |
| `storage.flush_bytes` | `LYNXDB_STORAGE_FLUSH_BYTES` | `0` | Buffered input byte threshold triggering an asynchronous flush (`0` follows `storage.buffer_bytes` with a `128mb` shred target; clamped to effective `storage.buffer_bytes`). Hot-reloadable. |
| `storage.buffer_bytes` | `LYNXDB_STORAGE_BUFFER_BYTES` | `0` | Per-index buffered input byte cap before backpressure (`0` derives `8 * storage.flush_bytes`, `1gb` default; always clamped to `RootPool.Ingest` headroom). Hot-reloadable. |
| `storage.flush_part_min_rows` | `LYNXDB_STORAGE_FLUSH_PART_MIN_ROWS` | `0` | Minimum rows per Tier-0 part cut from a flushed run (`0` means `4 * BlockRows` = `65536`). Hot-reloadable. |
| `storage.flush_max_parts` | `LYNXDB_STORAGE_FLUSH_MAX_PARTS` | `0` | Maximum Tier-0 parts cut from one flushed partition run (`0` means `4 * GOMAXPROCS`). Hot-reloadable. |
| `storage.time_fields` | `LYNXDB_STORAGE_TIME_FIELDS` | `[_time, timestamp, "@timestamp", time, ts]` | Default timestamp field paths for new indexes, tried in this order. Use a comma-separated list in the environment variable. |
| `storage.sort_key` | `LYNXDB_STORAGE_SORT_KEY` | `[]` | Default sort key for new indexes. An empty key orders rows by event time. Use a comma-separated list in the environment variable. See [Sort key](#sort-key). |
| `storage.part_dictionary` | `LYNXDB_STORAGE_PART_DICTIONARY` | `false` | Whether new indexes keep part dictionaries. See [Part dictionary](#part-dictionary). |
| `storage.word_index` | `LYNXDB_STORAGE_WORD_INDEX` | `true` | Whether new indexes keep lists of the frequent words of their large text columns. See [Word index](#word-index). |
| `storage.ngram_filter` | `LYNXDB_STORAGE_NGRAM_FILTER` | `true` | Whether new indexes keep per-block 4-gram filters for substring, wildcard and regex pruning. See [N-gram filter](#n-gram-filter). |

Changes to the local part-pool limits, merge concurrency, memory, fan-in, backlog, boost, lone-rewrite, deferred-index, and flush sizing settings take effect immediately via `PATCH /config` or `SIGHUP`. Changes to the other server storage settings take effect on restart. Existing indexes reopen with their saved sort key, time fields, partition width, part dictionary, word index and n-gram filter settings.

## Local part mappings and file descriptors

The local part pool is shared across indexes. Both limits are disabled by default.

- `storage.max_open_fds` controls opens of local part and sidecar files. On Unix, LynxDB closes the file descriptor after a successful memory mapping; the mapping remains valid. Where the platform requires the file to remain open, pinned mappings may temporarily exceed this limit. Other process descriptors (sockets, WAL files and other files) are not counted by this setting.
- `storage.max_mapped_parts` limits admission to the local part pool. Queries read parts in bounded windows, evicting unused mappings as needed. Operations that need several parts at once, such as multi-part merges or reads with dependent `.lxblob` sidecars, may temporarily exceed the target. The pool evicts unused entries as leases are released.

Neither setting is a byte limit, a process RSS limit, or an operating-system VMA limit. One part can require more than one mapping. Leave headroom for the rest of the process and account for the operating system's file descriptor and mapping limits when choosing values.

Both settings can be changed via `PATCH /api/v1/config` or `SIGHUP`. With authentication enabled, the PATCH requires a root key. A reduction in the target cannot evict mappings still in use.

Scrape [`/metrics`](../api/server.md#get-metrics) to observe the pool:

| Metric | What it measures |
| --- | --- |
| `lynxdb_storage_part_pool_max_mapped_parts` | Configured mapping admission target; zero means unlimited. |
| `lynxdb_storage_part_pool_mapped_parts` | Resident local parts and sidecars tracked by the pool, not individual VMAs. |
| `lynxdb_storage_part_pool_pinned_parts` | Local parts currently pinned for readers or merges. |
| `lynxdb_storage_part_pool_evictions_total` | Cumulative mapping evictions. |
| `lynxdb_storage_part_pool_soft_limit_overshoots_total` | Cumulative temporary admissions above the target for merges or sidecars, not the number of excess mappings currently resident. |

Compare the mapped and pinned gauges with the configured target during ingestion and concurrent queries, and use `increase(lynxdb_storage_part_pool_soft_limit_overshoots_total[5m])` to see whether temporary over-target admissions occurred. The counter alone does not measure their size, duration or memory use.

## Merge memory

Set `storage.merge_memory` to limit the memory used by merges across all indexes. Merges during Parquet loads share the budget with background merges and explicit compactions.

The default is `20%` of effective process memory (`GOMEMLIMIT` when set, or `85%` of host or cgroup v2 `memory.max` RAM otherwise), unified with ingest, cache, and query pools under `RootPool`. Values exceeding the effective memory limit are clamped with a startup warning.

The budget covers reservations for decoded blocks and the dictionaries that merges gather. Leave room for memory-mapped files, query results, ingest buffers and the Go runtime. The process's resident memory can exceed the merge budget.

When a range would exceed the budget, the store merges fewer runs at a time. If even the smallest merge cannot fit, increase `storage.merge_memory` via `PATCH /config` or `SIGHUP` (or restart the server) so blocked partitions retry immediately.

## Sort key

An index's sort key lists the field paths that order the rows within a run. The leading fields are available for key-range pruning and, for eligible plans, ordered aggregation. With an empty key, the store orders rows by event time. See [Sort key pruning](../architecture/indexing.md#sort-key-pruning) for query examples.

## Part dictionary

An index created with `part_dictionary: true` keeps one dictionary per part for each string column whose values repeat across the blocks of that part, and the blocks store codes of it. The writer chooses the columns: fields outside the sort key whose values mostly share one length, such as account and content identifiers, where the dictionary and the codes take at least a quarter less than the per-block forms. Filters, groupings and distinct counts on such a column work on the codes. [Parts](../architecture/storage.md#parts) describes the format, and [Column metadata and exact counts](../architecture/indexing.md#column-metadata-and-exact-counts) how queries use it.

The setting is `false` by default. Set it for one index when you create it:

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/bluesky \
  -H 'Content-Type: application/json' \
  -d '{"time_fields": ["time_us"], "partition": "1d", "part_dictionary": true}'
```

`storage.part_dictionary: true` makes it the default for indexes created afterwards. An index keeps the value it was created with. Its merges write parts the same way, and a `settings.json` that lacks the field belongs to an index without part dictionaries.

The setting makes the store smaller and speeds up hot aggregations on a string field of many values. The load takes longer and holds more memory. One measurement loaded 1 billion Bluesky events on an AWS `m6i.8xlarge` with a gp3 volume at 16,000 IOPS and ran the same queries on the same machine without the setting and with it. The answers were equal.

| Index design | `part_dictionary` | Size | Load, ingest and merge | Peak resident memory during load |
|---|---|---|---|---|
| `time_fields` only, daily partitions | `false` | 107.8 GB | 1001 to 1011 s | 47.1 GiB |
| | `true` | 99.9 GB | 1106 s | 59.2 GiB |
| Daily partitions, sort key `kind`, `commit.operation`, `commit.collection`, `did` | `false` | 93.3 GB | 609 s | 67 GiB |
| | `true` | 83.4 GB | 645 s | 68.6 GiB |
| One partition, the same sort key | `false` | 91.9 GB | 799 to 813 s | 75.6 to 79.3 GiB |
| | `true` | 79.5 GB | 909 s | 82.2 GiB |

Query times changed only in the first design, where the account field `did` is in no sort key and aggregations hash it. With the parts in the page cache, four aggregations by account ran 2.5 to 9 times faster and their peak memory fell from 13.5 to 6.9 GiB:

| Query | `false` | `true` |
|---|---|---|
| Events and distinct accounts by collection | 5.2 s | 2.06 s |
| Accounts whose posts span the longest time | 3.9 s | 1.53 s |
| Accounts with the most events | 10.2 s | 1.15 s |
| Distinct accounts | 4.4 s | 0.97 s |

Two of them were slower on a cold run. The query for the longest spans took 19.2 s instead of 12.3 s, although it read 6.4 GiB instead of 13.1 GiB, and the count of distinct accounts took 11.3 s instead of 9.2 to 9.9 s. In the two designs with the sort key, none of 30 queries ran faster or slower.

Set it for an index whose hot aggregations by such a field matter more than the load. With a sort key that includes the field, the setting made the store 11 to 13% smaller and the load 6 to 14% slower, and left the query times as they were.

## Word index

An index created with `word_index: true`, the default, lists in each block the rows of the words that many of its rows hold, in every string column large enough for a token filter of its own, and answers searches for those words from the lists; [Lists of frequent words](../architecture/indexing.md#lists-of-frequent-words) describes which words and what the lists answer. With `word_index: false` its merges build no lists, and its searches run as they do on flushed runs, by the token filters and the text. Set it for one index when you create it:

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/metrics \
  -H 'Content-Type: application/json' \
  -d '{"word_index": false}'
```

`storage.word_index: false` makes it the default for indexes created afterwards. An index keeps the value it was created with, and a `settings.json` that lacks the field belongs to an index with lists. Turn it off for an index that is filtered by fields and aggregated rather than searched for words; the lists cost load time, and a search for a word without them reads the text of every block it does not rule out, as the [indexing guide](../architecture/indexing.md#lists-of-frequent-words) measures.

## N-gram filter

An index created with `ngram_filter: true`, the default, stores per-block 4-gram filters (and a 32-byte canonical character filter on dedicated high-entropy columns that exceed 32,768 distinct 4-grams in a block) alongside its token filters, so substring, wildcard and regular-expression predicates of at least four canonical folded bytes (`contains`, `like`, `ilike`, `*text*`, `regexp_match`) skip blocks and unrelated columns before decoding text; see [Token filters](../architecture/indexing.md#token-filters). `GET /api/v1/indexes`, `GET /api/v1/indexes/{index}` and `GET /api/v1/stats` report the bytes used by these filters as `ngram_bytes` (a subset of `filter_bytes`). Set `ngram_filter: false` for one index when you create it to omit n-gram filters:

```bash
curl -s -X PUT localhost:3100/api/v1/indexes/metrics \
  -H 'Content-Type: application/json' \
  -d '{"word_index": false, "ngram_filter": false}'
```

`storage.ngram_filter: false` makes it the default for indexes created afterwards. An index keeps the value it was created with, and a `settings.json` that lacks the field belongs to an index with n-gram filters enabled. Parts written in earlier versions (30 to 35) remain readable without n-gram filters and acquire them when merged unless `ngram_filter` is `false`. Turn it off for an index that is queried only by exact fields, numbers or whole tokens and never by substrings, mid-token wildcards or regular expressions.

## Indexes

An index is a store under `data_dir/indexes/<index>/`. Its `settings.json` records `sort_key`, `time_fields`, `partition`, `part_dictionary`, `word_index`, `ngram_filter` and any `retention` or `retention_size` override. Create the index with [`PUT /api/v1/indexes/{index}`](../api/ingest.md#put-indexesindex) to set those values explicitly. The first ingest to a new index creates it with the server defaults. Use `GET /api/v1/indexes/{index}` to see the resolved settings. You can [change retention](../operations/retention.md#set-retention-for-one-index) without restarting. Changing other settings requires a new index.

An index name holds ASCII letters, digits, dots, hyphens and underscores. It must have no leading dot and fit within 255 bytes. Native ingest returns `400 VALIDATION_ERROR` for an invalid name.

## Writing events

Ingested events wait in memory, then the store writes them as a sorted run. The flusher checks the age of buffered input against `storage.flush_interval` and its size against `storage.flush_bytes` / `storage.buffer_bytes` (clamped to `RootPool.Ingest` headroom). Full buffers, a sync or graceful shutdown can trigger a flush sooner. After the manifest commit, the disk parts replace the buffered rows for new queries.

HTTP queries can read buffered and in-flight rows as soon as ingest acknowledges them, so enlarging `storage.flush_interval` or `storage.flush_bytes` adds no query visibility lag. Under `ingest.durability: memory` (default), larger flush windows widen the un-flushed in-memory window at risk on an unclean crash. Under `ingest.durability: local_wal` or `s3_durable`, crash durability remains governed by `ingest.wal.commit_interval` and `ingest.wal.batch_bytes`, while less frequent flushes hold `WALWatermarkSeq` longer and retain more WAL segments on disk (increasing recovery replay time) until each flush commits and truncates the WAL. See [Acknowledgements and visibility](../architecture/storage.md#acknowledgements-and-visibility).

The store merges runs in the background, so that a query meets few of them. A quiet, closed partition can be merged into one run. See [Merges and snapshots](../architecture/storage.md#merges).

## Event time

The store tries timestamp candidates from the index's `time_fields` in order. A usable value is one of the following.

- a number: seconds, milliseconds, microseconds or nanoseconds since the Unix epoch, told apart by its size;
- text: a date, `T` or a space, a time of day with or without a fraction of a second, and a zone as `Z` or an offset such as `+02:00`; without a zone the time is in UTC. Text that holds only digits is read as an epoch number.

A field that holds something else is skipped, and the next one is tried. An event without any of the fields gets the time of its arrival. The time is returned as `_time`, and the field it came from keeps its value:

```bash
lynxdb query --file backend_server.log 'source=main | head 1 | fields _time, timestamp, service'
```

```json
{"_time":"2026-02-10T08:12:03.045Z","service":"user-service","timestamp":"2026-02-10T08:12:03.045Z"}
```

`time_fields` are paths: a member of an object is named like `http.request_time`.

## Partitions

The index's saved `partition` width divides event time into intervals aligned to the Unix epoch. With the 24-hour default, one partition is one UTC day. Merges operate within a partition and retention drops whole partitions. Time-bounded scans use the event-time bounds of parts and blocks.

A smaller width lets retention drop data in smaller steps and can produce more runs. Choose the width when creating the index.

## Retention

At startup and once a minute, the server drops committed partitions whose end is at or before `now - retention`. An event that arrives late follows the same rule as the rest of its partition. With the defaults, a daily partition becomes eligible seven days after its end. `retention: 0s` disables age retention. The same pass enforces the index and server [size limits](../operations/retention.md#limit-storage-by-size).

## Free disk space

With `storage.min_free_space` set, the server checks available space at startup and once a second. Falling below the threshold pauses ingest across all indexes. A write that exhausts the volume or disk quota pauses ingest immediately, even with the threshold disabled. Queries and retention continue. Low free space alone never triggers deletion.

Leave enough headroom for incoming data between checks, buffered writes, Parquet uploads and temporary merge output. Ingest resumes automatically once there is enough space. After a disk-full error, the server also retries buffered writes and checks that it can write to the volume. See [Disk full](../operations/troubleshooting.md#disk-full).

## Complete Example

```yaml
data_dir: "/var/lib/lynxdb"
retention: "30d"

storage:
  partition: "24h"
  flush_interval: "1s"
  time_fields: ["_time", "timestamp", "@timestamp", "time", "ts", "event.created"]
  part_dictionary: false
  word_index: true
  ngram_filter: true
```

## Related

- [Ingest Settings](./ingest.md)
- [Server Settings](./server.md)
- [Performance Tuning](../operations/performance-tuning.md)
