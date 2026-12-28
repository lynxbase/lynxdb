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
| `storage.cold_local_dir` | `LYNXDB_STORAGE_COLD_LOCAL_DIR` | `""` | Second local volume for older partitions. Its path must be separate from `data_dir`. |
| `storage.cold_local_on_missing` | `LYNXDB_STORAGE_COLD_LOCAL_ON_MISSING` | `fail` | [Startup policy for missing cold parts](#missing-cold-parts). |
| `storage.spill_dir` | `LYNXDB_STORAGE_SPILL_DIR` | `""` | Scratch directory for out-of-core spill files. Empty defaults to `<data_dir>/spill`. |
| `storage.max_spill_bytes` | `LYNXDB_STORAGE_MAX_SPILL_BYTES` | `0` | Hard disk byte cap for out-of-core spill files. Zero auto-sizes to `min(64gb, 50% of free space on spill_dir)`. |
| `storage.partition` | `LYNXDB_STORAGE_PARTITION` | `24h` (shown as `1d`) | Default partition width for a new index. `0` means `24h`. |
| `storage.flush_interval` | `LYNXDB_STORAGE_FLUSH_INTERVAL` | `0s` | Age at which buffered input becomes eligible for a timed flush. `0` means one second. |
| `storage.time_fields` | `LYNXDB_STORAGE_TIME_FIELDS` | `[_time, timestamp, "@timestamp", time, ts]` | Default timestamp field paths for new indexes, tried in this order. Use a comma-separated list in the environment variable. |
| `storage.sort_key` | `LYNXDB_STORAGE_SORT_KEY` | `[]` | Default sort key for new indexes. An empty key orders rows by event time. Use a comma-separated list in the environment variable. See [Sort key](#sort-key). |
| `storage.part_dictionary` | `LYNXDB_STORAGE_PART_DICTIONARY` | `false` | Whether new indexes keep part dictionaries. See [Part dictionary](#part-dictionary). |
| `storage.word_index` | `LYNXDB_STORAGE_WORD_INDEX` | `true` | Whether new indexes keep lists of the frequent words of their large text columns. See [Word index](#word-index). |
| `storage.ngram_filter` | `LYNXDB_STORAGE_NGRAM_FILTER` | `true` | Whether new indexes keep per-block 4-gram filters for substring, wildcard and regex pruning. See [N-gram filter](#ngram-filter). |

The settings above require a restart. Existing indexes reopen with their saved sort key, time fields, partition width, part dictionary, word index and n-gram filter settings.

## Merge scheduling

A backfill into one day can run several merges at once. Each job takes a separate group of sorted runs in that partition. A job can use several workers to merge key ranges. All indexes share the worker pool and [merge memory](#merge-memory).

All eight settings below default to `0` and support [live reload](./overview.md#reloading-a-running-server). The last column explains what zero selects.

| Key | Nonzero values | Default behavior |
|-----|----------------|------------------|
| `storage.merge_fan_in` | 2 to 64 runs from the same tier per group | Group 16 runs. |
| `storage.merge_max_concurrent` | 1 to 65536 jobs per index, including explicit compaction | Allow four background jobs per index. Explicit compaction has no additional per-index cap. |
| `storage.merge_workers` | 1 to 65536 workers across the server | Adjust to foreground activity and backlog. |
| `storage.merge_backlog` | Positive number of runs due in one index | Start increasing worker capacity at 32 runs and reach the full boost at 64. |
| `storage.merge_boost_workers` | 1 to 65536 workers during contention in automatic mode | Boost up to half of `GOMAXPROCS`, with at least one worker. |
| `storage.lone_rewrite_workers` | 1 to 65536 concurrent rewrites of single flushed runs across indexes | Allow up to two, limited by `GOMAXPROCS`. |
| `storage.merge_memory` | Positive byte size such as `4gb` | Start at 20% of effective process memory and borrow idle query capacity. |
| `storage.merge_defer_word_index_tier` | Output tier from 1 to 64 | Build configured word lists and dictionaries on every merge. |

For example, to allow two jobs per index and delay expensive text indexing until tier 2, put these settings in the server configuration file.

```yaml
storage:
  merge_max_concurrent: 2
  merge_fan_in: 16
  merge_defer_word_index_tier: 2
```

Run `lynxdb config validate` and then `lynxdb config reload` against the same file the server uses. You can also [patch the running configuration](../api/server.md#patch-apiv1config). Lowering a limit lets existing jobs finish and keeps their reservations charged until release. Use the [environment variables](./environment-variables.md#storage) or [server flags](../cli/server.md#merge-settings) for startup overrides. Reload reads the file and environment again without reapplying flags.

### Tuning a backfill

With a fan-in of 16, 48 new runs can supply three jobs in the same partition if the job cap, workers and memory permit. Starting at half the backlog threshold, the scheduler prefers lower tiers so new flushes can coalesce while deeper merges wait. The threshold counts runs, and a run can contain several part files.

With automatic workers, an idle server can use all of `GOMAXPROCS`. During contention on a 32-CPU server the default allowance grows from 8 to 16 workers as the busiest index accumulates runs. On servers with more than one CPU, the automatic boost leaves at least one CPU for foreground work. A positive `merge_workers` fixes the worker limit and overrides `merge_boost_workers`.

Watch [merge and ingest metrics](../operations/monitoring.md) together. If `lynxdb_storage_parts` and `lynxdb_storage_runs_to_merge` keep growing while workers and memory are available, try increasing `merge_max_concurrent`. If ingest slows or buffer waits rise, reduce the job or worker limit. Compare both ingest rate and time from the first write until `lynxdb_storage_runs_to_merge` and `lynxdb_storage_merges_running` reach zero.

### Deferred indexing

Tier 0 holds flushed runs. With `merge_defer_word_index_tier: 2`, an intermediate local merge producing tier 1 skips word lists, part dictionaries and Zstd dictionary training. Queries still return exact results by scanning the relevant columns or text pages when lists are absent. Text queries can read more data until the next rewrite.

Higher tiers, quiet closed-partition rewrites, explicit compaction and cold compaction use the index's configured settings. A marker on each deferred part survives restarts so even a single remaining run can be rewritten. Setting the threshold back to zero affects new merges. To trigger the final rewrite after a backfill, request [explicit compaction](../api/ingest.md#post-indexesindexcompact).

## Merge memory

Background merges, explicit compactions and Parquet loads share `storage.merge_memory` across indexes. The automatic budget starts at 20% of effective process memory and can reach 45% by borrowing idle query capacity. The server uses `GOMEMLIMIT` when set, otherwise 85% of host or cgroup memory. A positive value sets a fixed ceiling capped at the effective memory limit.

The budget covers reservations for decoded blocks and dictionaries. Leave room for memory-mapped files, query results, ingest buffers and the Go runtime. The process's resident memory can exceed the merge budget.

When a range would exceed the budget, the store merges fewer runs at a time. If even the smallest merge cannot fit, increase `storage.merge_memory` and reload the configuration.

## Missing cold parts

Keep `storage.cold_local_on_missing: fail` to refuse startup when the manifest references a missing cold volume or part file. Use `set_aside` only if you can accept incomplete query results while that data is unavailable.

In `set_aside` mode, the server opens the available parts and accepts new writes on the hot volume. The manifest keeps the missing entries and reserves their file names. Queries omit rows in the missing parts.

If an earlier version accepted writes with the cold volume offline, stop the server and preserve copies of both volumes before restarting. A reused file name can leave a cold part without its original manifest entry. Remounting alone cannot recover that entry. See [backup and restore](../operations/backup-restore.md).

To bring the missing parts back, stop the server, restore the original volume or files at the configured path, set the policy to `fail` and restart. Verify row counts for the affected time ranges.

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

## N-gram filter {#ngram-filter}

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

Ingested events wait in memory, then the store writes them as a sorted run. The flusher checks the age of buffered input against `storage.flush_interval`. Full buffers, a sync or graceful shutdown can trigger a flush sooner. After the manifest commit, the disk parts replace the buffered rows for new queries.

HTTP queries can read buffered rows as soon as ingest acknowledges them. Storage stats count these rows and report the bytes in committed parts. See [Acknowledgements and visibility](../architecture/storage.md#acknowledgements-and-visibility).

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
