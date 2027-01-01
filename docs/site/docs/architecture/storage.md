---
sidebar_position: 2
title: Storage
description: Follow a LynxDB event through time partitioning, sorted runs, immutable parts, manifest commits, merges and recovery.
---

# Storage

Each native LynxDB index is a columnar store. Incoming rows stay in memory until a flush writes them to immutable parts. The manifest commits the new parts as a group, then the store publishes them to readers. Compaction and retention use the same commit mechanism to replace or remove parts.

The native store has three storage modes (`storage.mode`):

- `local` (default): parts and manifests live on local storage.
- `hybrid`: hot parts are local; closed partitions can be moved to S3.
- `s3_primary`: durable parts and catalog state live on S3, while local storage can hold pending staged writes and cache data.

The file layout and local filesystem operations below describe the local store. Do not treat the local directory of a hybrid or S3-primary deployment as a complete backup; use the [online backup guide](../operations/backup-restore.md). Reading existing external Parquet or Iceberg data via `--lake` is a separate path from these native storage modes.

## The data directory

```text
<data_dir>/
  lynxdb.pid
  auth/                         # if API keys are configured
  tls/                          # if the server generates its certificate
  indexes/
    main/
      settings.json
      MANIFEST
      MANIFEST.end
      0000000000000000.part
      0000000000000001.part
    web/
      settings.json
      MANIFEST
      MANIFEST.end
      0000000000000000.part
      lost+found/               # if recovery set aside any files
```

| File | Contents |
| --- | --- |
| `<index>/settings.json` | The index's sort key, timestamp field list, partition width, dictionary, word index and n-gram filter settings, and retention overrides. The server reads this file each time it opens the index. |
| `<index>/MANIFEST` | Checksummed records of the live part set. Each addition includes the file name, run ID, tier and partition number. |
| `<index>/MANIFEST.end` | Checksummed marks for the recorded manifest length, identified by the first record's checksum. |
| `<index>/*.part` | Immutable files containing column data and scan metadata. File IDs are local to the index. |
| `<index>/*.part.tmp` | Files under construction. Publication gives them their final `.part` name. |
| `<index>/lost+found/` | Finished part files set aside by [recovery](#recovery). |

An index can be created explicitly with `PUT /api/v1/indexes/{index}`. The first append to a new index creates it with the server's defaults. Its name uses ASCII letters, digits, dots, hyphens and underscores, with a maximum of 255 bytes and no leading dot. Native ingest and the index creation endpoint return `400 VALIDATION_ERROR` for invalid names. The default index is `main`.

The engine fills omitted settings from the server configuration and writes the resolved settings to a temporary directory named `.<index>.new`. It syncs the file and directory, renames the directory into place and syncs the indexes directory. Startup removes staging directories left by interrupted creations. The server opens each index with its saved settings.

Repeating the creation request with compatible settings returns the existing index. A different setting returns `409 CONFLICT`. The age limit can change through [PATCH](../api/ingest.md#patch-indexesindex). The server writes and syncs a replacement settings file, renames it over `settings.json` and syncs the directory. An index without an explicit age limit follows the server default. See [Storage Settings](../configuration/storage.md) and the [index creation API](../api/ingest.md#put-indexesindex).

A server with an empty `data_dir` uses a temporary directory for its local store state. Local queries over files or stdin that require ingestion also use temporary stores, which are removed when the database closes normally. Direct queries over compatible local Parquet files bypass those temporary native parts; see [Local queries and the server](./overview.md#two-ways-to-run).

## From events to rows

The store takes one object per NDJSON line. It skips empty lines. A line that cannot be parsed as a JSON object becomes a text row with `_raw` in the server's store configuration. Valid object lines keep their fields, including an explicit `_raw` if the sender provided one. The store creates no raw copy of a parsed object.

The JSON parser writes directly into typed column builders. A nested member such as `{"http":{"status":503}}` becomes the path `http.status`. One path can have separate integer, float, string, boolean and null columns in the same block. Presence information distinguishes an omitted field from an explicit JSON null. Arrays and some nested or empty objects use the binary variant format. When the shredding batch runs out of space for new paths, it retains the extra members in a variant object at `_rest`.

Every row also has a canonical event timestamp. The store tries the index's `time_fields` in order, using the first usable value. The server default is `[_time, timestamp, "@timestamp", time, ts]`. Epoch numbers are interpreted as seconds, milliseconds, microseconds or nanoseconds according to magnitude. Calendar timestamps without a zone are read in UTC. If no candidate parses, the store uses the append time. Queries expose the canonical timestamp as `_time`, with the other input time fields still available by path.

## Partitions, runs, parts and blocks {#time-partitions}

```mermaid
flowchart TD
    I["Index web<br/>one store and manifest"] --> D1["Time partition A"]
    I --> D2["Time partition B"]
    D1 --> R1["Run 12, tier 0"]
    D1 --> R2["Run 10, tier 1"]
    D2 --> R3["Run 13, tier 0"]
    R2 --> P1["Part 000000000000000a.part"]
    R2 --> P2["Part 000000000000000b.part"]
    P1 --> B1["Block 0<br/>chunks by path and type"]
    P1 --> B2["Block 1<br/>chunks by path and type"]
```

This hierarchy is logical. The part files for all partitions and runs of an index sit in the same directory.

- A **partition** is a fixed-width interval of event time aligned to the Unix epoch. With the default `storage.partition: 24h`, partitions are UTC days. A merge stays within one partition, and a retention pass drops whole partitions.
- A **run** is one sorted sequence of rows in a partition. Each flush writes one run per partition represented in its buffers. Fresh runs start at tier 0.
- A **part** is one file covering a range of the run's order. Different runs of the same partition can overlap in time and sort key.
- A **block** is the unit of a scan within a part. It holds up to 16,384 rows with the server defaults.

An empty sort key orders rows within a run by event time. With `[service, route]`, the store orders by those fields and uses time to break ties. Each part records its key for the scan planner. A scan over multiple indexes can encounter parts with different sort keys. See [Sort key pruning](./indexing.md#sort-key-pruning).

The manifest records a partition by its integer number. The index's saved partition width determines the start and end of that partition, including when retention decides to remove it.

## Flush and commit {#writes-buffers-runs-and-sync}

Concurrent appends fill several in-memory batches in a store. The flusher takes those batches when one has waited long enough, when the total buffered input reaches its budget, or when a caller requests a sync. The default flush interval is one second. It is an age threshold checked by a periodic loop. Writes still take time after that threshold, and a failed write can delay publication further.

During a flush, the store sorts each batch by partition and key. It samples keys to cut large runs into files and merges the sorted ranges from different batches into output blocks. The database uses its fastest compression level for these initial writes.

Each store can have two flushes writing at once. Ingest can refill the buffers while they work, until it needs to wait for room. The store tracks which batches each flush took. A sync waits for the earlier flushes that cover its writes as well as the one it requests. When a flush fails, the store holds its batches for retry and reports errors to callers waiting for a flush or for room as applicable.

```mermaid
sequenceDiagram
    participant A as Append
    participant S as Store
    participant D as Part files
    participant M as MANIFEST
    participant T as Live table
    A->>S: Parse and buffer rows
    S->>D: Write temporary files
    S->>D: Sync files, rename, sync directory
    S->>M: Append and sync one record
    S->>M: Update MANIFEST.end mark
    S->>T: Publish a new part set
```

The manifest record is the durability boundary. The live table changes after the record is synced. All runs produced by one append-buffer flush in a store are published together. A database-wide `Sync` visits the open stores individually. Sync callers for the same store can share a flush, and a store with no pending writes can return immediately.

### Acknowledgements and visibility

| Path | What it waits for |
| --- | --- |
| Native `/api/v1/ingest` and `/api/v1/ingest/raw` | Append. Rows can still be buffered when the response arrives. The request can append rows before a later portion of its body fails. |
| Elasticsearch `_bulk` | Sync of the indexes with accepted documents before successful item results. The single-document compatibility endpoint uses buffered append. |
| Splunk HEC with `X-Splunk-Request-Channel` | Database sync before recording and returning an `ackId`. Ordinary HEC responses can acknowledge buffered data. |
| OTLP and syslog receivers | Append through the receiver's event pipeline. |
| HTTP queries | Pin buffered rows and disk parts of each source index before execution. |
| `/api/v1/stats`, `/api/v1/status`, `/api/v1/indexes` | Count buffered and committed events. Part counts and storage bytes describe committed parts. |
| Field catalog | Sync the open stores before listing stored paths. |

The store attempts to flush outstanding writes at graceful shutdown. A process killed before commit can lose buffered events because ingest has no event write-ahead log. The flush interval controls when the store tries to write them. It gives no upper bound on loss during failed or stalled writes.

## Parts

The part format uses the `LXPT` magic and version 1. The reader opens `LXPT` v1 parts from their fixed 64-byte trailer and Tagged TLV footer at EOF without reading offset 0, returning `ErrUnsupportedVersion` for any other version with a valid trailer checksum and `ErrUnsupportedFeature` for unknown incompatible capability bits or unknown required TLV sections. A file puts chunks for consecutive blocks in order, with token-filter pages interleaved by group, followed by optional part dictionaries, the column directories for all blocks, an optional recent-rows block, the TLV footer, and the 64-byte trailer.

```text
[header: "LXPT" (4B), version 1 (4B)]
  [block chunks ...] [token-filter pages for the group]
  [block chunks ...] [token-filter pages for the group]
[cold blob frames (optional, inline or in a .lxblob sidecar)]
[Zstd frame dictionaries and CRC32C checksums (optional, IncompatZstdDicts)]
[part dictionaries (optional, IncompatPartDict)]
[column directories for all blocks (dirs)]
[recent-rows block (optional, SEC_RECENT)]
[TLV footer: section directory + payloads]
[64-byte trailer: footerOff, footerLen, hotTailOff, compatFlags, incompatFlags,
 footerCRC, trailerCRC, trailerLen, tokenUnicodeVer, dirsCRC, version 1, "LXPT"]
```

The 64-byte trailer ends with `[version:4][magic:4]` and carries independent CRC32C checksums over the trailer and the TLV footer, `hotTailOff` (starting at `dirs` when `EOF - dirsOff <= 1 MiB`, otherwise at the recent block or footer so cold S3 opens fetch the hot tail in one ranged GET with zero `HEAD` calls), the packed `tokenUnicodeVer` from the writer's `unicode.Version`, and 64-bit `compatFlags` / `incompatFlags` bitmasks:

| Mask | Bit | Constant | Meaning |
| --- | --- | --- | --- |
| `incompatFlags` | 0 | `IncompatPartDict` | Part contains `encShared` chunks referencing `SEC_DICTIONARIES` |
| `incompatFlags` | 1 | `IncompatZstdFooter` | One or more TLV footer sections are Zstd-compressed (`secZstd`) |
| `incompatFlags` | 2 | `IncompatFoldRuleV2` | Reserved for future tokenization/folding changes |
| `incompatFlags` | 10 | `IncompatBlobTier` | Part has cold blob frames |
| `incompatFlags` | 11 | `IncompatZstdDicts` | Cold frames use trained Zstd dictionaries |
| `compatFlags` | 0 | `CompatNgramFilters` | Per-block 4-gram filters are present |
| `compatFlags` | 1 | `CompatDictMetaTail` | Dictionaries include a `DictMetaTail` fence index and CRC table |
| `compatFlags` | 2 | `CompatIndexDirLen` | `flagIndexed` directory stats record `indexDirLen` after `indexLen` |
| `compatFlags` | 3 | `CompatColumnKinds` | Footer contains `SEC_COLUMN_KINDS` for instant cold `CachedKinds` |
| `compatFlags` | 4 | `CompatRecentBlock` | Footer contains `SEC_RECENT` pointing to the recent-rows block |

The TLV footer begins with a 4-byte header (`u16 sectionCount`, `u16 reserved=0`) followed by `sectionCount` 16-byte descriptors (`id`, `flags`, `off`, `storedLen`, `rawLen`) and contiguous section payloads:

- `0x0001 SEC_PATHS` (required): path names and `noWords` IDs (Zstd-compressed above 16 KiB).
- `0x0002 SEC_SORT_KEY` (optional): sort key path IDs, block first keys, last key, and key stats (Zstd-compressed above 32 KiB).
- `0x0003 SEC_BLOCK_INDEX` (required, raw): 52 bytes per block for O(1) direct `mmap` access.
- `0x0004 SEC_FILTERS` (optional): token-filter entries and group locations (Zstd-compressed above 4 KiB).
- `0x0005 SEC_TOTALS` (required, raw): part row count, raw bytes, time bounds, `dirsOff`, and `dirsLen`.
- `0x0006 SEC_COUNTS` (optional): exact value counts for low-cardinality string paths (Zstd-compressed above 4 KiB).
- `0x0007 SEC_TIME_COUNTS` (optional, Zstd-compressed): per-block time-bucket row counts, kept compressed and decoded lazily via `sync.Once` on first `TimeCounts`, `NarrowTimeCounts`, or `NoneWithin` call.
- `0x0008 SEC_DICTIONARIES` (required when `IncompatPartDict` is set): part-dictionary descriptors and `tried` skip records.
- `0x0009 SEC_NUM_RANGES` (optional): per-block numeric fallback `[lo, hi]` intervals (Zstd-compressed above 4 KiB).
- `0x000A SEC_RECENT` (optional, raw): recent-rows block offset, length, and sorted source positions.
- `0x000B SEC_COLUMN_KINDS` (optional, raw): one kind bitmask byte per path so `CachedKinds` answers cold type-pruning checks without opening block directories.
- `0x000C SEC_SHARED_WORDS` (required when `IncompatSharedWordIndex` is set): per-block offsets and lengths of the shared small-column `WordIndex` directories and lists co-located in `GroupWordDirs` and `GroupWordLists` (Zstd-compressed above 4 KiB).
- `0x000E SEC_BLOB_TIER` locates inline cold bytes and any sidecar.
- `0x000F SEC_TIME_FOLDS` lists string paths that repeat the event time and their truncation units.
- `0x0010 SEC_ZSTD_DICTS` records each dictionary's ID, path, kind, offset, length and CRC32C. The section is required for codec 4 and optional when it only records rejected paths.

The `traces` preset enables `zstd_dict` for new indexes. Set `zstd_dict: false` on index creation to opt out. The server defaults are `storage.zstd_dict` and `storage.zstd_dict_size`. The size target defaults to 65536 bytes and accepts 32768 through 114688 bytes.

Compaction samples large flat string and variant columns with at least 256 values and 4 MiB of raw data. It keeps a new dictionary only if 64 separate validation frames project at least 15% savings including the dictionary. Rejected paths become eligible again when their raw bytes double. A flush never trains a dictionary. Readers fetch the contiguous dictionary region on first use and share one decoder per part. Upgrade readers before enabling writes because older versions reject the new incompatibility bit.

Readers skip unknown TLV sections with `secRequired == 0` and return `ErrUnsupportedFeature` for unknown sections with `secRequired == 1`.

A column directory entry identifies a path and kind, gives the number of present values, and points to the encoded bytes. It also stores constants and numeric bounds where available. The footer records each block's row count and event-time bounds, plus Zstd-compressed counts by time bucket when the records fit. The trailer locates the footer and hot tail, so the reader can open a part and plan a scan without decoding its data blocks or reading offset 0.

| Encoding | Representation |
| --- | --- |
| Constant | One value in the directory, with presence data if sparse |
| Dictionary | Sorted distinct values and codes for present rows. Eligible dictionaries also carry counts per code. |
| Part dictionary codes | Codes for present rows that point into one sorted dictionary shared by all blocks of the part, in an index created with `part_dictionary` |
| Flat | Values stored in row order, with the codec for the type |
| Time reference | A numeric timestamp column that can reuse the block's canonical time values with an exact scale |
| Timed strings | Numeric differences and packed digits for suitable strings, such as time-ordered IDs, timestamps in a consistent RFC 3339 layout, and UTC timestamps written with only the fraction digits they need, as a Parquet load writes them |
| Presence only | Row presence for a type with no payload, such as JSON null |

Sparse chunks use a bitmap, a list of present rows or a list of holes. Sparse columns of a block that hold values in the same rows, such as the attributes of one source, share one copy of their presence: it lies at the start of the block, before the chunks. Each sparse column records its presence section's length and CRC32C checksum in its directory statistics (and its block offset for shared presence, while inline constant and null columns reuse the chunk length and checksum), so presence-only reads verify presence without reading or hashing value bytes. String and variant payloads can use Zstandard, LZ4 or uncompressed bytes. Some fixed-width strings use a packed alphabet. The packed bytes leave out empty strings, whose lengths alone record them, so a block of identifiers that also holds empty values stays packed. The writer chooses among available encodings based on the data and codec options. Timed strings can encode differences from the row timestamp or another column whose values provide a reference. The encoding keeps enough information to reconstruct the original strings, including exceptions. A reader may need to follow those column references within the block.

A string or variant chunk with at least 16 KiB of text keeps its values, or the entries of its dictionary, in pages that decode apart from each other, each with its own checksum, unless its strings are packed identifiers or numbers kept as integers, its path holds no words, or token filters are off. A page closes once it holds at least 1,024 values and 1 MiB of text, or a sixty-fourth of the column's text where that is more, and before a value would take it past four times that, so that a longer value is a page of its own; a column has at most 64 pages. Text cut into smaller pages compressed worse: on the ten corpora measured for this format, pages of 64 KiB took up to 9% more than one section, pages of 1 MiB at most 1.6% more.

Such a chunk that also gets a token filter of its own ends in an index of its words, unless the index was created with [`word_index: false`](../configuration/storage.md#word-index). String and variant columns of the block below the 16 KiB own-filter threshold share one block-level `WordIndex` covering the exact union of rows across all of them, sharing the same one-sixteenth block budget in proportion to their encoded bytes, so whole-word and settled prefix searches over every field skip all small columns without opening or decoding them. For each word that at least T rows of the block hold, it lists those rows, or the dictionary entries that hold the word, and keeps the number of rows. Each indexed column has a T of its own: the lists and directories of all indexed columns take at most one sixteenth of the block's encoded bytes, each column's part of that in proportion to its bytes, and the writer looks for the lowest T whose lists fit its part, in at most six tries, which start from how the lists of the previous block compressed and stop within 1/32 of the part. On ten corpora of 3 to 274 MB stored, OpenTelemetry and plain log lines, PostgreSQL logs, forum and Wikipedia text, and GitHub and Bluesky events, that makes stores 3.1% to 6.0% larger than the same storage without indexes. A larger share would list more words and make stores larger, and AND searches slower where a search decompresses a block's lists whole. Lists take the smallest of a bitmap, runs and Elias-Fano form, and share one compressed section. In a flat chunk whose rows hold few distinct sets of the listed words, as templated log lines do, the lists can range over groups of rows with the same set instead, with a code per row that names its group; the writer takes that form for a block where it lists more words in the budget, or as many in fewer bytes, and looks for its lowest T in a second search of at most six tries. The directory keeps the listed words themselves, sorted and front-coded in buckets of 16, and a search finds a word or a prefix range by its bytes. When every word of the column is listed, the trailer marks the index complete; otherwise it appends a 120-byte summary of the omitted words (including words over 255 folded bytes; 80-byte base summary plus a 40-byte extension with last-byte and 256-bit 3-gram bloom filters guarded by `IncompatWordSummaryExt`, with older 80-byte summaries remaining readable) so prefix and single-token glob, substring, fuzzy, and token-regex searches can settle from the directory and lists whenever no omitted word can match. Words of a column that share a token hash in a block each get a list of their own; only a word whose folded form is longer than 255 bytes gets no list and reads the text. The lists and the directory have checksums of their own, so a count of the rows of one word, or of a settled prefix or single-token pattern matching one listed word when no omitted word can match, reads the directory alone. String and shared token filters also store 4-byte prefix hashes (marked by a filter-header flag) for every token of at least four folded bytes, and each block carries an optional numeric token filter plus up to four merged `[lo, hi]` fallback intervals in the footer for free-text digit searches. Unless the index was created with [`ngram_filter: false`](../configuration/storage.md#n-gram-filter), each stripe also appends separate per-column and shared 4-gram filters (or a 32-byte canonical character filter for a dedicated column with more than 32,768 distinct 4-grams in that block) after the word and numeric filters, so word and prefix probes read no n-gram pages. The token filter of the column still holds every word, listed or not. Runs that a flush writes carry no lists: the merge that takes them in encodes their blocks again and builds the lists then, and no merge takes over the blocks of a flushed run as they are stored. A closed partition has its flushed runs written again once it goes quiet, or at compaction: a single run alone in its partition, as a load of events spread over many days leaves them, and late rows in a partition that a merged run already settles.

A compacted keyed part stores the fields of its 256 newest rows together after the column directories whenever the part holds more than 256 rows and the extra block and its footer entries fit within one eighth of the base part size (and 1 MiB of uncompressed strings and variants). An unfiltered newest-first page that fits in this block can scan it together with the other parts in the snapshot. Each primary block with rows contributes a known match at its maximum time. Once enough such matches exist, parts ending strictly earlier can be skipped. A filtered query can read the full fields for a matching row from the smaller block after the primary time scan selects its position. Ties use the original row positions. Older parts and rows outside this selection read their fields from the primary columns.

Dictionaries and their row codes have separate checksums. A reader can load and verify the dictionary alone when a query only needs its distinct values or per-value counts.

In an index created with `part_dictionary`, a string column whose values repeat across the blocks of a part can use a part dictionary instead of a form per block. Flushes and merges both write them, and an index without the setting has none. The writer chooses it for columns outside the sort key whose values mostly share one length and a small alphabet, such as account and content identifiers, and only when the dictionary and the codes take at least a quarter less than the per-block forms. The dictionary stores each distinct value once, sorted by bytes and packed at a few bits per character, so a reader finds a value by code or a code by value without decoding the rest. Every 4 KiB page of a dictionary has its own checksum, verified when the page is first read.

The reader memory-maps the parts. It checks the footer at open and verifies directories, column chunks and token-filter pages as they are used. Read-ahead for column data targets what the query reads of a block, in one request for each run of nearby ranges. For a column whose words the filter looks up in an index, the block asks as it opens for the index alone when the query counts the rows of one word or a single-token prefix from the directory, and for the index with the codes of a dictionary when it reads the lists. It asks for the text with the index when the query also reads the column's values, and for the text alone when it tests the column otherwise, as with a substring, a wildcard or a regular expression. A query that returns rows asks for the columns of its rows with those of its filter as each block opens, and whole-row resolution asks for only presence bytes of sparse fields before fetching values for fields held by the selected rows. Presence-only reads advise only presence bytes for sparse columns and nothing for dense columns. A word that the index does not list has its text asked for when it is read, then only for the pages that hold the values asked for. A dictionary that every row holds reads its codes without the front of its chunk: its index holds the number of entries. The [indexing guide](./indexing.md) covers how footer and directory metadata decide which bytes a scan needs.

## Merges and snapshots {#merges}

Merging reduces the number of independent runs a query scans.

- In a partition, the merger picks the eight oldest runs of one tier by default and produces a sorted run in the next tier.
- Whole-partition compaction can run after a grace period of one hour or the partition width, whichever is shorter. It also waits for ten seconds of quiet after the most recent flush to that partition. If one merged run already holds at least seven eighths of the rows, the merger leaves that run alone and merges only the flushed runs of the partition, which writes their rows again with lists. Late writes can make the whole partition eligible again.
- Range merges cut sorted inputs by `(sort key, timestamp)` (or by timestamp when `sort_key` is unset) so output parts keep uniform row counts even when one sort-key value dominates. They share a [byte budget](../configuration/storage.md#merge-memory) across all indexes and Parquet loads. A worker that finishes early can steal the upper `(sort key, timestamp)` tail of a running range merge, and any remaining spare cores help active merges decode and compress block columns and word indexes. When the merge backlog is small, merges give way to flushes under pressure.
- A merge can copy eligible encoded blocks and filter data where ordering and encoding permit it. It re-encodes the blocks of flushed runs, which carry no lists of words and may be at the faster flush level. Rows from overlapping ranges are interleaved.

`POST /api/v1/indexes/{index}/compact` syncs that index and requests a merge of the runs of each partition into one run. The response reports the part count and bytes before and after compaction. A run can still occupy several part files. See the [compaction API](../api/ingest.md#post-indexesindexcompact).

A merge commits the output parts and removes its input parts in one manifest record. The live table publishes a new version. Readers with an older snapshot keep their original references, so a merge can finish while a query is reading its inputs. The old files are unlinked when their last references are released. This also lets retention remove a partition from new scans while earlier scans finish.

## Retention

The database runs retention at startup and once a minute. It removes a committed partition if the partition's end is at or before `now - retention`. With seven days of retention and daily partitions, a row becomes eligible roughly seven to eight days after its event time. The next pass removes the partition. Ingest counts events from expired partitions as `expired` and skips them. Setting `retention: 0s` disables age-based expiry. Size limits still apply. See [Retention and Data Lifecycle](../operations/retention.md) for configuration and log output.

## Recovery

On startup the store reads and validates the manifest and opens the part files named in its live set. The manifest is a log of changes to the part set. After it grows beyond 1,024 records, the store can replace it with one record listing the current parts.

| Startup state | Action |
| --- | --- |
| Valid manifest and an applicable end mark | Open the named parts and remove unreferenced files. |
| Valid manifest with no applicable end mark | Open the named parts, remove temporary files, and move unreferenced finished parts to `lost+found/`. |
| Incomplete final append and no mark requiring its missing bytes | Keep the complete records and truncate the incomplete tail after opening the live parts. |
| Damaged manifest record, manifest shorter than an applicable mark, or finished parts with no manifest | Fail to open the store. |
| A live part is missing, has an unsupported format, or its metadata fails validation | Fail to open before removing or moving any unreferenced parts. Corruption in a data chunk can also surface later when a query reads it. |

If a manifest is damaged or names a missing or unreadable part, the server logs the error and sets that index aside. It serves the other indexes and reports `index_unavailable` on [`/metrics`](../operations/monitoring.md#health-reasons). Writes to the unavailable index and queries that include it, even through a wildcard, fail until you repair the files and restart.

A valid index directory without a readable `settings.json` prevents the database from opening. Backups need the whole index directory, including its settings.

The end marks are updated after the manifest sync and are themselves unsynced. They help detect a manifest that lost records, including after a rewrite, while allowing a mark to lag the manifest. The recovery procedure restores the committed part set. It has no event journal from which to restore uncommitted rows.

## Inspecting the store {#statistics}

To query a buffered event before its first scheduled flush, run a test server with a one-hour flush interval.

```bash
data_dir=$(mktemp -d)
printf '%s

[Deleting an index](../api/ingest.md#delete-indexesindex) renames its directory to a hidden name. The server waits for writers on the old path to finish before allowing reuse of the index name. It syncs the parent directory before unlinking the files. Queries that already hold snapshots keep their open files and buffered rows. Startup removes directories left by interrupted deletions.\n' "$data_dir"
LYNXDB_STORAGE_FLUSH_INTERVAL=1h \
  lynxdb server --data-dir "$data_dir" --addr 127.0.0.1:3101
```

From another terminal, ingest one row and query it:

```bash
printf '%s\n' '{"service":"checkout","http":{"status":503}}' |
  curl -fsS 'http://127.0.0.1:3101/api/v1/ingest?index=demo' --data-binary @-

curl -fsS 'http://127.0.0.1:3101/api/v1/query' \
  -H 'Content-Type: application/json' \
  -d '{"q":"source=demo | fields service, http.status"}' |
  jq '.data.events[]'
```

```json
{"service":"checkout","http.status":503}
```

Check the event and part counts before the first flush.

```bash
curl -fsS http://127.0.0.1:3101/api/v1/indexes/demo | jq '.data | {events, parts, bytes}'
# {"events":1,"parts":0,"bytes":0}
```

`lynxdb indexes` or `GET /api/v1/indexes` shows each store's event count, part count, bytes, `filter_bytes`, `ngram_bytes`, retention and time range. `GET /api/v1/indexes/{index}` also shows the saved settings, `merges_running`, `runs_to_merge` and `writes_by_tier`, what the parts written since the index opened held by tier. `GET /api/v1/stats` includes totals across indexes, including `filter_bytes` for all token-filter pages and `ngram_bytes` for the 4-gram and character-fallback share of `filter_bytes`. The byte totals describe live parts. A directory can also contain temporary files, merged-away files pinned by readers, and files in `lost+found/`.

Use `GET /api/v1/indexes/{index}/columns` to break down live bytes by tier, column and file region. The default report uses the footer and column directories. With `sections=true` it also reads chunk headers to attribute bytes to sections. A `path` parameter limits that section breakdown to selected paths. With `explain=<field>` the endpoint samples blocks of a string column, compares encoding forms and reports the choice without returning field values. A column that uses part dictionaries reports them under `dictionary`: the bytes are part of the column's `bytes`, and `flat_bytes_estimate` is what the writers expected the same values to take in per-block forms.

## Code entry points

- Index creation and persisted settings. [pkg/engine/columnar/settings.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/engine/columnar/settings.go)
- Append, flush and merge scheduling. [pkg/colstore/store.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/store.go), [pkg/colstore/store_run.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/store_run.go)
- Manifest commit, recovery and snapshot lifetime. [pkg/colstore/dir.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/dir.go), [pkg/colstore/table.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/table.go)
- Part format and typed JSON input. [pkg/colstore/part/format.go](https://github.com/lynxbase/lynxdb/blob/main/pkg/colstore/part/format.go), [pkg/colstore/shred](https://github.com/lynxbase/lynxdb/tree/main/pkg/colstore/shred)
