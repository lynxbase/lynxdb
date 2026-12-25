---
title: Lake Indexer Architecture
sidebar_label: Lake Indexer
description: Immutable .lxidx (LXIX v1) and Puffin (PFA1) sidecar layout, ShadowPrefixRegistry and LXSM v1 manifest CAS, local NVMe mmap vs S3 storage, and ETag concurrency guarantees.
---

# Lake Indexer Architecture

The LynxDB Lake Indexer builds immutable `.lxidx` (`LXIX v1`) secondary index sidecars over external Apache Parquet and Apache Iceberg files on S3 without rewriting or mutating the source data lake. Query workers prune row groups and compressed Parquet pages directly from sidecar virtual-block metadata before issuing ranged reads against the source bucket.

## Package Layout

Lake indexing spans four packages under `pkg/lake/` and `pkg/objstore/`:

- `pkg/lake/lxidx` implements the `.lxidx` (`LXIX v1`) binary sidecar format and the Apache Iceberg Puffin (`PFA1`, blob type `lynxdb-lxidx-v1`) container wrapper.
- `pkg/lake/parquetpage` performs single-pass streaming Parquet page decoding and `OffsetIndex` synthesis bounded by `mem.Budget`.
- `pkg/lake/indexer` implements `BuildSidecar`, `S3PrefixScanner`, `ShadowPrefixRegistry`, `SQSWorkQueue`, `KafkaWorkQueue`, `Worker`, and `LakeIndexerManager`.
- `pkg/objstore` provides `Store` and `LocalPathStore` (`LocalFSStore`), enabling sidecars and manifests to live either on an S3 shadow prefix or on local attached NVMe disks opened via zero-copy `mmap`.

## Immutable `.lxidx` (`LXIX v1`) and Puffin (`PFA1`) Formats

Each `.lxidx` sidecar indexes one immutable Parquet object identified by `(canonical_source_uri, source_size, source_etag)`:

```text
+-------------------------------------------------------------------+
| Magic "LXIX" (4 B) | Version = 1 | Flags | Source URI / ETag / Sz |
+-------------------------------------------------------------------+
| Virtual-Block PageDir (vblock_rows in 4096..65536)                |
|   maps each virtual block -> (row_group, first_row, byte_range)   |
+-------------------------------------------------------------------+
| Per-Block Column Min/Max Zone Maps                                |
+-------------------------------------------------------------------+
| Per-Block Token Bloom / Roaring Filters & 4-Gram Substring Index  |
+-------------------------------------------------------------------+
| Hotcache Footer + CRC32C Checksums + Trailer Magic "LXIX"         |
+-------------------------------------------------------------------+
```

- **Bounded byte overhead**: `BuildSidecar` enforces `max_overhead` (default `0.055`, or 5.5% of source Parquet bytes), dropping optional n-gram or wide-column secondary structures first if a small or high-entropy Parquet file would exceed the budget.
- **Iceberg Puffin (`PFA1`) wrapping**: When `puffin: true` (or `--puffin`), the `LXIX v1` payload is emitted inside a standard Apache Iceberg Puffin v1 container (`PFA1` header/footer magic, blob type `lynxdb-lxidx-v1`) with `.puffin` object keys so Iceberg catalog tooling can inspect or reference the statistics file directly.
- **Read-only source bucket contract**: The source Parquet bucket is accessed strictly through `ListAfter`, `GetRange`, and `Head`. LynxDB never writes to or deletes from the source prefix.

## Shadow Prefix Layout and `LXSM v1` Manifest

Sidecars and their manifest live in a 4-hex-sharded directory tree under the configured S3 shadow prefix or local directory:

```text
<root>/
  v1/
    00a4/
      <sha256_uri>_<source_size>_<sanitized_etag>.lxidx
    9f3c/
      <sha256_uri>_<source_size>_<sanitized_etag>.puffin
    _lxidx_manifest/
      00000000000000000001_a1b2c3d4.bin
      00000000000000000002_e5f60718.bin
      CURRENT
```

- **Deterministic sharding**: `shard4` is the first 4 lowercase hex characters of `SHA-256(canonical_source_uri)`, distributing objects across 65,536 prefixes to avoid S3 partition hot-spotting and single-directory filesystem contention.
- **`LXSM v1` manifest snapshots**: Each `<epoch>_<rnd>.bin` file is an immutable, Zstd-compressed `LXSM v1` table mapping `canonical_source_uri` to `(source_size, source_etag, sidecar_key, sidecar_size, vblock_rows, flags)`.
- **`CURRENT` pointer**: `v1/_lxidx_manifest/CURRENT` stores the active snapshot key and epoch. Readers cache the parsed manifest in memory and refresh when `CURRENT` advances.

## Local NVMe vs S3 Sidecar Storage

Storage destination is selected via `sidecar_store.type` (`local` or `s3`), `--index-dir` vs `--index-prefix` on the CLI, or `STORE SIDECARS LOCAL` vs `STORE SIDECARS S3` in SQL. `file://` URIs are not used.

| Dimension | `sidecar_store.type: local` (`LocalFSStore`) | `sidecar_store.type: s3` |
|---|---|---|
| Write atomicity (`PutIfNoneMatch`) | Temp file in target shard directory + `fsync` + `os.Link` (`EEXIST` -> `ErrPreconditionFailed`) + parent directory `fsync` | S3 `PUT` with `If-None-Match: *` (`412 Precondition Failed` -> `ErrPreconditionFailed`) |
| `CURRENT` update (`PutIfMatch`) | Cross-process `flock` on `.CURRENT.cas.lock` + SHA-256 ETag check + temp `fsync` + `os.Rename` + directory `fsync` | S3 `PUT` with `If-Match: <current_etag>` optimistic CAS loop |
| Query reader path | `LocalPathStore.LocalPath` -> `part.OpenLocalBlobSidecar` (`part.DirectPartSource` zero-copy `mmap`, zero object-store `GET`s) | Remote object reader backed by Tier-1 RAM and Tier-2 NVMe block cache (`pkg/objstore/cache`) |
| Multi-node sharing | Node-local (each query node indexes onto its attached NVMe or mounts a shared POSIX volume) | Shared across stateless indexers and query nodes |

## Concurrency, ETag Drift, and Re-Indexing Guarantees

External Parquet lakes can overwrite keys in place, delete files during compaction, or deliver duplicate notifications across concurrent workers. The Lake Indexer handles every race without external locks:

1. **Exact `(URI, Size, ETag)` lookup**: `ShadowPrefixRegistry.Lookup` returns a hit only when `canonical_source_uri`, `SourceSize`, and `SourceETag` all match the live Parquet object. Overwriting `part-0001.parquet` under the same key changes its ETag (and typically size), invalidating the previous manifest entry immediately without serving stale page offsets.
2. **Mid-read overwrite protection (`If-Match`)**: Once `BuildSidecar` resolves `(SourceSize, SourceETag)` (from the event payload or a `Head` call when omitted), every ranged Parquet read sends `If-Match: <etag>`. If the source object is overwritten mid-build, the store returns `412 Precondition Failed`; the builder aborts immediately without publishing a sidecar built from mixed object versions and retries up to `stale_source_retries` against refreshed object metadata.
3. **Lock-free sidecar publication (`If-None-Match: *`)**: Because the sidecar key embeds `<sha256_uri>_<size>_<sanitized_etag>`, two workers indexing the same object revision write the exact same deterministic key with `If-None-Match: *`. The second writer receives `412 Precondition Failed`, records an idempotent `raced_412` outcome, and still registers the sidecar reference for manifest publication.
4. **Optimistic manifest compaction (`If-Match`)**: `ShadowPrefixRegistry.Flush` reads `CURRENT`, merges its pending sidecar entries into a new `<epoch+1>_<rnd>.bin` snapshot, writes the snapshot with `PutIfNoneMatch`, and swings `CURRENT` with `PutIfMatch(currentETag)`. On a `412` conflict from another node or worker, it reloads the winning `CURRENT` snapshot, re-merges its batch, and retries.
5. **Deleted source objects (`404`)**: If a Parquet file is compacted away before the worker reads it, `404 Not Found` is acknowledged immediately and counted under `lynxdb_lake_indexer_events_total{outcome="missing"}`.

## Execution Modes and Durability (`ack_mode`)

LynxDB supports four Lake Indexer execution modes:

1. One-shot CLI (`lynxdb index-lake`)
2. One-shot asynchronous REST job (`POST /api/v1/lake/index`)
3. Managed Amazon SQS consumer (`queue.type: sqs`)
4. Managed Apache Kafka consumer (`queue.type: kafka`)

For managed SQS and Kafka workers, `options.ack_mode` controls when queue messages or partition offsets are acknowledged:

- **`ack_mode: manifest` (default)**: Holds SQS `DeleteMessage` and Kafka offset commits until the batch containing the file's sidecar entry has been durably flushed into `CURRENT` (triggered by `manifest_flush_every` entries or `manifest_flush_interval`, whichever comes first). A `SIGKILL` or host crash before manifest flush causes the broker to redeliver uncommitted events; on restart, already-uploaded sidecars hit `If-None-Match` (`raced_412`) and are cleanly folded into `CURRENT`.
- **`ack_mode: sidecar`**: Settles SQS deletions and Kafka offset watermarks immediately after `PutSidecar` succeeds. When `ack_mode: sidecar` is active, `ShadowPrefixRegistry` enables `FallbackHeadProbe` so a sidecar written before an unclean crash remains discoverable even before the next manifest flush or backfill.

## Worker State Machine and Self-Healing

Each managed worker transitions through seven states exported via `GET /api/v1/lake/indexers/{name}`, `system.lake_indexers`, and `lynxdb_lake_indexer_state`:

```mermaid
stateDiagram-v2
    [*] --> starting
    starting --> running
    running --> paused : Pause (REST / SQL)
    paused --> running : Resume (REST / SQL)
    running --> degraded : Repeated broker or S3 errors
    degraded --> recovering : Health probe succeeds (2s..60s backoff)
    recovering --> running : Broker + store healthy
    recovering --> degraded : Probe fails
    running --> stopping : Shutdown / DELETE / DROP
    paused --> stopping : Shutdown / DELETE / DROP
    degraded --> stopping : Shutdown / DELETE / DROP
    stopping --> stopped : Drain + final manifest flush + offset commit
```

- **Bounded concurrency and memory**: Each worker runs `options.workers` goroutines with `max_inflight = workers * 2` and a per-worker `mem.BytePool` (`options.max_memory`) coordinated under `lake.max_total_memory`.
- **Transient throttling vs poison-pill isolation**: `503 SlowDown`, `429`, and network timeouts engage AIMD concurrency throttling with jittered exponential backoff. Corrupt Parquet files (`ErrCorruptPage`), schema failures, and `403 AccessDenied` are retried up to `max_delivery_attempts` and then isolated via SQS Redrive Policy or forwarded to Kafka `dlq_topic` with `x-lynxdb-*` diagnostic headers so one corrupt file never blocks a queue or partition.
- **Orphan sidecar cleanup**: Superseded `.lxidx`/`.puffin` files from overwritten Parquet objects and older `<epoch>_<rnd>.bin` manifest snapshots are immutable and append-only; expire unreferenced historical files with S3 Lifecycle rules or a periodic local file retention sweep.

## Related

- [Event-Driven Lake Indexing Guide](../guides/lake-event-driven.md)
- [Lake Indexer Configuration](../configuration/lake.md)
- [Lake Indexer REST & SQL API](../api/lake.md)
- [`lynxdb index-lake` CLI Reference](../cli/index-lake.md)
